package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.future.await
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.io.InterruptedIOException
import java.net.SocketTimeoutException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.*
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    meterRegistry: MeterRegistry,
) : PaymentExternalSystemAdapter {

    companion object {
        private const val MAX_PAYMENT_ATTEMPTS = 3
        private const val TEMPORARY_ERROR_MESSAGE = "Temporary error"

        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val mapper = ObjectMapper().registerKotlinModule()
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests

    private val rateLimiter = SlidingWindowRateLimiter(
        rateLimitPerSec.toLong(),
        Duration.ofSeconds(1)
    )
    private val rateLimitWait = meterRegistry.timer("payment.rate.limit.wait", "account", accountName)
    private val httpRetries = meterRegistry.counter("payment.http.retries", "service", serviceName, "account", accountName)
    private val httpDuration = Timer.builder("payment.http.duration")
        .tags("service", serviceName, "account", accountName)
        .publishPercentiles(0.5, 0.7, 0.8, 0.85, 0.9, 0.99)
        .register(meterRegistry)
    private val httpInFlight = AtomicInteger()
    init {
        meterRegistry.gauge("payment.http.inflight", listOf(io.micrometer.core.instrument.Tag.of("account", accountName)), httpInFlight)
    }
    private val metrics = meterRegistry
    private val inFlightRequests = Semaphore(parallelRequests)
    private val client = HttpClient.newBuilder()
        .version(HttpClient.Version.HTTP_2)
        .connectTimeout(Duration.ofSeconds(10))
        .build()

    override suspend fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        repeat(MAX_PAYMENT_ATTEMPTS) { attempt ->
            val shouldRetry = performPaymentAttempt(paymentId, amount, paymentStartedAt, deadline, isRetry = attempt > 0)
            if (!shouldRetry) return
            if (deadline - now() <= requestAverageProcessingTime.toMillis()) return
        }
    }

    private suspend fun performPaymentAttempt(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long, isRetry: Boolean): Boolean {
        logger.warn("[$accountName] Submitting payment request for payment $paymentId")

        val transactionId = UUID.randomUUID()
        var submissionLogged = false
        var interrupted = false
        var slotAcquired = false
        var httpInProgress = false

        try {
            val windowWaitMs = deadline - now() - requestAverageProcessingTime.toMillis()
            val acquired = windowWaitMs > 0 && withTimeoutOrNull(windowWaitMs) {
                inFlightRequests.acquire()
                slotAcquired = true
                true
            } == true
            if (!acquired) {
                throw SocketTimeoutException("Payment deadline exceeded while waiting for account window")
            }

            val rateWaitMs = deadline - now() - requestAverageProcessingTime.toMillis()
            val rateWaitStarted = System.nanoTime()
            val permitAcquired = try {
                rateWaitMs > 0 && withTimeoutOrNull(rateWaitMs) {
                    while (!rateLimiter.tick()) delay(10)
                    true
                } == true
            } finally {
                rateLimitWait.record(System.nanoTime() - rateWaitStarted, TimeUnit.NANOSECONDS)
            }
            if (!permitAcquired) {
                throw SocketTimeoutException("Payment deadline exceeded while waiting for rate limit")
            }

            // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
            // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
            paymentESService.update(paymentId) {
                it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
            }
            submissionLogged = true
            logger.info("[$accountName] Submit: $paymentId , txId: $transactionId")

            val remainingMs = deadline - now()
            if (remainingMs <= 0) {
                throw SocketTimeoutException("Payment deadline exceeded")
            }
            val request = HttpRequest.newBuilder()
                .uri(URI("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount&timeout=${Duration.ofMillis(remainingMs)}"))
                .timeout(Duration.ofMillis(remainingMs))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build()

            if (isRetry) httpRetries.increment()
            httpInProgress = true
            val waitMs = deadline - now()
            if (waitMs <= 0) throw SocketTimeoutException("Payment deadline exceeded")
            val response = withTimeoutOrNull(waitMs) {
                httpInFlight.incrementAndGet()
                val httpStarted = System.nanoTime()
                try {
                    client.sendAsync(request, HttpResponse.BodyHandlers.ofString()).await()
                } finally {
                    httpInFlight.decrementAndGet()
                    httpDuration.record(System.nanoTime() - httpStarted, TimeUnit.NANOSECONDS)
                }
            } ?: throw SocketTimeoutException("Payment deadline exceeded")
            metrics.counter("payment.http.responses", "account", accountName, "protocol", response.version().toString()).increment()
            if (response.statusCode() == 408) {
                throw SocketTimeoutException("Payment provider returned HTTP 408")
            }
            val successful = response.statusCode() in 200..299
            val body = try {
                mapper.readValue(response.body(), ExternalSysResponse::class.java)
            } catch (e: Exception) {
                logger.error("[$accountName] Cannot decode payment response for txId: $transactionId, payment: $paymentId, status: ${response.statusCode()}", e)
                ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, e.message)
            }
            httpInProgress = false

            logger.warn("[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${body.result}, message: ${body.message}")

            // Здесь мы обновляем состояние оплаты в зависимости от результата в базе данных оплат.
            // Это требуется сделать ВО ВСЕХ ИСХОДАХ (успешная оплата / неуспешная / ошибочная ситуация)
            paymentESService.update(paymentId) {
                it.logProcessing(body.result, now(), transactionId, reason = body.message)
            }
            return successful && !body.result && body.message == TEMPORARY_ERROR_MESSAGE
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            interrupted = e is InterruptedException || Thread.currentThread().isInterrupted
            if (!submissionLogged) {
                paymentESService.update(paymentId) {
                    it.logSubmission(success = false, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
                }
            }
            val timedOut = e is InterruptedIOException || e is HttpTimeoutException
            when {
                timedOut -> {
                    logger.error("[$accountName] Payment timeout for txId: $transactionId, payment: $paymentId", e)
                    paymentESService.update(paymentId) {
                        it.logProcessing(false, now(), transactionId, reason = "Request timeout.")
                    }
                }

                else -> {
                    logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", e)

                    paymentESService.update(paymentId) {
                        it.logProcessing(false, now(), transactionId, reason = e.message)
                    }
                }
            }
            return httpInProgress && timedOut && !interrupted
        } finally {
            if (slotAcquired) {
                inFlightRequests.release()
            }
            if (interrupted) Thread.currentThread().interrupt()
        }
    }

    override fun price() = properties.price

    override fun throughputPerSec() = rateLimitPerSec.toLong()

    override fun parallelRequests() = parallelRequests

    override fun averageProcessingTime() = requestAverageProcessingTime

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()
