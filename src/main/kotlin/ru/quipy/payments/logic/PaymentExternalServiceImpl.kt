package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.slf4j.LoggerFactory
import ru.quipy.OnlineShopApplication.Companion.appExecutor
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.io.IOException
import java.net.SocketTimeoutException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.*
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    meterRegistry: MeterRegistry,
    private val client: HttpClient,
) : PaymentExternalSystemAdapter {

    companion object {
        private const val MAX_PAYMENT_ATTEMPTS = 3
        private const val TEMPORARY_ERROR_MESSAGE = "Temporary error"

        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val mapper = ObjectMapper().registerKotlinModule()
    }

    private class RateLimitException : IOException("Payment provider returned HTTP 429")

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests

    private val rateWindow = Duration.ofSeconds(1)
    private val rateLimiter = SlidingWindowRateLimiter(rateLimitPerSec.toLong(), rateWindow)
    private val rateLimitWait = meterRegistry.timer("payment.rate.limit.wait", "account", accountName)
    private val httpRetries = meterRegistry.counter("payment.http.retries", "service", serviceName, "account", accountName)
    private val httpDuration = Timer.builder("payment.http.duration")
        .tags("service", serviceName, "account", accountName)
        .publishPercentiles(0.5, 0.7, 0.8, 0.85, 0.9, 0.99)
        .register(meterRegistry)
    private val inFlightRequests = Semaphore(parallelRequests, true)

    override fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        performPaymentAttempt(paymentId, amount, paymentStartedAt, deadline, attempt = 1)
    }

    private fun performPaymentAttempt(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long, attempt: Int) {
        logger.warn("[$accountName] Submitting payment request for payment $paymentId")

        val transactionId = UUID.randomUUID()
        var submissionLogged = false
        var slotAcquired = false

        val result = try {
            val windowWaitMs = deadline - now() - requestAverageProcessingTime.toMillis()
            if (windowWaitMs <= 0 || !inFlightRequests.tryAcquire(windowWaitMs, TimeUnit.MILLISECONDS)) {
                throw SocketTimeoutException("Payment deadline exceeded while waiting for account window")
            }
            slotAcquired = true

            val rateWaitMs = deadline - now() - requestAverageProcessingTime.toMillis()
            val permitAcquired = rateLimitWait.recordCallable {
                rateWaitMs > 0 && rateLimiter.tickBlocking(Duration.ofMillis(rateWaitMs))
            }
            if (permitAcquired != true) {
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
            val attemptTimeout = Duration.ofMillis(remainingMs)
            val request = HttpRequest.newBuilder()
                .uri(URI.create("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount&timeout=$attemptTimeout"))
                .version(HttpClient.Version.HTTP_2)
                .timeout(attemptTimeout)
                .POST(HttpRequest.BodyPublishers.noBody())
                .build()

            val timer = Timer.start()
            val call = client.sendAsync(request, HttpResponse.BodyHandlers.ofString())
            if (attempt > 1) httpRetries.increment()
            // Таймаут ставим на копию, чтобы можно было отменить исходный HTTP-вызов.
            call.copy()
                .orTimeout(attemptTimeout.toMillis(), TimeUnit.MILLISECONDS)
                .whenComplete { _, error ->
                    if (error is TimeoutException) call.cancel(true)
                    inFlightRequests.release()
                }
                .thenApply(::parseResponse)
                .whenComplete { _, _ -> timer.stop(httpDuration) }
        } catch (e: Exception) {
            if (slotAcquired) inFlightRequests.release()
            if (e is InterruptedException) Thread.currentThread().interrupt()
            CompletableFuture.failedFuture<ExternalSysResponse>(e)
        }

        result.handleAsync({ body, failure ->
            val error = (failure as? CompletionException)?.cause ?: failure
            val httpTimeout = submissionLogged && (error is HttpTimeoutException || error is TimeoutException)
            val reason = if (httpTimeout || error is SocketTimeoutException) {
                "Request timeout."
            } else {
                error?.message ?: body?.message
            }
            if (error != null) {
                logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", error)
            }

            if (!submissionLogged) {
                paymentESService.update(paymentId) {
                    it.logSubmission(success = false, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
                }
            }
            paymentESService.update(paymentId) {
                it.logProcessing(body?.result == true, now(), transactionId, reason = reason)
            }

            val retryDelayMs = when {
                error is RateLimitException -> rateWindow.toMillis()
                httpTimeout || (body?.result == false && body.message == TEMPORARY_ERROR_MESSAGE) -> 0L
                else -> return@handleAsync
            }
            if (attempt < MAX_PAYMENT_ATTEMPTS && deadline - now() > retryDelayMs + requestAverageProcessingTime.toMillis()) {
                CompletableFuture.delayedExecutor(retryDelayMs, TimeUnit.MILLISECONDS, appExecutor).execute {
                    performPaymentAttempt(paymentId, amount, paymentStartedAt, deadline, attempt + 1)
                }
            }
        }, appExecutor).exceptionally { error ->
            logger.error("[$accountName] Failed to handle payment $paymentId", error)
        }
    }

    private fun parseResponse(response: HttpResponse<String>): ExternalSysResponse {
        logger.debug("[{}] Payment response: {} via {}", accountName, response.statusCode(), response.version())
        if (response.statusCode() == 408) throw HttpTimeoutException("Payment provider returned HTTP 408")
        if (response.statusCode() == 429) throw RateLimitException()
        if (response.statusCode() !in 200..299) throw IOException("Payment provider returned HTTP ${response.statusCode()}")
        return mapper.readValue(response.body(), ExternalSysResponse::class.java)
    }

    override fun price() = properties.price

    override fun throughputPerSec() = rateLimitPerSec.toLong()

    override fun parallelRequests() = parallelRequests

    override fun averageProcessingTime() = requestAverageProcessingTime

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()
