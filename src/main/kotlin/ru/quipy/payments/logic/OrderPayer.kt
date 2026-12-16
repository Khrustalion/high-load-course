package ru.quipy.payments.logic

import jakarta.annotation.PreDestroy
import jakarta.annotation.PostConstruct
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.launch
import io.micrometer.core.instrument.MeterRegistry
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.*
import kotlin.math.ceil
import java.util.concurrent.Semaphore
import java.util.concurrent.atomic.AtomicInteger

@Service
class OrderPayer {

    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    @Autowired
    private lateinit var paymentAccounts: List<PaymentExternalSystemAdapter>

    @Autowired
    private lateinit var meterRegistry: MeterRegistry

    @Autowired
    private lateinit var paymentDispatchers: PaymentDispatchers

    @Value("\${payment.executor.capacity-factor:1.25}")
    private var capacityFactor: Double = 1.25

    private val processingTimeMs by lazy {
        paymentAccounts.sumOf { it.averageProcessingTime().toMillis() }.coerceAtLeast(1)
    }

    private val paymentSlots by lazy {
        require(capacityFactor.isFinite() && capacityFactor >= 1.0)
        val accountThroughput = paymentAccounts.minOf { account ->
            minOf(
                account.throughputPerSec().toDouble(),
                account.parallelRequests() * 1_000.0 /
                    account.averageProcessingTime().toMillis().coerceAtLeast(1)
            )
        }
        val inFlightCapacity = ceil(accountThroughput * processingTimeMs / 1_000 * capacityFactor)
            .toInt().coerceAtLeast(1)
        val queueCapacity = ceil(accountThroughput).toInt().coerceAtLeast(1)
        Semaphore((inFlightCapacity.toLong() + queueCapacity).coerceAtMost(Int.MAX_VALUE.toLong()).toInt())
    }

    private val slotsUsed = AtomicInteger()
    private val paymentJob = SupervisorJob()
    private val paymentScope by lazy {
        CoroutineScope(
            paymentJob + paymentDispatchers.dispatcher +
                CoroutineExceptionHandler { _, error -> logger.error("Payment processing failed", error) }
        )
    }

    @PostConstruct
    fun registerMetrics() {
        meterRegistry.gauge("payment.slots.used", slotsUsed)
    }

    @PreDestroy
    fun stopPayments() {
        paymentJob.cancel()
    }

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long? {
        val createdAt = System.currentTimeMillis()
        if (deadline - createdAt <= processingTimeMs) return null

        val scope = paymentScope
        if (!paymentJob.isActive || !paymentSlots.tryAcquire()) return null

        slotsUsed.incrementAndGet()
        scope.launch {
            val createdEvent = paymentESService.create { it.create(paymentId, orderId, amount) }
            logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")
            paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
        }.invokeOnCompletion {
            slotsUsed.decrementAndGet()
            paymentSlots.release()
        }

        return createdAt
    }
}
