package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.binder.jvm.ExecutorServiceMetrics
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.*
import kotlin.math.ceil
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

@Service
class OrderPayer {

    companion object {
        private const val MAX_PAYMENT_WORKERS = 32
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

    @Value("\${payment.executor.capacity-factor:1.25}")
    private var capacityFactor: Double = 1.25

    private val processingTimeMs by lazy {
        paymentAccounts.sumOf { it.averageProcessingTime().toMillis() }.coerceAtLeast(1)
    }

    private val paymentExecutor by lazy {
        require(capacityFactor.isFinite() && capacityFactor >= 1.0)
        val accountThroughput = paymentAccounts.minOf { account ->
            minOf(
                account.throughputPerSec().toDouble(),
                account.parallelRequests() * 1_000.0 /
                    account.averageProcessingTime().toMillis().coerceAtLeast(1)
            )
        }
        val workersAmount = ceil(accountThroughput * processingTimeMs / 1_000 * capacityFactor)
            .toInt().coerceIn(1, MAX_PAYMENT_WORKERS)
        val queueCapacity = ceil(accountThroughput).toInt().coerceAtLeast(1)

        val executor = ThreadPoolExecutor(
            workersAmount,
            workersAmount,
            0L,
            TimeUnit.MILLISECONDS,
            ArrayBlockingQueue(queueCapacity),
            NamedThreadFactory("payment-submission-executor"),
            ThreadPoolExecutor.AbortPolicy()
        )
        ExecutorServiceMetrics.monitor(meterRegistry, executor, "payment-submission-executor")
    }

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long? {
        val createdAt = System.currentTimeMillis()
        if (deadline - createdAt <= processingTimeMs) return null

        try {
            paymentExecutor.submit {
                val createdEvent = paymentESService.create {
                    it.create(
                        paymentId,
                        orderId,
                        amount
                    )
                }
                logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")

                paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
            }
        } catch (_: RejectedExecutionException) {
            return null
        }

        return createdAt
    }
}
