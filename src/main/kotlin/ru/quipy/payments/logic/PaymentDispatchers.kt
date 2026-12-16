package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.binder.jvm.ExecutorServiceMetrics
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.asCoroutineDispatcher
import org.springframework.stereotype.Component
import ru.quipy.common.utils.NamedThreadFactory
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

/** One shared executor for coroutine continuations and blocking event-store calls. */
@Component
class PaymentDispatchers(registry: MeterRegistry) {
    private val size = Runtime.getRuntime().availableProcessors().coerceIn(2, 4)
    private val executor = ThreadPoolExecutor(
        size, size, 0L, TimeUnit.MILLISECONDS, LinkedBlockingQueue(),
        NamedThreadFactory("payment-shared-executor"),
    ).also { ExecutorServiceMetrics.monitor(registry, it, "payment-shared-executor") }

    val dispatcher = executor.asCoroutineDispatcher()

    @PreDestroy
    fun close() { dispatcher.close() }
}
