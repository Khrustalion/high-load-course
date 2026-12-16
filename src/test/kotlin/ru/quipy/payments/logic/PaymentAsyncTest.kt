package ru.quipy.payments.logic

import com.sun.net.httpserver.HttpServer
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.mockito.Mockito.mock
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.net.InetSocketAddress
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class PaymentAsyncTest {
    @Test
    fun `waiting HTTP requests release shared workers and use HTTP 1_1`() = runBlocking {
        val requests = 8 // More than the shared executor's maximum of four workers.
        val entered = CountDownLatch(requests)
        val release = CountDownLatch(1)
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        val handlers = Executors.newFixedThreadPool(requests)
        server.executor = handlers
        server.createContext("/external/process") { exchange ->
            try {
                entered.countDown()
                check(release.await(10, TimeUnit.SECONDS))
                val body = """{"transactionId":"test","paymentId":"test","result":true}""".toByteArray()
                exchange.sendResponseHeaders(200, body.size.toLong())
                exchange.responseBody.use { it.write(body) }
            } finally { exchange.close() }
        }
        server.start()
        val registry = SimpleMeterRegistry()
        val dispatchers = PaymentDispatchers(registry)
        @Suppress("UNCHECKED_CAST")
        val eventStore = mock(EventSourcingService::class.java) as EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>
        val adapter = PaymentExternalSystemAdapterImpl(
            PaymentAccountProperties("test", "acc-test", requests, 100, 1, Duration.ofMillis(1), true),
            eventStore, "127.0.0.1:${server.address.port}", "test", registry,
        )
        try {
            val payments = List(requests) {
                async(dispatchers.dispatcher) {
                    adapter.performPaymentAsync(UUID.randomUUID(), 1, now(), now() + 15_000)
                }
            }
            withTimeout(8_000) { while (entered.count != 0L) delay(10) }
            assertEquals(requests.toDouble(), registry.get("payment.http.inflight").gauge().value())
            assertEquals("ready", withTimeout(1_000) { withContext(dispatchers.dispatcher) { "ready" } })
            release.countDown()
            payments.forEach { it.await() }
            assertEquals(0.0, registry.get("payment.http.inflight").gauge().value())
            assertEquals(requests.toDouble(), registry.get("payment.http.responses").tag("protocol", "HTTP_1_1").counter().count())
        } finally {
            release.countDown()
            server.stop(0)
            handlers.shutdownNow()
            dispatchers.close()
            registry.close()
        }
    }
}
