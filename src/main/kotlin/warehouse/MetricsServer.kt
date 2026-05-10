package warehouse

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import io.prometheus.client.CollectorRegistry
import io.prometheus.client.Counter
import io.prometheus.client.Gauge
import io.prometheus.client.Histogram
import io.prometheus.client.exporter.common.TextFormat
import java.io.StringWriter
import java.net.InetSocketAddress
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean

class MetricsServer(private val port: Int) {
    val kafkaConnected = AtomicBoolean(false)
    val cassandraConnected = AtomicBoolean(false)

    val eventsProcessed: Counter = Counter.build()
        .name("events_processed_total")
        .help("Processed warehouse events")
        .labelNames("event_type")
        .register()

    val processingDuration: Histogram = Histogram.build()
        .name("event_processing_duration_seconds")
        .help("Warehouse event processing duration")
        .labelNames("event_type")
        .register()

    val cassandraWriteErrors: Counter = Counter.build()
        .name("cassandra_write_errors_total")
        .help("Cassandra write errors")
        .register()

    val consumerLag: Gauge = Gauge.build()
        .name("consumer_lag")
        .help("Kafka consumer lag by partition")
        .labelNames("partition")
        .register()

    fun start() {
        val server = HttpServer.create(InetSocketAddress(port), 0)
        server.executor = Executors.newFixedThreadPool(4)
        server.createContext("/metrics") { exchange -> metrics(exchange) }
        server.createContext("/health") { exchange -> health(exchange) }
        server.start()
        println("Consumer metrics listening on $port")
    }

    private fun metrics(exchange: HttpExchange) {
        val writer = StringWriter()
        TextFormat.write004(writer, CollectorRegistry.defaultRegistry.metricFamilySamples())
        exchange.respond(200, TextFormat.CONTENT_TYPE_004, writer.toString())
    }

    private fun health(exchange: HttpExchange) {
        val ok = kafkaConnected.get() && cassandraConnected.get()
        exchange.respond(if (ok) 200 else 503, "text/plain; charset=utf-8", if (ok) "OK\n" else "UNAVAILABLE\n")
    }
}

private fun HttpExchange.respond(status: Int, contentType: String, body: String) {
    val bytes = body.toByteArray()
    responseHeaders.add("Content-Type", contentType)
    sendResponseHeaders(status, bytes.size.toLong())
    responseBody.use { it.write(bytes) }
}
