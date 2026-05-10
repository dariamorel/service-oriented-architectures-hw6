package warehouse

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig
import io.confluent.kafka.serializers.KafkaAvroSerializer
import io.confluent.kafka.serializers.subject.RecordNameStrategy
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import java.net.InetSocketAddress
import java.time.Instant
import java.util.Properties
import java.util.UUID
import java.util.concurrent.Executors

class WmsProducer(private val config: AppConfig) {
    private val producer = KafkaProducer<String, Any>(producerProps())

    fun start() {
        SchemaRegistryInitializer(config).initialize()
        val server = HttpServer.create(InetSocketAddress(config.httpPort), 0)
        server.executor = Executors.newFixedThreadPool(4)
        server.createContext("/health") { exchange -> exchange.respond(200, "OK\n") }
        server.createContext("/publish") { exchange -> publish(exchange) }
        server.start()
        println("WMS producer listening on ${config.httpPort}")
    }

    private fun publish(exchange: HttpExchange) {
        if (exchange.requestMethod != "POST") {
            exchange.respond(405, "Only POST is allowed\n")
            return
        }

        try {
            val body = exchange.requestBody.bufferedReader().use { it.readText() }
            val incoming = Json.mapper.readValue(body, IncomingEvent::class.java)
            val event = incoming.toWarehouseEvent()
            val record = AvroSchemas.toRecord(event)
            producer.send(ProducerRecord(config.eventsTopic, event.eventId, record)).get()
            exchange.respond(202, Json.mapper.writeValueAsString(mapOf("event_id" to event.eventId)) + "\n")
        } catch (e: Exception) {
            exchange.respond(400, "${e.message}\n")
        }
    }

    private fun producerProps(): Properties = Properties().also {
        it[ProducerConfig.BOOTSTRAP_SERVERS_CONFIG] = config.kafkaBootstrapServers
        it[ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java.name
        it[ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG] = KafkaAvroSerializer::class.java.name
        it[ProducerConfig.ACKS_CONFIG] = "all"
        it[ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG] = "true"
        it[AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG] = config.schemaRegistryUrl
        it[AbstractKafkaSchemaSerDeConfig.VALUE_SUBJECT_NAME_STRATEGY] = RecordNameStrategy::class.java.name
    }
}

data class IncomingEvent(
    val event_id: String? = null,
    val event_type: String,
    val occurred_at: String? = null,
    val sequence_number: Long? = null,
    val product_id: String? = null,
    val zone_id: String? = null,
    val from_zone_id: String? = null,
    val to_zone_id: String? = null,
    val quantity: Int? = null,
    val counted_quantity: Int? = null,
    val order_id: String? = null,
    val items: List<IncomingOrderItem> = emptyList(),
    val supplier_id: String? = null,
    val schema_version: Int = 1
) {
    fun toWarehouseEvent(): WarehouseEvent = WarehouseEvent(
        eventId = event_id ?: UUID.randomUUID().toString(),
        eventType = EventType.valueOf(event_type),
        occurredAt = occurred_at?.let(Instant::parse) ?: Instant.now(),
        sequenceNumber = sequence_number ?: System.currentTimeMillis(),
        productId = product_id,
        zoneId = zone_id,
        fromZoneId = from_zone_id,
        toZoneId = to_zone_id,
        quantity = quantity,
        countedQuantity = counted_quantity,
        orderId = order_id,
        items = items.map { OrderItem(it.product_id, it.zone_id, it.quantity) },
        supplierId = supplier_id,
        schemaVersion = schema_version
    )
}

data class IncomingOrderItem(
    val product_id: String,
    val zone_id: String,
    val quantity: Int
)

private fun HttpExchange.respond(status: Int, body: String) {
    val bytes = body.toByteArray()
    responseHeaders.add("Content-Type", "application/json; charset=utf-8")
    sendResponseHeaders(status, bytes.size.toLong())
    responseBody.use { it.write(bytes) }
}
