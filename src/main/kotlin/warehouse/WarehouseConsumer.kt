package warehouse

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig
import io.confluent.kafka.serializers.KafkaAvroDeserializer
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import java.time.Duration
import java.time.Instant
import java.util.Properties

class WarehouseConsumer(private val config: AppConfig) {
    private val metrics = MetricsServer(config.httpPort)
    private val consumer = KafkaConsumer<String, Any>(consumerProps())
    private val dlqProducer = KafkaProducer<String, String>(dlqProducerProps())
    private val repository = CassandraRepository(config)

    fun start() {
        metrics.start()
        consumer.subscribe(listOf(config.eventsTopic))
        Runtime.getRuntime().addShutdownHook(Thread {
            consumer.close()
            dlqProducer.close()
            repository.close()
        })
        println("Warehouse consumer started with group ${config.consumerGroup}")

        while (true) {
            try {
                metrics.cassandraConnected.set(repository.isAvailable())
                val records = consumer.poll(Duration.ofMillis(1000))
                metrics.kafkaConnected.set(true)
                updateLag()
                records.forEach { record ->
                    val metadata = KafkaMetadata(record.partition(), record.offset())
                    val startedAt = System.nanoTime()
                    try {
                        val event = AvroSchemas.fromRecord(record.value() as GenericRecord)
                        val result = repository.process(event, metadata)
                        metrics.processingDuration.labels(event.eventType.name).observe((System.nanoTime() - startedAt) / 1_000_000_000.0)
                        metrics.eventsProcessed.labels(event.eventType.name).inc()
                        consumer.commitSync(mapOf(TopicPartition(record.topic(), record.partition()) to OffsetAndMetadata(record.offset() + 1)))
                        println("processed event_id=${event.eventId} event_type=${event.eventType} partition=${record.partition()} offset=${record.offset()} result=$result")
                    } catch (e: Exception) {
                        metrics.processingDuration.labels("failed").observe((System.nanoTime() - startedAt) / 1_000_000_000.0)
                        handleFailure(record.value(), metadata, e)
                        consumer.commitSync(mapOf(TopicPartition(record.topic(), record.partition()) to OffsetAndMetadata(record.offset() + 1)))
                    }
                }
            } catch (e: Exception) {
                metrics.kafkaConnected.set(false)
                println("consumer loop error: ${e.message}")
                Thread.sleep(1000)
            }
        }
    }

    private fun handleFailure(value: Any, metadata: KafkaMetadata, error: Exception) {
        if (error !is ValidationException) {
            metrics.cassandraWriteErrors.inc()
        }
        val payload = mapOf(
            "original_event" to value.toString(),
            "error_reason" to (error.message ?: error.javaClass.name),
            "error_code" to if (error is ValidationException) "VALIDATION_ERROR" else "PROCESSING_ERROR",
            "failed_at" to Instant.now().toString(),
            "kafka_metadata" to mapOf("partition" to metadata.partition, "offset" to metadata.offset)
        )
        dlqProducer.send(ProducerRecord(config.dlqTopic, Json.mapper.writeValueAsString(payload))).get()
        println("sent event to DLQ partition=${metadata.partition} offset=${metadata.offset} reason=${error.message}")
    }

    private fun updateLag() {
        val assignments = consumer.assignment()
        if (assignments.isEmpty()) return
        val endOffsets = consumer.endOffsets(assignments)
        val committed = consumer.committed(assignments)
        assignments.forEach { tp ->
            val latest = endOffsets[tp] ?: 0L
            val current = committed[tp]?.offset() ?: 0L
            metrics.consumerLag.labels(tp.partition().toString()).set((latest - current).coerceAtLeast(0).toDouble())
        }
    }

    private fun consumerProps(): Properties = Properties().also {
        it[ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG] = config.kafkaBootstrapServers
        it[ConsumerConfig.GROUP_ID_CONFIG] = config.consumerGroup
        it[ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG] = StringDeserializer::class.java.name
        it[ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG] = KafkaAvroDeserializer::class.java.name
        it[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG] = "false"
        it[ConsumerConfig.AUTO_OFFSET_RESET_CONFIG] = "earliest"
        it[AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG] = config.schemaRegistryUrl
        it["specific.avro.reader"] = "false"
    }

    private fun dlqProducerProps(): Properties = Properties().also {
        it[ProducerConfig.BOOTSTRAP_SERVERS_CONFIG] = config.kafkaBootstrapServers
        it[ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java.name
        it[ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java.name
        it[ProducerConfig.ACKS_CONFIG] = "all"
    }
}
