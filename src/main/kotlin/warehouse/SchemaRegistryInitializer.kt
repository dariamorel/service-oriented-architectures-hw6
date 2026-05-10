package warehouse

import io.confluent.kafka.schemaregistry.avro.AvroSchema
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient

class SchemaRegistryInitializer(private val config: AppConfig) {
    fun initialize() {
        var lastError: Exception? = null
        repeat(30) {
            try {
                val client = CachedSchemaRegistryClient(config.schemaRegistryUrl, 32)
                client.updateCompatibility("warehouse.avro.ProductReceived", "BACKWARD")
                client.register("warehouse.avro.ProductReceived", AvroSchema(AvroSchemas.productReceivedV1))
                client.register("warehouse.avro.ProductReceived", AvroSchema(AvroSchemas.productReceivedV2))
                client.register("warehouse.avro.WarehouseEvent", AvroSchema(AvroSchemas.warehouseEvent))
                return
            } catch (e: Exception) {
                lastError = e
                Thread.sleep(2000)
            }
        }
        throw lastError ?: IllegalStateException("Schema Registry is not available")
    }
}
