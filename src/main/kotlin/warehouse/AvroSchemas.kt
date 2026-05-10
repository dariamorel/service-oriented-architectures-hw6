package warehouse

import org.apache.avro.Schema
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord
import java.time.Instant
import java.util.UUID

object AvroSchemas {
    val productReceivedV1: Schema = Schema.Parser().parse(
        """
        {
          "type": "record",
          "namespace": "warehouse.avro",
          "name": "ProductReceived",
          "fields": [
            {"name": "event_id", "type": "string"},
            {"name": "event_type", "type": "string", "default": "PRODUCT_RECEIVED"},
            {"name": "product_id", "type": "string"},
            {"name": "zone_id", "type": "string"},
            {"name": "quantity", "type": "int"},
            {"name": "occurred_at", "type": "string"},
            {"name": "sequence_number", "type": "long"}
          ]
        }
        """.trimIndent()
    )

    val productReceivedV2: Schema = Schema.Parser().parse(
        """
        {
          "type": "record",
          "namespace": "warehouse.avro",
          "name": "ProductReceived",
          "fields": [
            {"name": "event_id", "type": "string"},
            {"name": "event_type", "type": "string", "default": "PRODUCT_RECEIVED"},
            {"name": "product_id", "type": "string"},
            {"name": "zone_id", "type": "string"},
            {"name": "quantity", "type": "int"},
            {"name": "occurred_at", "type": "string"},
            {"name": "sequence_number", "type": "long"},
            {"name": "supplier_id", "type": ["null", "string"], "default": null}
          ]
        }
        """.trimIndent()
    )

    val orderItem: Schema = Schema.Parser().parse(
        """
        {
          "type": "record",
          "namespace": "warehouse.avro",
          "name": "OrderItem",
          "fields": [
            {"name": "product_id", "type": "string"},
            {"name": "zone_id", "type": "string"},
            {"name": "quantity", "type": "int"}
          ]
        }
        """.trimIndent()
    )

    val warehouseEvent: Schema = Schema.Parser().addTypes(mapOf(orderItem.fullName to orderItem)).parse(
        """
        {
          "type": "record",
          "namespace": "warehouse.avro",
          "name": "WarehouseEvent",
          "fields": [
            {"name": "event_id", "type": "string"},
            {"name": "event_type", "type": "string"},
            {"name": "product_id", "type": ["null", "string"], "default": null},
            {"name": "zone_id", "type": ["null", "string"], "default": null},
            {"name": "from_zone_id", "type": ["null", "string"], "default": null},
            {"name": "to_zone_id", "type": ["null", "string"], "default": null},
            {"name": "quantity", "type": ["null", "int"], "default": null},
            {"name": "counted_quantity", "type": ["null", "int"], "default": null},
            {"name": "order_id", "type": ["null", "string"], "default": null},
            {"name": "items", "type": {"type": "array", "items": "warehouse.avro.OrderItem"}, "default": []},
            {"name": "occurred_at", "type": "string"},
            {"name": "sequence_number", "type": "long"}
          ]
        }
        """.trimIndent()
    )

    fun toRecord(event: WarehouseEvent): GenericRecord {
        if (event.eventType == EventType.PRODUCT_RECEIVED) {
            val schema = if (event.schemaVersion >= 2) productReceivedV2 else productReceivedV1
            return GenericData.Record(schema).also {
                it.put("event_id", event.eventId)
                it.put("event_type", event.eventType.name)
                it.put("product_id", event.productId)
                it.put("zone_id", event.zoneId)
                it.put("quantity", event.quantity)
                it.put("occurred_at", event.occurredAt.toString())
                it.put("sequence_number", event.sequenceNumber)
                if (schema.getField("supplier_id") != null) {
                    it.put("supplier_id", event.supplierId)
                }
            }
        }

        return GenericData.Record(warehouseEvent).also {
            it.put("event_id", event.eventId)
            it.put("event_type", event.eventType.name)
            it.put("product_id", event.productId)
            it.put("zone_id", event.zoneId)
            it.put("from_zone_id", event.fromZoneId)
            it.put("to_zone_id", event.toZoneId)
            it.put("quantity", event.quantity)
            it.put("counted_quantity", event.countedQuantity)
            it.put("order_id", event.orderId)
            it.put("items", event.items.map { item ->
                GenericData.Record(orderItem).also { record ->
                    record.put("product_id", item.productId)
                    record.put("zone_id", item.zoneId)
                    record.put("quantity", item.quantity)
                }
            })
            it.put("occurred_at", event.occurredAt.toString())
            it.put("sequence_number", event.sequenceNumber)
        }
    }

    fun fromRecord(record: GenericRecord): WarehouseEvent {
        val type = EventType.valueOf(record.string("event_type") ?: record.schema.name.uppercase())
        return WarehouseEvent(
            eventId = record.string("event_id") ?: UUID.randomUUID().toString(),
            eventType = type,
            productId = record.string("product_id"),
            zoneId = record.string("zone_id"),
            fromZoneId = record.string("from_zone_id"),
            toZoneId = record.string("to_zone_id"),
            quantity = record.int("quantity"),
            countedQuantity = record.int("counted_quantity"),
            orderId = record.string("order_id"),
            items = record.items("items"),
            occurredAt = Instant.parse(record.string("occurred_at")),
            sequenceNumber = record.long("sequence_number") ?: 0L,
            supplierId = record.string("supplier_id"),
            schemaVersion = if (record.schema.getField("supplier_id") == null) 1 else 2
        )
    }
}

private fun GenericRecord.string(name: String): String? = if (schema.getField(name) == null) null else get(name)?.toString()

private fun GenericRecord.int(name: String): Int? = if (schema.getField(name) == null) null else get(name) as? Int

private fun GenericRecord.long(name: String): Long? = if (schema.getField(name) == null) null else get(name) as? Long

private fun GenericRecord.items(name: String): List<OrderItem> {
    if (schema.getField(name) == null) return emptyList()
    val raw = get(name) as? Collection<*> ?: return emptyList()
    return raw.map {
        val record = it as GenericRecord
        OrderItem(
            productId = record.get("product_id").toString(),
            zoneId = record.get("zone_id").toString(),
            quantity = record.get("quantity") as Int
        )
    }
}
