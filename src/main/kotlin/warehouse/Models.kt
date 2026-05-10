package warehouse

import java.time.Instant

enum class EventType {
    PRODUCT_RECEIVED,
    PRODUCT_SHIPPED,
    PRODUCT_MOVED,
    PRODUCT_RESERVED,
    PRODUCT_RELEASED,
    INVENTORY_COUNTED,
    ORDER_CREATED,
    ORDER_COMPLETED
}

data class OrderItem(
    val productId: String,
    val zoneId: String,
    val quantity: Int
)

data class WarehouseEvent(
    val eventId: String,
    val eventType: EventType,
    val occurredAt: Instant,
    val sequenceNumber: Long,
    val productId: String? = null,
    val zoneId: String? = null,
    val fromZoneId: String? = null,
    val toZoneId: String? = null,
    val quantity: Int? = null,
    val countedQuantity: Int? = null,
    val orderId: String? = null,
    val items: List<OrderItem> = emptyList(),
    val supplierId: String? = null,
    val schemaVersion: Int = 1
)

data class KafkaMetadata(
    val partition: Int,
    val offset: Long
)

data class InventoryState(
    val productId: String,
    val zoneId: String,
    val availableQuantity: Int,
    val reservedQuantity: Int,
    val supplierId: String?
)

data class ProductTotal(
    val productId: String,
    val totalAvailable: Int,
    val totalReserved: Int
)

class ValidationException(message: String) : RuntimeException(message)
