package warehouse

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel
import com.datastax.oss.driver.api.core.cql.BatchStatement
import com.datastax.oss.driver.api.core.cql.DefaultBatchType
import com.datastax.oss.driver.api.core.cql.Row
import com.datastax.oss.driver.api.core.cql.SimpleStatement
import java.net.InetSocketAddress
import java.time.Instant

class CassandraRepository(private val config: AppConfig) : AutoCloseable {
    private val consistencyLevel = DefaultConsistencyLevel.valueOf(config.cassandraConsistency.uppercase())
    private val session: CqlSession = CqlSession.builder()
        .addContactPoints(config.cassandraContactPoints.split(",").map { point ->
            val parts = point.trim().split(":")
            InetSocketAddress(parts[0], parts.getOrNull(1)?.toInt() ?: 9042)
        })
        .withLocalDatacenter(config.cassandraDatacenter)
        .build()

    init {
        migrate()
    }

    fun isAvailable(): Boolean = try {
        session.execute(SimpleStatement.newInstance("SELECT release_version FROM system.local"))
        true
    } catch (_: Exception) {
        false
    }

    fun process(event: WarehouseEvent, metadata: KafkaMetadata): ProcessResult {
        if (isProcessed(event.eventId)) {
            return ProcessResult.Duplicate
        }

        validate(event)
        val productIds = affectedProducts(event)
        if (productIds.any { isOlderThanCurrent(it, event.occurredAt, event.sequenceNumber) }) {
            markProcessed(event, metadata, "IGNORED_OUT_OF_ORDER", productIds)
            return ProcessResult.IgnoredOutOfOrder
        }

        val changes = mutableMapOf<Pair<String, String>, ZoneChange>()
        val orderStatements = mutableListOf<SimpleStatement>()

        when (event.eventType) {
            EventType.PRODUCT_RECEIVED -> {
                changes.add(event.product(), event.zone(), availableDelta = event.quantityValue(), supplierId = event.supplierId)
            }

            EventType.PRODUCT_SHIPPED -> {
                changes.add(event.product(), event.zone(), availableDelta = -event.quantityValue())
            }

            EventType.PRODUCT_MOVED -> {
                changes.add(event.product(), event.fromZone(), availableDelta = -event.quantityValue())
                changes.add(event.product(), event.toZone(), availableDelta = event.quantityValue())
            }

            EventType.PRODUCT_RESERVED -> {
                changes.add(event.product(), event.zone(), availableDelta = -event.quantityValue(), reservedDelta = event.quantityValue())
            }

            EventType.PRODUCT_RELEASED -> {
                changes.add(event.product(), event.zone(), availableDelta = event.quantityValue(), reservedDelta = -event.quantityValue())
            }

            EventType.INVENTORY_COUNTED -> {
                changes.setAvailable(event.product(), event.zone(), event.countedValue())
            }

            EventType.ORDER_CREATED -> {
                if (orderExists(event.order())) {
                    markProcessed(event, metadata, "ORDER_ALREADY_EXISTS", productIds)
                    return ProcessResult.Processed
                }
                event.items.forEach { item ->
                    changes.add(item.productId, item.zoneId, availableDelta = -item.quantity, reservedDelta = item.quantity)
                }
                orderStatements += stmt(
                    "INSERT INTO ${ks()}.orders_by_id (order_id, status, items_json, updated_at) VALUES (?, ?, ?, ?)",
                    event.order(),
                    "CREATED",
                    Json.mapper.writeValueAsString(event.items),
                    Instant.now()
                )
            }

            EventType.ORDER_COMPLETED -> {
                val order = loadOrder(event.order())
                if (order == null) {
                    throw ValidationException("Order ${event.order()} does not exist")
                }
                if (order.status != "COMPLETED") {
                    order.items.forEach { item ->
                        changes.add(item.productId, item.zoneId, reservedDelta = -item.quantity)
                    }
                    orderStatements += stmt(
                        "UPDATE ${ks()}.orders_by_id SET status = ?, updated_at = ? WHERE order_id = ?",
                        "COMPLETED",
                        Instant.now(),
                        event.order()
                    )
                }
            }
        }

        executeStateBatch(event, metadata, changes, orderStatements, productIds + changes.keys.map { it.first })
        return ProcessResult.Processed
    }

    fun closeSession() {
        session.close()
    }

    override fun close() = closeSession()

    private fun executeStateBatch(
        event: WarehouseEvent,
        metadata: KafkaMetadata,
        changes: Map<Pair<String, String>, ZoneChange>,
        orderStatements: List<SimpleStatement>,
        productIds: Set<String>
    ) {
        val zoneStates = changes.mapValues { (key, change) ->
            val current = loadInventory(key.first, key.second)
            val newAvailable = change.setAvailable ?: (current.availableQuantity + change.availableDelta)
            val newReserved = current.reservedQuantity + change.reservedDelta
            if (newAvailable < 0) throw ValidationException("Inventory would become negative for ${key.first}/${key.second}: available=$newAvailable")
            if (newReserved < 0) throw ValidationException("Reserved inventory would become negative for ${key.first}/${key.second}: reserved=$newReserved")
            current.copy(
                availableQuantity = newAvailable,
                reservedQuantity = newReserved,
                supplierId = change.supplierId ?: current.supplierId
            )
        }

        val productDeltas = zoneStates.values
            .groupBy { it.productId }
            .mapValues { (_, states) ->
                states.fold(0 to 0) { acc, state ->
                    val before = loadInventory(state.productId, state.zoneId)
                    (acc.first + state.availableQuantity - before.availableQuantity) to
                        (acc.second + state.reservedQuantity - before.reservedQuantity)
                }
            }

        val batch = BatchStatement.builder(DefaultBatchType.LOGGED)
            .setConsistencyLevel(consistencyLevel)

        zoneStates.values.forEach { state ->
            batch.addStatement(stmt(
                "INSERT INTO ${ks()}.inventory_by_product_zone (product_id, zone_id, available_quantity, reserved_quantity, supplier_id, last_event_timestamp, last_sequence_number, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                state.productId,
                state.zoneId,
                state.availableQuantity,
                state.reservedQuantity,
                state.supplierId,
                event.occurredAt,
                event.sequenceNumber,
                Instant.now()
            ))
            batch.addStatement(stmt(
                "INSERT INTO ${ks()}.inventory_by_zone (zone_id, product_id, available_quantity, reserved_quantity, supplier_id, last_event_timestamp, last_sequence_number, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                state.zoneId,
                state.productId,
                state.availableQuantity,
                state.reservedQuantity,
                state.supplierId,
                event.occurredAt,
                event.sequenceNumber,
                Instant.now()
            ))
        }

        productDeltas.forEach { (productId, delta) ->
            val current = loadProductTotal(productId)
            val newTotal = current.copy(
                totalAvailable = current.totalAvailable + delta.first,
                totalReserved = current.totalReserved + delta.second
            )
            if (newTotal.totalAvailable < 0) throw ValidationException("Product total would become negative for $productId")
            if (newTotal.totalReserved < 0) throw ValidationException("Product reserved total would become negative for $productId")
            batch.addStatement(stmt(
                "INSERT INTO ${ks()}.inventory_by_product (product_id, total_available, total_reserved, last_event_timestamp, last_sequence_number, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
                productId,
                newTotal.totalAvailable,
                newTotal.totalReserved,
                event.occurredAt,
                event.sequenceNumber,
                Instant.now()
            ))
        }

        orderStatements.forEach { batch.addStatement(it) }
        productIds.ifEmpty { setOf("system") }.forEach { productId ->
            batch.addStatement(stmt(
                "INSERT INTO ${ks()}.event_history_by_product (product_id, occurred_at, event_id, event_type, payload_json) VALUES (?, ?, ?, ?, ?)",
                productId,
                event.occurredAt,
                event.eventId,
                event.eventType.name,
                Json.mapper.writeValueAsString(event)
            ))
        }
        productIds.forEach { productId ->
            batch.addStatement(stmt(
                "INSERT INTO ${ks()}.product_versions (product_id, last_event_timestamp, last_sequence_number, updated_at) VALUES (?, ?, ?, ?)",
                productId,
                event.occurredAt,
                event.sequenceNumber,
                Instant.now()
            ))
        }
        batch.addStatement(processedStatement(event, metadata, "PROCESSED"))
        session.execute(batch.build())
    }

    private fun markProcessed(event: WarehouseEvent, metadata: KafkaMetadata, status: String, productIds: Set<String>) {
        val batch = BatchStatement.builder(DefaultBatchType.LOGGED)
            .setConsistencyLevel(consistencyLevel)
            .addStatement(processedStatement(event, metadata, status))
        productIds.ifEmpty { setOf("system") }.forEach { productId ->
            batch.addStatement(stmt(
                "INSERT INTO ${ks()}.event_history_by_product (product_id, occurred_at, event_id, event_type, payload_json) VALUES (?, ?, ?, ?, ?)",
                productId,
                event.occurredAt,
                event.eventId,
                "${event.eventType.name}_$status",
                Json.mapper.writeValueAsString(event)
            ))
        }
        session.execute(batch.build())
    }

    private fun processedStatement(event: WarehouseEvent, metadata: KafkaMetadata, status: String): SimpleStatement = stmt(
        "INSERT INTO ${ks()}.processed_events (event_id, event_type, processed_at, kafka_partition, kafka_offset, status) VALUES (?, ?, ?, ?, ?, ?)",
        event.eventId,
        event.eventType.name,
        Instant.now(),
        metadata.partition,
        metadata.offset,
        status
    )

    private fun validate(event: WarehouseEvent) {
        when (event.eventType) {
            EventType.PRODUCT_RECEIVED,
            EventType.PRODUCT_SHIPPED,
            EventType.PRODUCT_MOVED,
            EventType.PRODUCT_RESERVED,
            EventType.PRODUCT_RELEASED -> {
                if (event.quantityValue() <= 0) throw ValidationException("Invalid quantity: ${event.quantity} (must be positive)")
            }

            EventType.INVENTORY_COUNTED -> {
                if (event.countedValue() < 0) throw ValidationException("Invalid counted quantity: ${event.countedQuantity} (must be non-negative)")
            }

            EventType.ORDER_CREATED -> {
                if (event.items.isEmpty()) throw ValidationException("Order must contain at least one item")
                event.items.forEach {
                    if (it.quantity <= 0) throw ValidationException("Invalid order item quantity: ${it.quantity} (must be positive)")
                }
            }

            EventType.ORDER_COMPLETED -> event.order()
        }
    }

    private fun loadInventory(productId: String, zoneId: String): InventoryState {
        val row = session.execute(stmt(
            "SELECT available_quantity, reserved_quantity, supplier_id FROM ${ks()}.inventory_by_product_zone WHERE product_id = ? AND zone_id = ?",
            productId,
            zoneId
        )).one()
        return InventoryState(
            productId = productId,
            zoneId = zoneId,
            availableQuantity = row?.getInt("available_quantity") ?: 0,
            reservedQuantity = row?.getInt("reserved_quantity") ?: 0,
            supplierId = row?.getString("supplier_id")
        )
    }

    private fun loadProductTotal(productId: String): ProductTotal {
        val row = session.execute(stmt(
            "SELECT total_available, total_reserved FROM ${ks()}.inventory_by_product WHERE product_id = ?",
            productId
        )).one()
        return ProductTotal(
            productId = productId,
            totalAvailable = row?.getInt("total_available") ?: 0,
            totalReserved = row?.getInt("total_reserved") ?: 0
        )
    }

    private fun loadOrder(orderId: String): StoredOrder? {
        val row = session.execute(stmt(
            "SELECT status, items_json FROM ${ks()}.orders_by_id WHERE order_id = ?",
            orderId
        )).one() ?: return null
        return StoredOrder(
            status = row.getString("status") ?: "UNKNOWN",
            items = Json.mapper.readValue(row.getString("items_json")!!, Json.mapper.typeFactory.constructCollectionType(List::class.java, OrderItem::class.java))
        )
    }

    private fun orderExists(orderId: String): Boolean = loadOrder(orderId) != null

    private fun isProcessed(eventId: String): Boolean =
        session.execute(stmt("SELECT event_id FROM ${ks()}.processed_events WHERE event_id = ?", eventId)).one() != null

    private fun isOlderThanCurrent(productId: String, occurredAt: Instant, sequenceNumber: Long): Boolean {
        val row: Row = session.execute(stmt(
            "SELECT last_event_timestamp, last_sequence_number FROM ${ks()}.product_versions WHERE product_id = ?",
            productId
        )).one() ?: return false
        val lastTimestamp = row.getInstant("last_event_timestamp") ?: return false
        val lastSequence = row.getLong("last_sequence_number")
        return occurredAt.isBefore(lastTimestamp) || (occurredAt == lastTimestamp && sequenceNumber <= lastSequence)
    }

    private fun migrate() {
        session.execute(
            """
            CREATE KEYSPACE IF NOT EXISTS ${ks()} WITH replication = {
              'class': 'NetworkTopologyStrategy',
              '${config.cassandraDatacenter}': ${config.cassandraReplicationFactor}
            }
            """.trimIndent()
        )
        listOf(
            "CREATE TABLE IF NOT EXISTS ${ks()}.inventory_by_product_zone (product_id text, zone_id text, available_quantity int, reserved_quantity int, supplier_id text, last_event_timestamp timestamp, last_sequence_number bigint, updated_at timestamp, PRIMARY KEY ((product_id), zone_id))",
            "CREATE TABLE IF NOT EXISTS ${ks()}.inventory_by_product (product_id text PRIMARY KEY, total_available int, total_reserved int, last_event_timestamp timestamp, last_sequence_number bigint, updated_at timestamp)",
            "CREATE TABLE IF NOT EXISTS ${ks()}.inventory_by_zone (zone_id text, product_id text, available_quantity int, reserved_quantity int, supplier_id text, last_event_timestamp timestamp, last_sequence_number bigint, updated_at timestamp, PRIMARY KEY ((zone_id), product_id))",
            "CREATE TABLE IF NOT EXISTS ${ks()}.processed_events (event_id text PRIMARY KEY, event_type text, processed_at timestamp, kafka_partition int, kafka_offset bigint, status text)",
            "CREATE TABLE IF NOT EXISTS ${ks()}.event_history_by_product (product_id text, occurred_at timestamp, event_id text, event_type text, payload_json text, PRIMARY KEY ((product_id), occurred_at, event_id)) WITH CLUSTERING ORDER BY (occurred_at DESC)",
            "CREATE TABLE IF NOT EXISTS ${ks()}.orders_by_id (order_id text PRIMARY KEY, status text, items_json text, updated_at timestamp)",
            "CREATE TABLE IF NOT EXISTS ${ks()}.product_versions (product_id text PRIMARY KEY, last_event_timestamp timestamp, last_sequence_number bigint, updated_at timestamp)"
        ).forEach { session.execute(it) }
    }

    private fun stmt(cql: String, vararg values: Any?): SimpleStatement =
        SimpleStatement.builder(cql)
            .addPositionalValues(*values)
            .setConsistencyLevel(consistencyLevel)
            .build()

    private fun ks(): String = config.cassandraKeyspace
}

enum class ProcessResult {
    Processed,
    Duplicate,
    IgnoredOutOfOrder
}

private data class ZoneChange(
    var availableDelta: Int = 0,
    var reservedDelta: Int = 0,
    var setAvailable: Int? = null,
    var supplierId: String? = null
)

private data class StoredOrder(
    val status: String,
    val items: List<OrderItem>
)

private fun MutableMap<Pair<String, String>, ZoneChange>.add(
    productId: String,
    zoneId: String,
    availableDelta: Int = 0,
    reservedDelta: Int = 0,
    supplierId: String? = null
) {
    val change = getOrPut(productId to zoneId) { ZoneChange() }
    change.availableDelta += availableDelta
    change.reservedDelta += reservedDelta
    change.supplierId = supplierId ?: change.supplierId
}

private fun MutableMap<Pair<String, String>, ZoneChange>.setAvailable(productId: String, zoneId: String, quantity: Int) {
    val change = getOrPut(productId to zoneId) { ZoneChange() }
    change.setAvailable = quantity
}

private fun affectedProducts(event: WarehouseEvent): Set<String> =
    (listOfNotNull(event.productId) + event.items.map { it.productId }).toSet()

private fun WarehouseEvent.product(): String = productId ?: throw ValidationException("product_id is required for $eventType")

private fun WarehouseEvent.zone(): String = zoneId ?: throw ValidationException("zone_id is required for $eventType")

private fun WarehouseEvent.fromZone(): String = fromZoneId ?: throw ValidationException("from_zone_id is required for $eventType")

private fun WarehouseEvent.toZone(): String = toZoneId ?: throw ValidationException("to_zone_id is required for $eventType")

private fun WarehouseEvent.order(): String = orderId ?: throw ValidationException("order_id is required for $eventType")

private fun WarehouseEvent.quantityValue(): Int = quantity ?: throw ValidationException("quantity is required for $eventType")

private fun WarehouseEvent.countedValue(): Int = countedQuantity ?: quantity ?: throw ValidationException("counted_quantity is required for $eventType")
