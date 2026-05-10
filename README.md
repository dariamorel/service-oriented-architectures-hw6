# Smart Warehouse

## Запуск

```bash
docker compose up --build
```

Обычный запуск поднимает только `cassandra-1` и запускает consumer с `CASSANDRA_REPLICATION_FACTOR=1`, `CASSANDRA_CONSISTENCY=ONE` для экономии нагрузки.

Полный Cassandra cluster из 3 нод включается отдельно через profile:

```bash
docker compose down -v --remove-orphans
CASSANDRA_CONTACT_POINTS=cassandra-1:9042,cassandra-2:9042,cassandra-3:9042 \
CASSANDRA_REPLICATION_FACTOR=3 \
CASSANDRA_CONSISTENCY=QUORUM \
docker compose --profile cluster up --build
```

## WMS producer

Доступен на http://localhost:8081.

- `GET /health` - проверка, что процесс запущен
- `POST /publish` - публикация события (JSON → Avro → Kafka)

**Публикация события:**
```bash
curl -s -X POST http://localhost:8081/publish \
  -H 'Content-Type: application/json' \
  -d '{"event_id":"evo-v1-001","event_type":"PRODUCT_RECEIVED","schema_version":1,"product_id":"SKU-EVO-V1","zone_id":"ZONE-A","quantity":10,"occurred_at":"2026-05-20T10:00:00Z","sequence_number":1}'
```

```bash
curl -s -X POST http://localhost:8081/publish -H 'Content-Type: application/json' -d '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":100}'
```

```bash
curl -s -X POST http://localhost:8081/publish -H 'Content-Type: application/json' -d '{"event_type":"ORDER_CREATED", "items":[{"product_id":"SKU-001","zone_id":"ZONE-A","quantity":15}]}'
```

## Kafka

Топики: `warehouse-events`, `warehouse-events-dlq`

Доступна на http://localhost:9092.

## Consumer Service

Доступен на http://localhost:8080.
- `GET /health` - проверка, что Kafka и Cassandra доступны
- `GET /metrics` - метрики Prometheus

## Cassandra

Keyspace:
```sql
CREATE KEYSPACE warehouse WITH replication = {
  'class': 'NetworkTopologyStrategy',
  'datacenter1': <replication_factor>
};
```

Таблицы спроектированы под запросы без JOIN:

- `inventory_by_product_zone`: partition key `product_id`, clustering key `zone_id`. Быстрый запрос остатка конкретного товара в зоне и всех зон товара.
- `inventory_by_product`: partition key `product_id`. Остаток конкретного товара по всему складу.
- `inventory_by_zone`: partition key `zone_id`, clustering key `product_id`. Все товары в конкретной зоне.
- `processed_events`: partition key `event_id`. Обработанные запросы (идемпотентность).
- `event_history_by_product`: partition key `product_id`, clustering `occurred_at`, `event_id`. История событий по товару.
- `orders_by_id`: остояние заказов.
- `product_versions`: последний timestamp и sequence для защиты от старых событий.

Запросы к Cassandra:
```sql
docker exec cassandra-1 cqlsh -e "SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-001' AND zone_id = 'ZONE-A';"
```

## DLQ Topic

Чтение DLQ:
```
docker exec kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic warehouse-events-dlq \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 10000
```

## Prometheus + Grafana

Grafana доступна на `http://localhost:3000`, логин `admin`, пароль `admin`.

Prometheus доступен на `http://localhost:9090`.

Просмотр метрик:
```bash
curl -s http://localhost:8080/metrics | grep -E 'events_processed_total|consumer_lag'
```

Метрики:
- `consumer_lag` — отставание consumer от HEAD топика
- `events_processed_total{event_type}` — число успешно обработанных событий
- `event_processing_duration_seconds` — время обработки события
- `cassandra_write_errors_total` — ошибки записи в Cassandra

## Schema Evolution

Для `PRODUCT_RECEIVED` зарегистрированы две Avro-схемы с subject `warehouse.avro.ProductReceived` и compatibility `BACKWARD`.

V1 содержит поля `event_id`, `event_type`, `product_id`, `zone_id`, `quantity`, `occurred_at`, `sequence_number`.

V2 добавляет поле:

```json
{"name": "supplier_id", "type": ["null", "string"], "default": null}
```

Consumer явно определяет версию по наличию поля `supplier_id`. Для V1 в Cassandra записывается `supplier_id = null`, для V2 записывается переданное значение. Новые версии добавляются так: добавить поле с default, зарегистрировать схему при `BACKWARD`, обновить consumer так, чтобы он обрабатывал старую и новую форму.