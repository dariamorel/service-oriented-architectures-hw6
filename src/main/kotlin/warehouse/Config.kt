package warehouse

data class AppConfig(
    val kafkaBootstrapServers: String = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    val schemaRegistryUrl: String = env("SCHEMA_REGISTRY_URL", "http://localhost:8085"),
    val cassandraContactPoints: String = env("CASSANDRA_CONTACT_POINTS", "localhost:9042"),
    val cassandraDatacenter: String = env("CASSANDRA_DATACENTER", "datacenter1"),
    val cassandraKeyspace: String = env("CASSANDRA_KEYSPACE", "warehouse"),
    val cassandraReplicationFactor: Int = env("CASSANDRA_REPLICATION_FACTOR", "3").toInt(),
    val cassandraConsistency: String = env("CASSANDRA_CONSISTENCY", "QUORUM"),
    val eventsTopic: String = env("WAREHOUSE_EVENTS_TOPIC", "warehouse-events"),
    val dlqTopic: String = env("WAREHOUSE_DLQ_TOPIC", "warehouse-events-dlq"),
    val consumerGroup: String = env("WAREHOUSE_CONSUMER_GROUP", "warehouse-state-consumer"),
    val httpPort: Int = env("HTTP_PORT", "8080").toInt()
)

private fun env(name: String, default: String): String = System.getenv(name) ?: default
