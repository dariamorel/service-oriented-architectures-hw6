package warehouse

fun main(args: Array<String>) {
    val config = AppConfig()
    when (args.firstOrNull()) {
        "producer" -> WmsProducer(config).start()
        "consumer" -> WarehouseConsumer(config).start()
        else -> {
            println("Usage: java -jar app.jar producer|consumer")
        }
    }
}
