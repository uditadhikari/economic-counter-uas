package cuas.weather

import cuas.common.models.WeatherEvent
import cuas.weather.json.WeatherJsonSerializer
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.serialization.StringSerializer

import java.util.Properties
import java.util.concurrent.TimeUnit
import scala.util.Try

/** Publisher abstraction for `WeatherEvent` records sent to `weather-events`. */
trait WeatherPublisher extends AutoCloseable {
  def publish(event: WeatherEvent): Either[String, Unit]
}

final class WeatherKafkaPublisher(
  bootstrapServers: String,
  clientId: String = "cuas-weather-collector"
) extends WeatherPublisher {

  private val props: Properties = {
    val p = new Properties()
    p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
    p.put(ProducerConfig.CLIENT_ID_CONFIG, clientId)
    p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    p.put(ProducerConfig.ACKS_CONFIG, "all")
    p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000")
    p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "10000")
    p
  }

  private val producer = new KafkaProducer[String, String](props)

  override def publish(event: WeatherEvent): Either[String, Unit] = {
    val payload = WeatherJsonSerializer.toJson(event)
    val record = new ProducerRecord[String, String](event.kafkaTopic, event.partitionKey, payload)
    Try {
      val _ = producer.send(record).get(10L, TimeUnit.SECONDS)
    }.toEither.left.map(err => s"Failed to publish WeatherEvent to Kafka: ${err.getMessage}")
  }

  override def close(): Unit = producer.close()
}

final class DryRunWeatherPublisher extends WeatherPublisher {
  override def publish(event: WeatherEvent): Either[String, Unit] = {
    val payload = WeatherJsonSerializer.toJson(event)
    println(s"[cuas-weather-collector][dry-run] topic=${event.kafkaTopic} key=${event.partitionKey} payload=$payload")
    Right(())
  }

  override def close(): Unit = ()
}
