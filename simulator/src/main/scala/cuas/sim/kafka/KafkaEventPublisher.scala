package cuas.sim.kafka

import cuas.common.models.CuasEvent
import cuas.sim.serialization.JsonSerializer
import org.apache.kafka.clients.producer.{Callback, KafkaProducer, ProducerConfig, ProducerRecord, RecordMetadata}
import org.apache.kafka.common.serialization.StringSerializer

import java.util.Properties
import java.util.concurrent.atomic.{AtomicLong, AtomicReference}
import scala.util.Try

/** Type-safe Kafka publisher accepting ONLY `CuasEvent` instances.
  *
  * Because `GroundTruthRecord` does not extend `CuasEvent`, ground-truth records cannot be
  * accidentally passed to this publisher.
  */
trait EventPublisher extends AutoCloseable {
  def publish(event: CuasEvent): Unit
  def flush(): Either[String, Long]
}

final class KafkaEventPublisher(bootstrapServers: String, clientId: String = "cuas-simulator")
    extends EventPublisher {

  private val props: Properties = {
    val p = new Properties()
    p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
    p.put(ProducerConfig.CLIENT_ID_CONFIG, clientId)
    p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    p.put(ProducerConfig.ACKS_CONFIG, "1")
    p.put(ProducerConfig.LINGER_MS_CONFIG, "10")
    p.put(ProducerConfig.BATCH_SIZE_CONFIG, "65536")
    p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4")
    p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000")
    p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "10000")
    p
  }

  private val producer: KafkaProducer[String, String] = new KafkaProducer[String, String](props)
  private val ackedCount = new AtomicLong(0L)
  private val firstError = new AtomicReference[Option[String]](None)

  private val callback: Callback = new Callback {
    override def onCompletion(metadata: RecordMetadata, exception: Exception): Unit =
      if (exception != null) {
        firstError.compareAndSet(None, Some(s"Kafka publish failed: ${exception.getMessage}"))
      } else {
        ackedCount.incrementAndGet()
      }
  }

  override def publish(event: CuasEvent): Unit = {
    val payload = JsonSerializer.toJson(event)
    val record = new ProducerRecord[String, String](event.kafkaTopic, event.partitionKey, payload)
    producer.send(record, callback)
  }

  override def flush(): Either[String, Long] =
    Try(producer.flush()).toEither.left
      .map(err => s"Kafka flush failed: ${err.getMessage}")
      .flatMap { _ =>
        firstError.get() match {
          case Some(err) => Left(err)
          case None      => Right(ackedCount.get())
        }
      }

  override def close(): Unit = producer.close()
}

/** No-op publisher for `--dry-run` benchmarking and local JSON validation. */
final class DryRunPublisher extends EventPublisher {
  private var count: Long = 0L

  override def publish(event: CuasEvent): Unit = {
    val _ = JsonSerializer.toJson(event)
    count += 1L
  }

  override def flush(): Either[String, Long] = Right(count)

  override def close(): Unit = ()
}
