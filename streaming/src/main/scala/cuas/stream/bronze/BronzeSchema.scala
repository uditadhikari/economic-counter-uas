package cuas.stream.bronze

import cuas.common.models.KafkaTopics
import cuas.stream.config.DeltaTables
import io.delta.tables.DeltaTable
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, Row, SparkSession}

/** Specification binding a Kafka topic to its Bronze Delta audit/replay table. */
final case class BronzeStreamSpec(
  streamName: String,
  kafkaTopic: String,
  deltaTableName: String
)

object BronzeStreams {
  val Radar: BronzeStreamSpec = BronzeStreamSpec(
    streamName = "radar",
    kafkaTopic = KafkaTopics.RadarEvents,
    deltaTableName = DeltaTables.BronzeRadar
  )

  val Rf: BronzeStreamSpec = BronzeStreamSpec(
    streamName = "rf",
    kafkaTopic = KafkaTopics.RfEvents,
    deltaTableName = DeltaTables.BronzeRf
  )

  val Acoustic: BronzeStreamSpec = BronzeStreamSpec(
    streamName = "acoustic",
    kafkaTopic = KafkaTopics.AcousticEvents,
    deltaTableName = DeltaTables.BronzeAcoustic
  )

  val EoIr: BronzeStreamSpec = BronzeStreamSpec(
    streamName = "eoir",
    kafkaTopic = KafkaTopics.EoIrEvents,
    deltaTableName = DeltaTables.BronzeEoIr
  )

  val Resources: BronzeStreamSpec = BronzeStreamSpec(
    streamName = "resources",
    kafkaTopic = KafkaTopics.ResourceEvents,
    deltaTableName = DeltaTables.BronzeResources
  )

  val Weather: BronzeStreamSpec = BronzeStreamSpec(
    streamName = "weather",
    kafkaTopic = KafkaTopics.WeatherEvents,
    deltaTableName = DeltaTables.BronzeWeather
  )

  val sensorStreams: Vector[BronzeStreamSpec] = Vector(Radar, Rf, Acoustic, EoIr)

  val all: Vector[BronzeStreamSpec] = Vector(Radar, Rf, Acoustic, EoIr, Resources, Weather)

  val byTopic: Map[String, BronzeStreamSpec] =
    all.map(s => s.kafkaTopic -> s).toMap

  val allKafkaTopicsCsv: String =
    all.map(_.kafkaTopic).mkString(",")
}

/** Canonical Bronze Delta table schema preserving raw JSON payloads and Kafka metadata. */
object BronzeSchema {
  val schema: StructType = StructType(
    Seq(
      StructField("kafka_key", StringType, nullable = true),
      StructField("raw_payload", StringType, nullable = true),
      StructField("kafka_topic", StringType, nullable = false),
      StructField("kafka_partition", IntegerType, nullable = false),
      StructField("kafka_offset", LongType, nullable = false),
      StructField("kafka_timestamp", TimestampType, nullable = true),
      StructField("ingestion_time", TimestampType, nullable = false)
    )
  )

  /** Pure DataFrame projection from Spark's Kafka source schema to the canonical Bronze schema.
    * Retains malformed/incomplete payloads verbatim without dropping any rows.
    */
  def projectKafkaFrame(kafkaDf: DataFrame): DataFrame =
    kafkaDf.select(
      col("key").cast(StringType).as("kafka_key"),
      col("value").cast(StringType).as("raw_payload"),
      col("topic").cast(StringType).as("kafka_topic"),
      col("partition").cast(IntegerType).as("kafka_partition"),
      col("offset").cast(LongType).as("kafka_offset"),
      col("timestamp").cast(TimestampType).as("kafka_timestamp"),
      current_timestamp().as("ingestion_time")
    )

  /** Initialize an empty Bronze Delta table with the canonical schema if it does not yet exist. */
  def ensureBronzeTableInitialized(spark: SparkSession, tablePath: String): Unit =
    if (!DeltaTable.isDeltaTable(spark, tablePath)) {
      val emptyDf = spark.createDataFrame(spark.sparkContext.emptyRDD[Row], schema)
      emptyDf.write.format("delta").mode("ignore").save(tablePath)
    }
}
