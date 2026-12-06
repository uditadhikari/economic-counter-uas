package cuas.stream.pipeline

import cuas.stream.bronze.{BronzeSchema, BronzeStreams}
import cuas.stream.config.{DeltaTables, SparkSessionFactory, StreamingConfig, StreamingTriggerMode}
import cuas.stream.silver._
import io.delta.tables.DeltaTable
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.storage.StorageLevel

import java.sql.Timestamp
import java.time.Instant

/** Pattern 2 Single-Pass Streaming Pipeline: Kafka -> In-Memory Bronze Side-Outputs + Silver.
  *
  * Consumes all 6 Kafka topics in a single streaming pass with ZERO intermediate disk reads
  * between Bronze and Silver:
  *   1. Persists raw JSON payloads + Kafka metadata verbatim (including malformed JSON) to the
  *      6 `bronze_*` Delta tables as durable audit/replay logs.
  *   2. Immediately validates every record in memory using pure `SilverValidator` (fail-open per
  *      event: invalid records route to `silver_quarantine` without blocking valid traffic).
  *   3. Applies bounded event-time watermarking and `event_id` deduplication across micro-batches.
  *   4. Updates the in-memory `WeatherTimeline` with newly arrived weather events and enriches
  *      sensor observations in the exact same micro-batch.
  *   5. Persists `silver_weather`, `silver_resources`, `silver_sensor_observations`,
  *      `silver_quarantine`, and per-batch `silver_data_quality`.
  */
object LiveBronzeSilverJob {

  private def buildTrigger(mode: StreamingTriggerMode): Trigger = mode match {
    case StreamingTriggerMode.AvailableNow                => Trigger.AvailableNow()
    case StreamingTriggerMode.ProcessingTime(_, millis)   => Trigger.ProcessingTime(millis)
  }

  private def ensureDeltaTableInitialized(
    spark: SparkSession,
    tablePath: String,
    schema: StructType
  ): Unit =
    if (!DeltaTable.isDeltaTable(spark, tablePath)) {
      val emptyDf = spark.createDataFrame(spark.sparkContext.emptyRDD[Row], schema)
      emptyDf.write.format("delta").mode("ignore").save(tablePath)
    }

  private def initializeAllTables(spark: SparkSession, config: StreamingConfig): Unit = {
    BronzeStreams.all.foreach { spec =>
      BronzeSchema.ensureBronzeTableInitialized(spark, config.deltaTablePath(spec.deltaTableName))
    }
    ensureDeltaTableInitialized(spark, config.deltaTablePath(DeltaTables.SilverWeather), SilverSchemas.weatherSchema)
    ensureDeltaTableInitialized(spark, config.deltaTablePath(DeltaTables.SilverResources), SilverSchemas.resourcesSchema)
    ensureDeltaTableInitialized(
      spark,
      config.deltaTablePath(DeltaTables.SilverSensorObservations),
      SilverSchemas.sensorObservationSchema
    )
    ensureDeltaTableInitialized(spark, config.deltaTablePath(DeltaTables.SilverQuarantine), SilverSchemas.quarantineSchema)
    ensureDeltaTableInitialized(spark, config.deltaTablePath(DeltaTables.SilverDataQuality), SilverSchemas.dataQualitySchema)
  }

  private def seedWeatherTimeline(spark: SparkSession, config: StreamingConfig): WeatherTimeline = {
    import spark.implicits._
    val weatherPath = config.deltaTablePath(DeltaTables.SilverWeather)
    if (!DeltaTable.isDeltaTable(spark, weatherPath)) WeatherTimeline.empty
    else {
      val rows = spark.read
        .format("delta")
        .load(weatherPath)
        .select(
          col("event_id"),
          col("event_time"),
          col("region_id"),
          col("weather_regime"),
          col("temperature_c"),
          col("relative_humidity_pct"),
          col("wind_speed_mps"),
          col("precipitation_mm_per_hr"),
          col("visibility_meters"),
          col("cloud_cover_pct")
        )
        .as[(String, Timestamp, String, String, Option[Double], Option[Double], Option[Double], Option[Double], Option[Double], Option[Double])]
        .collect()

      val snapshots = rows.map {
        case (id, ts, region, regime, tempC, hum, wind, precip, vis, cloud) =>
          WeatherSnapshot(
            eventId = id,
            eventTimeEpochMs = ts.getTime,
            regionId = region,
            weatherRegime = regime,
            temperatureC = tempC,
            relativeHumidityPct = hum,
            windSpeedMps = wind,
            precipitationMmPerHr = precip,
            visibilityMeters = vis,
            cloudCoverPct = cloud
          )
      }
      WeatherTimeline.fromSnapshots(snapshots.toIndexedSeq)
    }
  }

  private def seedWatermarkStates(
    spark: SparkSession,
    config: StreamingConfig
  ): Map[String, SilverWatermarkState] = {
    import spark.implicits._
    val wmDelayMs = config.watermarkDelayMillis

    def loadSimple(tableName: String): SilverWatermarkState = {
      val path = config.deltaTablePath(tableName)
      if (!DeltaTable.isDeltaTable(spark, path)) SilverWatermarkState.empty
      else {
        val pairs = spark.read
          .format("delta")
          .load(path)
          .select(col("event_id"), col("event_time"))
          .as[(String, Timestamp)]
          .collect()
          .map { case (id, ts) => (id, ts.getTime) }
        SilverWatermarkState.fromExisting(pairs.toIndexedSeq, wmDelayMs)
      }
    }

    val sensorStates: Map[String, SilverWatermarkState] = {
      val path = config.deltaTablePath(DeltaTables.SilverSensorObservations)
      if (!DeltaTable.isDeltaTable(spark, path)) Map.empty
      else {
        val rows = spark.read
          .format("delta")
          .load(path)
          .select(col("sensor_type"), col("event_id"), col("event_time"))
          .as[(String, String, Timestamp)]
          .collect()
        rows
          .groupBy(_._1)
          .map { case (sensorType, entries) =>
            val pairs = entries.map { case (_, id, ts) => (id, ts.getTime) }.toIndexedSeq
            sensorType -> SilverWatermarkState.fromExisting(pairs, wmDelayMs)
          }
      }
    }

    Map(
      "weather"   -> loadSimple(DeltaTables.SilverWeather),
      "resources" -> loadSimple(DeltaTables.SilverResources),
      "radar"     -> sensorStates.getOrElse("radar", SilverWatermarkState.empty),
      "rf"        -> sensorStates.getOrElse("rf", SilverWatermarkState.empty),
      "acoustic"  -> sensorStates.getOrElse("acoustic", SilverWatermarkState.empty),
      "eoir"      -> sensorStates.getOrElse("eoir", SilverWatermarkState.empty)
    )
  }

  private def toBronzeRawRecord(row: Row): BronzeRawRecord = {
    val topic = row.getAs[String]("kafka_topic")
    val streamName = BronzeStreams.byTopic.get(topic).map(_.streamName).getOrElse(topic)
    BronzeRawRecord(
      streamName = streamName,
      kafkaKey = Option(row.getAs[String]("kafka_key")),
      rawPayload = Option(row.getAs[String]("raw_payload")),
      kafkaTopic = topic,
      kafkaPartition = row.getAs[Int]("kafka_partition"),
      kafkaOffset = row.getAs[Long]("kafka_offset"),
      kafkaTimestamp = Option(row.getAs[Timestamp]("kafka_timestamp")),
      ingestionTime = row.getAs[Timestamp]("ingestion_time")
    )
  }

  /** Start the Pattern 2 single-pass Kafka -> Bronze + Silver streaming query. */
  def startKafkaStream(spark: SparkSession, config: StreamingConfig): StreamingQuery = {
    val reader = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", config.kafkaBootstrapServers)
      .option("subscribe", BronzeStreams.allKafkaTopicsCsv)
      .option("startingOffsets", config.startingOffsets)
      .option("failOnDataLoss", "false")

    val configuredReader = config.maxOffsetsPerTrigger match {
      case Some(maxOffsets) => reader.option("maxOffsetsPerTrigger", maxOffsets.toString)
      case None             => reader
    }

    startFromKafkaLikeDataFrame(spark, configuredReader.load(), config)
  }

  /** Start the Pattern 2 single-pass query from any Kafka-shaped streaming DataFrame (e.g. MemoryStream in tests). */
  def startFromKafkaLikeDataFrame(
    spark: SparkSession,
    kafkaLikeDf: DataFrame,
    config: StreamingConfig
  ): StreamingQuery = {
    initializeAllTables(spark, config)

    val checkpoint = config.checkpointPath(DeltaTables.LiveBronzeSilverCheckpoint)
    val wmDelayMs = config.watermarkDelayMillis
    val alignmentMode = config.weatherAlignmentMode

    // Stateful in-memory tracking across micro-batches (seeded from existing Silver on restart)
    var weatherTimeline: WeatherTimeline = seedWeatherTimeline(spark, config)
    var watermarkStates: Map[String, SilverWatermarkState] = seedWatermarkStates(spark, config)

    BronzeSchema
      .projectKafkaFrame(kafkaLikeDf)
      .writeStream
      .outputMode("append")
      .queryName(DeltaTables.LiveBronzeSilverCheckpoint)
      .option("checkpointLocation", checkpoint)
      .trigger(buildTrigger(config.triggerMode))
      .foreachBatch { (bronzeBatchDf: DataFrame, batchId: Long) =>
        val batchStartNanos = System.nanoTime()
        val cachedBronze = bronzeBatchDf.persist(StorageLevel.MEMORY_ONLY)
        try {
          val rawSparkRows = cachedBronze.collect()
          if (rawSparkRows.nonEmpty) {
            val batchSpark = cachedBronze.sparkSession
            import batchSpark.implicits._

            val processedTime = Timestamp.from(Instant.now())
            val records = rawSparkRows.map(toBronzeRawRecord).toVector

            // -----------------------------------------------------------------
            // 1. Bronze side-output: persist raw JSON + Kafka metadata verbatim
            //    (retaining malformed/incomplete rows for audit & replay).
            // -----------------------------------------------------------------
            val topicsPresent = records.map(_.kafkaTopic).toSet
            BronzeStreams.all.foreach { spec =>
              if (topicsPresent.contains(spec.kafkaTopic)) {
                cachedBronze
                  .filter(col("kafka_topic") === spec.kafkaTopic)
                  .write
                  .format("delta")
                  .mode("append")
                  .save(config.deltaTablePath(spec.deltaTableName))
              }
            }

            // -----------------------------------------------------------------
            // 2. Single-pass in-memory Silver validation (fail-open per event).
            // -----------------------------------------------------------------
            val weatherValidBuf   = Vector.newBuilder[SilverWeatherRow]
            val resourceValidBuf  = Vector.newBuilder[SilverResourceRow]
            val sensorByStreamBuf = scala.collection.mutable.Map(
              "radar"    -> Vector.newBuilder[SilverSensorObservationRow],
              "rf"       -> Vector.newBuilder[SilverSensorObservationRow],
              "acoustic" -> Vector.newBuilder[SilverSensorObservationRow],
              "eoir"     -> Vector.newBuilder[SilverSensorObservationRow]
            )
            val quarantineBuf = Vector.newBuilder[SilverQuarantineRow]
            val qualityBuf    = Vector.newBuilder[ValidationQualitySample]

            def recordQuarantine(raw: BronzeRawRecord, failure: QuarantineFailure): Unit = {
              quarantineBuf += SilverQuarantineRow(
                stream_name = raw.streamName,
                kafka_topic = raw.kafkaTopic,
                kafka_partition = raw.kafkaPartition,
                kafka_offset = raw.kafkaOffset,
                kafka_timestamp = raw.kafkaTimestamp,
                ingestion_time = raw.ingestionTime,
                quarantined_at = processedTime,
                event_id = failure.eventId,
                raw_payload = raw.rawPayload,
                quarantine_reason = failure.reason
              )
              qualityBuf += ValidationQualitySample(
                streamName = raw.streamName,
                isValid = false,
                eventId = failure.eventId,
                eventTimeEpochMs = None,
                ingestionTimeEpochMs = raw.ingestionTime.getTime,
                isMissingObservation = false,
                hasPartialMissingFields = false
              )
            }

            def recordSensorResult(
              raw: BronzeRawRecord,
              validated: Either[QuarantineFailure, SilverSensorObservationRow]
            ): Unit =
              validated match {
                case Right(row) =>
                  sensorByStreamBuf(raw.streamName) += row
                  qualityBuf += ValidationQualitySample(
                    streamName = raw.streamName,
                    isValid = true,
                    eventId = Some(row.event_id),
                    eventTimeEpochMs = Some(row.event_time.getTime),
                    ingestionTimeEpochMs = raw.ingestionTime.getTime,
                    isMissingObservation = row.is_missing_observation,
                    hasPartialMissingFields = row.detection_available && row.missing_field_count > 0
                  )
                case Left(failure) =>
                  recordQuarantine(raw, failure)
              }

            records.foreach { raw =>
              raw.streamName match {
                case "weather" =>
                  SilverValidator.validateWeather(raw, processedTime) match {
                    case Right(w) =>
                      weatherValidBuf += w
                      qualityBuf += ValidationQualitySample(
                        streamName = "weather",
                        isValid = true,
                        eventId = Some(w.event_id),
                        eventTimeEpochMs = Some(w.event_time.getTime),
                        ingestionTimeEpochMs = raw.ingestionTime.getTime,
                        isMissingObservation = w.is_missing_observation,
                        hasPartialMissingFields = !w.is_missing_observation && w.missing_field_count > 0
                      )
                    case Left(f) => recordQuarantine(raw, f)
                  }

                case "resources" =>
                  SilverValidator.validateResource(raw, processedTime) match {
                    case Right(r) =>
                      resourceValidBuf += r
                      qualityBuf += ValidationQualitySample(
                        streamName = "resources",
                        isValid = true,
                        eventId = Some(r.event_id),
                        eventTimeEpochMs = Some(r.event_time.getTime),
                        ingestionTimeEpochMs = raw.ingestionTime.getTime,
                        isMissingObservation = false,
                        hasPartialMissingFields = false
                      )
                    case Left(f) => recordQuarantine(raw, f)
                  }

                case "radar" =>
                  recordSensorResult(raw, SilverValidator.validateRadar(raw, processedTime))
                case "rf" =>
                  recordSensorResult(raw, SilverValidator.validateRf(raw, processedTime))
                case "acoustic" =>
                  recordSensorResult(raw, SilverValidator.validateAcoustic(raw, processedTime))
                case "eoir" =>
                  recordSensorResult(raw, SilverValidator.validateEoIr(raw, processedTime))
                case other =>
                  recordQuarantine(raw, QuarantineFailure(None, s"UNKNOWN_STREAM: $other"))
              }
            }

            // -----------------------------------------------------------------
            // 3. In-memory watermarking, deduplication, and weather enrichment.
            // -----------------------------------------------------------------
            val dupeCountByStream = scala.collection.mutable.Map.empty[String, Long]
            val lateCountByStream = scala.collection.mutable.Map.empty[String, Long]

            // 3a. Weather first so sensor rows in this exact batch enrich immediately
            val weatherRes = watermarkStates
              .getOrElse("weather", SilverWatermarkState.empty)
              .filterBatch(weatherValidBuf.result(), wmDelayMs)(_.event_id, _.event_time.getTime)
            watermarkStates = watermarkStates.updated("weather", weatherRes.nextState)
            dupeCountByStream.update("weather", weatherRes.duplicateCount)
            lateCountByStream.update("weather", weatherRes.lateCount)

            if (weatherRes.accepted.nonEmpty) {
              weatherTimeline = weatherTimeline.mergedWith(weatherRes.accepted.map(_.toSnapshot))
              weatherRes.accepted.toDS().write
                .format("delta")
                .mode("append")
                .save(config.deltaTablePath(DeltaTables.SilverWeather))
            }

            // 3b. Resources
            val resourceRes = watermarkStates
              .getOrElse("resources", SilverWatermarkState.empty)
              .filterBatch(resourceValidBuf.result(), wmDelayMs)(_.event_id, _.event_time.getTime)
            watermarkStates = watermarkStates.updated("resources", resourceRes.nextState)
            dupeCountByStream.update("resources", resourceRes.duplicateCount)
            lateCountByStream.update("resources", resourceRes.lateCount)

            if (resourceRes.accepted.nonEmpty) {
              resourceRes.accepted.toDS().write
                .format("delta")
                .mode("append")
                .save(config.deltaTablePath(DeltaTables.SilverResources))
            }

            // 3c. Unified sensor observations enriched in memory with latest WeatherTimeline
            val activeTimeline = weatherTimeline
            val acceptedSensors = Vector("radar", "rf", "acoustic", "eoir").flatMap { streamName =>
              val res = watermarkStates
                .getOrElse(streamName, SilverWatermarkState.empty)
                .filterBatch(sensorByStreamBuf(streamName).result(), wmDelayMs)(_.event_id, _.event_time.getTime)
              watermarkStates = watermarkStates.updated(streamName, res.nextState)
              dupeCountByStream.update(streamName, res.duplicateCount)
              lateCountByStream.update(streamName, res.lateCount)
              res.accepted.map { obs =>
                val matched = activeTimeline.lookup(obs.event_time.getTime, alignmentMode)
                obs.withWeather(matched)
              }
            }

            if (acceptedSensors.nonEmpty) {
              acceptedSensors.toDS().write
                .format("delta")
                .mode("append")
                .save(config.deltaTablePath(DeltaTables.SilverSensorObservations))
            }

            // 3d. Quarantine side-output
            val quarantinedRows = quarantineBuf.result()
            if (quarantinedRows.nonEmpty) {
              quarantinedRows.toDS().write
                .format("delta")
                .mode("append")
                .save(config.deltaTablePath(DeltaTables.SilverQuarantine))
            }

            // 3e. Per-batch data quality summary across all streams present in this batch
            val groupedSamples = qualityBuf.result().groupBy(_.streamName)
            val dqRows = groupedSamples.toVector
              .sortBy(_._1)
              .flatMap { case (streamName, samples) =>
                SilverQualityCalculator.computeStreamMetrics(
                  batchId = batchId,
                  streamName = streamName,
                  samples = samples,
                  duplicateCount = dupeCountByStream.getOrElse(streamName, 0L),
                  lateArrivalCount = lateCountByStream.getOrElse(streamName, 0L),
                  computedAt = processedTime
                )
              }

            if (dqRows.nonEmpty) {
              dqRows.toDS().write
                .format("delta")
                .mode("append")
                .save(config.deltaTablePath(DeltaTables.SilverDataQuality))
            }

            val elapsedSec = (System.nanoTime() - batchStartNanos) / 1e9
            val totalDupes = dupeCountByStream.values.sum
            val totalLate = lateCountByStream.values.sum
            val activeRegime = activeTimeline.sortedSnapshots.lastOption.map(_.weatherRegime).getOrElse("NONE")
            println(
              f"[cuas-live-stream] batch=$batchId raw=${records.size} | " +
                f"silver: sensors=${acceptedSensors.size} weather=${weatherRes.accepted.size} resources=${resourceRes.accepted.size} | " +
                f"quarantined=${quarantinedRows.size} dupes=$totalDupes late=$totalLate | " +
                f"weather=$activeRegime ($elapsedSec%.2fs)"
            )
          }
        } finally {
          cachedBronze.unpersist(blocking = false)
        }
      }
      .start()
  }

  /** Run the Pattern 2 single-pass pipeline and await termination. */
  def runAndAwait(spark: SparkSession, config: StreamingConfig): Unit =
    startKafkaStream(spark, config).awaitTermination()
}

/** CLI entrypoint for running the Pattern 2 single-pass live Bronze + Silver pipeline. */
object LiveBronzeSilverApp {
  def main(args: Array[String]): Unit = {
    StreamingConfig.parseArgs(args.toSeq) match {
      case Left(err) =>
        System.err.println(s"[cuas-live-stream] Configuration error: $err")
        sys.exit(1)
      case Right(config) =>
        val spark = SparkSessionFactory.create(config.copy(appName = s"${config.appName}-live-bronze-silver"))
        try {
          println(
            s"[cuas-live-stream] Starting Pattern 2 single-pass Kafka -> Bronze + Silver pipeline"
          )
          println(
            s"[cuas-live-stream] kafka=${config.kafkaBootstrapServers} topics=${BronzeStreams.allKafkaTopicsCsv} " +
              s"delta=${config.deltaBasePath} checkpoints=${config.checkpointBasePath} " +
              s"watermark='${config.watermarkDelay}' weatherAlignment=${config.weatherAlignmentMode.code} " +
              s"trigger=${config.triggerMode.code}"
          )
          LiveBronzeSilverJob.runAndAwait(spark, config)
          println("[cuas-live-stream] Pipeline terminated cleanly.")
        } finally {
          spark.stop()
        }
    }
  }
}

/** End-to-end smoke runner executing the Pattern 2 single-pass pipeline (`Trigger.AvailableNow`)
  * against Kafka and printing row counts + sample rows across all Bronze and Silver Delta tables.
  */
object BronzeSilverSmokeApp {
  def main(args: Array[String]): Unit = {
    StreamingConfig.parseArgs(args.toSeq) match {
      case Left(err) =>
        System.err.println(s"[cuas-smoke] Configuration error: $err")
        sys.exit(1)
      case Right(parsedConfig) =>
        val config = parsedConfig.copy(
          appName = s"${parsedConfig.appName}-bronze-silver-smoke",
          triggerMode = StreamingTriggerMode.AvailableNow
        )
        val spark = SparkSessionFactory.create(config)
        try {
          println(
            s"[cuas-smoke] Running Pattern 2 single-pass Bronze + Silver (6 Kafka topics -> in-memory -> Delta) with Trigger.AvailableNow"
          )
          println(
            s"[cuas-smoke] kafka=${config.kafkaBootstrapServers} delta=${config.deltaBasePath} " +
              s"checkpoints=${config.checkpointBasePath} weatherAlignment=${config.weatherAlignmentMode.code}"
          )

          LiveBronzeSilverJob.runAndAwait(spark, config)

          println("\n=== BRONZE DELTA TABLE COUNTS (audit/replay log side-outputs) ===")
          DeltaTables.allBronze.foreach { table =>
            val path = config.deltaTablePath(table)
            val count = spark.read.format("delta").load(path).count()
            println(f"  $table%-28s : $count%d rows  ($path)")
          }

          println("\n=== SILVER DELTA TABLE COUNTS (in-memory validated & enriched) ===")
          DeltaTables.allSilver.foreach { table =>
            val path = config.deltaTablePath(table)
            val count = spark.read.format("delta").load(path).count()
            println(f"  $table%-28s : $count%d rows  ($path)")
          }

          println("\n=== SAMPLE: bronze_radar (top 3) ===")
          spark.read
            .format("delta")
            .load(config.deltaTablePath(DeltaTables.BronzeRadar))
            .select("kafka_topic", "kafka_partition", "kafka_offset", "kafka_key", "ingestion_time", "raw_payload")
            .show(3, truncate = 80)

          println("=== SAMPLE: silver_weather (top 5) ===")
          spark.read
            .format("delta")
            .load(config.deltaTablePath(DeltaTables.SilverWeather))
            .select(
              "event_id", "event_time", "region_id", "weather_regime", "provider",
              "temperature_c", "temperature_kelvin", "wind_speed_mps", "visibility_meters"
            )
            .show(5, truncate = false)

          println("=== SAMPLE: silver_resources (top 6) ===")
          spark.read
            .format("delta")
            .load(config.deltaTablePath(DeltaTables.SilverResources))
            .select(
              "resource_id", "countermeasure", "cost_per_shot_usd", "remaining_inventory",
              "max_inventory", "inventory_ratio", "is_available_to_engage"
            )
            .show(6, truncate = false)

          println("=== SAMPLE: silver_sensor_observations by sensor_type ===")
          val sensorDf: DataFrame = spark.read
            .format("delta")
            .load(config.deltaTablePath(DeltaTables.SilverSensorObservations))
          sensorDf
            .groupBy("sensor_type", "weather_regime", "weather_alignment_strategy", "is_missing_observation")
            .count()
            .orderBy("sensor_type", "is_missing_observation")
            .show(20, truncate = false)

          println("=== SAMPLE: silver_sensor_observations (top 8) ===")
          sensorDf
            .select(
              "event_id", "event_time", "sensor_type", "track_id", "parent_track_id",
              "detection_available", "range_meters", "speed_mps", "altitude_meters",
              "weather_enriched", "weather_regime", "weather_alignment_strategy"
            )
            .show(8, truncate = false)

          println("=== SAMPLE: silver_data_quality ===")
          spark.read
            .format("delta")
            .load(config.deltaTablePath(DeltaTables.SilverDataQuality))
            .select(
              "batch_id", "stream_name", "total_records", "valid_records", "quarantined_records",
              "duplicate_records", "missing_observation_count", "missing_observation_rate",
              "late_arrival_count", "valid_rate"
            )
            .orderBy("batch_id", "stream_name")
            .show(20, truncate = false)

          println("=== SAMPLE: silver_quarantine (top 5) ===")
          spark.read
            .format("delta")
            .load(config.deltaTablePath(DeltaTables.SilverQuarantine))
            .select("stream_name", "kafka_offset", "event_id", "quarantine_reason")
            .show(5, truncate = 80)
        } finally {
          spark.stop()
        }
    }
  }
}
