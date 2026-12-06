package cuas.stream

import cuas.stream.config.{DeltaTables, SparkSessionFactory, StreamingConfig, StreamingTriggerMode, WeatherAlignmentMode}
import cuas.stream.pipeline.LiveBronzeSilverJob
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.streaming.MemoryStream
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.sql.Timestamp
import java.time.Instant
import java.util.Comparator

final case class SimulatedKafkaMessage(
  key: Array[Byte],
  value: Array[Byte],
  topic: String,
  partition: Int,
  offset: Long,
  timestamp: Timestamp
)

final class BronzeSilverIntegrationSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  private var tempRoot: Path = _
  private var spark: SparkSession = _

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    tempRoot = Files.createTempDirectory("cuas-pattern2-bronze-silver-test-")
    val baseConfig = StreamingConfig(
      appName = "cuas-pattern2-integration-test",
      master = "local[2]",
      deltaBasePath = tempRoot.resolve("delta"),
      checkpointBasePath = tempRoot.resolve("checkpoints"),
      shufflePartitions = 2
    )
    spark = SparkSessionFactory.create(baseConfig)
  }

  override protected def afterAll(): Unit = {
    try {
      if (spark != null) spark.stop()
    } finally {
      if (tempRoot != null && Files.exists(tempRoot)) {
        val stream = Files.walk(tempRoot)
        try {
          stream.sorted(Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
        } finally {
          stream.close()
        }
      }
      super.afterAll()
    }
  }

  private def msg(
    topic: String,
    key: String,
    payload: String,
    offset: Long,
    tsIso: String = "2026-04-15T12:00:05Z",
    partition: Int = 0
  ): SimulatedKafkaMessage =
    SimulatedKafkaMessage(
      key = if (key == null) null else key.getBytes(StandardCharsets.UTF_8),
      value = if (payload == null) null else payload.getBytes(StandardCharsets.UTF_8),
      topic = topic,
      partition = partition,
      offset = offset,
      timestamp = Timestamp.from(Instant.parse(tsIso))
    )

  "LiveBronzeSilverJob (Pattern 2 single-pass)" should "side-write raw+malformed JSON to Bronze and transform, quarantine, deduplicate, watermark, and weather-enrich Silver in memory in one pass" in {
    val ss = spark
    implicit val sqlCtx = ss.sqlContext
    import ss.implicits._

    val testDir = tempRoot.resolve("e2e")
    val config = StreamingConfig(
      appName = "cuas-pattern2-e2e",
      master = "local[2]",
      deltaBasePath = testDir.resolve("delta"),
      checkpointBasePath = testDir.resolve("checkpoints"),
      watermarkDelay = "5 minutes",
      triggerMode = StreamingTriggerMode.AvailableNow,
      weatherAlignmentMode = WeatherAlignmentMode.AsOfWithLatestFallback,
      shufflePartitions = 2
    )

    // Single unified Kafka-shaped MemoryStream simulating subscription to all 6 Kafka topics
    val kafkaStream = MemoryStream[SimulatedKafkaMessage]

    // ---- Batch 1: events across all 6 topics arriving in the same micro-batch ----
    kafkaStream.addData(
      // Weather (live 2026-12-05 timestamp + duplicate + invalid enum)
      msg(
        "weather-events",
        "sector-alpha",
        """{"event_id":"wx-001","event_time":"2026-12-05T19:00:00Z","source_id":"weather-01","schema_version":"1.0","region_id":"Sector-Alpha","weather_regime":"STORM","provider":"open-meteo","temperature_c":12.0,"relative_humidity_pct":92.0,"wind_speed_mps":15.5,"wind_direction_deg":-10.0,"precipitation_mm_per_hr":8.5,"visibility_meters":1200.0,"cloud_cover_pct":100.0}""",
        offset = 0L
      ),
      msg(
        "weather-events",
        "sector-alpha",
        """{"event_id":"wx-001","event_time":"2026-12-05T19:00:00Z","source_id":"weather-01","schema_version":"1.0","region_id":"Sector-Alpha","weather_regime":"STORM","provider":"open-meteo","temperature_c":12.0}""",
        offset = 1L
      ),
      msg(
        "weather-events",
        "sector-alpha",
        """{"event_id":"wx-bad","event_time":"2026-12-05T19:01:00Z","source_id":"weather-01","schema_version":"1.0","region_id":"sector-alpha","weather_regime":"TORNADO","provider":"open-meteo"}""",
        offset = 2L
      ),
      // Resources (valid + out-of-bounds negative cost)
      msg(
        "resource-events",
        "hel-laser-01",
        """{"event_id":"res-001","event_time":"2026-04-15T12:00:00Z","source_id":"sim-res","schema_version":"1.0","resource_id":"hel-laser-01","countermeasure":"laser_guns","cost_per_shot_usd":30.0,"remaining_inventory":100,"max_inventory":120,"cooldown_remaining_sec":0.0,"min_range_meters":100.0,"max_range_meters":3000.0,"min_altitude_meters":10.0,"max_altitude_meters":1500.0,"operational":true,"charge_level_pct":96.0}""",
        offset = 0L
      ),
      msg(
        "resource-events",
        "bad-res",
        """{"event_id":"res-bad","event_time":"2026-04-15T12:00:00Z","source_id":"sim-res","schema_version":"1.0","resource_id":"bad-res","countermeasure":"laser_guns","cost_per_shot_usd":-5.0,"remaining_inventory":10,"max_inventory":10,"cooldown_remaining_sec":0.0,"min_range_meters":100.0,"max_range_meters":3000.0,"min_altitude_meters":10.0,"max_altitude_meters":1500.0,"operational":true}""",
        offset = 1L
      ),
      // Radar: valid + duplicate + missing detection + malformed JSON + ground-truth leak
      msg(
        "radar-events",
        "trk-1",
        """{"event_id":"rad-001","event_time":"2026-04-15T12:10:00Z","source_id":"radar-01","schema_version":"1.0","track_id":"trk-1","parent_track_id":null,"detection_available":true,"range_meters":2200.0,"azimuth_deg":-30.0,"elevation_deg":15.0,"altitude_meters":300.0,"speed_mps":45.0,"radial_velocity_mps":-40.0,"heading_deg":390.0,"angular_rate_deg_per_sec":2.0,"rcs_sqm":0.03,"speed_std_dev_mps":1.5,"altitude_std_dev_meters":4.5,"signal_to_noise_db":14.0}""",
        offset = 0L
      ),
      msg(
        "radar-events",
        "trk-1",
        """{"event_id":"rad-001","event_time":"2026-04-15T12:10:00Z","source_id":"radar-01","schema_version":"1.0","track_id":"trk-1","parent_track_id":null,"detection_available":true,"range_meters":2200.0,"azimuth_deg":-30.0,"speed_mps":45.0}""",
        offset = 1L
      ),
      msg(
        "radar-events",
        "trk-2",
        """{"event_id":"rad-002","event_time":"2026-04-15T12:10:01Z","source_id":"radar-01","schema_version":"1.0","track_id":"trk-2","parent_track_id":null,"detection_available":false}""",
        offset = 2L
      ),
      msg(
        "radar-events",
        "trk-corrupt",
        """{"event_id":"rad-corrupt", truncated""",
        offset = 3L
      ),
      msg(
        "radar-events",
        "trk-leak",
        """{"event_id":"rad-leak","event_time":"2026-04-15T12:10:02Z","source_id":"radar-01","schema_version":"1.0","track_id":"trk-leak","detection_available":true,"true_drone_class":"commercial_quadcopter"}""",
        offset = 4L
      ),
      // RF, Acoustic, EO/IR valid observations
      msg(
        "rf-events",
        "trk-1",
        """{"event_id":"rf-001","event_time":"2026-04-15T12:10:00Z","source_id":"rf-01","schema_version":"1.0","track_id":"trk-1","rf_active":true,"center_frequency_mhz":2440.0,"bandwidth_mhz":20.0,"received_power_dbm":-60.0,"gnss_reliance_score":0.85,"link_protocol_confidence":0.9,"is_encrypted_link":false,"elint_emitter_detected":false,"bearing_deg":370.0,"bearing_std_dev_deg":2.5}""",
        offset = 0L
      ),
      msg(
        "acoustic-events",
        "trk-1",
        """{"event_id":"ac-001","event_time":"2026-04-15T12:10:00Z","source_id":"ac-01","schema_version":"1.0","track_id":"trk-1","detection_available":true,"sound_pressure_level_db":68.0,"fundamental_freq_hz":190.0,"harmonic_index":0.75,"estimated_range_meters":1100.0,"range_std_dev_meters":80.0,"bearing_deg":-5.0,"bearing_std_dev_deg":4.0,"ambient_noise_db":48.0}""",
        offset = 0L
      ),
      msg(
        "eoir-events",
        "trk-1",
        """{"event_id":"eoir-001","event_time":"2026-04-15T12:10:00Z","source_id":"eoir-01","schema_version":"1.0","track_id":"trk-1","line_of_sight_clear":true,"thermal_signature_kelvin":322.0,"optical_confidence":0.88,"estimated_speed_mps":44.0,"speed_std_dev_mps":1.1,"estimated_altitude_meters":298.0,"altitude_std_dev_meters":3.0,"apparent_angular_size_mrad":0.6,"estimated_group_count":null}""",
        offset = 0L
      )
    )

    // Execute Batch 1 in a single pass
    LiveBronzeSilverJob.startFromKafkaLikeDataFrame(ss, kafkaStream.toDF(), config).awaitTermination()

    // ---- Assert Bronze side-output retained ALL rows (including malformed & leaked JSON) with Kafka metadata ----
    val bronzeRadarDf = ss.read.format("delta").load(config.deltaTablePath(DeltaTables.BronzeRadar))
    bronzeRadarDf.count() shouldBe 5L
    bronzeRadarDf.filter($"raw_payload".contains("truncated")).count() shouldBe 1L
    bronzeRadarDf.filter($"kafka_topic" === "radar-events" && $"kafka_offset" === 3L).count() shouldBe 1L

    // ---- Assert Silver Weather deduplicated + normalized ----
    val silverWeatherDf = ss.read.format("delta").load(config.deltaTablePath(DeltaTables.SilverWeather))
    silverWeatherDf.count() shouldBe 1L
    val wxRow = silverWeatherDf.head()
    wxRow.getAs[String]("event_id") shouldBe "wx-001"
    wxRow.getAs[String]("region_id") shouldBe "sector-alpha"
    wxRow.getAs[String]("weather_regime") shouldBe "STORM"
    wxRow.getAs[Double]("temperature_kelvin") shouldBe 285.15 +- 1e-6
    wxRow.getAs[Double]("wind_direction_deg") shouldBe 350.0 +- 1e-6

    // ---- Assert Silver Resources validated ----
    val silverResDf = ss.read.format("delta").load(config.deltaTablePath(DeltaTables.SilverResources))
    silverResDf.count() shouldBe 1L
    silverResDf.head().getAs[Boolean]("is_available_to_engage") shouldBe true

    // ---- Assert Silver Sensor Observations enriched in memory in the exact same batch ----
    val silverSensorDf = ss.read.format("delta").load(config.deltaTablePath(DeltaTables.SilverSensorObservations))
    silverSensorDf.count() shouldBe 5L

    val radRow = silverSensorDf.filter($"event_id" === "rad-001").head()
    radRow.getAs[Double]("azimuth_deg") shouldBe 330.0 +- 1e-6
    radRow.getAs[Double]("bearing_deg") shouldBe 330.0 +- 1e-6
    radRow.getAs[Double]("heading_deg") shouldBe 30.0 +- 1e-6
    radRow.getAs[Boolean]("weather_enriched") shouldBe true
    radRow.getAs[String]("weather_regime") shouldBe "STORM"
    radRow.getAs[String]("weather_alignment_strategy") shouldBe "latest_fallback"

    val radMissRow = silverSensorDf.filter($"event_id" === "rad-002").head()
    radMissRow.getAs[Boolean]("is_missing_observation") shouldBe true

    silverSensorDf.filter($"event_id" === "rf-001").head().getAs[Double]("bearing_deg") shouldBe 10.0 +- 1e-6
    silverSensorDf.filter($"event_id" === "ac-001").head().getAs[Double]("bearing_deg") shouldBe 355.0 +- 1e-6
    silverSensorDf.filter($"event_id" === "eoir-001").head().getAs[Double]("speed_mps") shouldBe 44.0 +- 1e-6

    // ---- Assert Silver Quarantine captured all 4 invalid records with explicit reasons ----
    val quarantineDf = ss.read.format("delta").load(config.deltaTablePath(DeltaTables.SilverQuarantine))
    quarantineDf.count() shouldBe 4L
    val reasons = quarantineDf.select("quarantine_reason").as[String].collect().toVector
    reasons.exists(_.startsWith("MALFORMED_JSON")) shouldBe true
    reasons.exists(_.startsWith("GROUND_TRUTH_LEAKAGE")) shouldBe true
    reasons.exists(_.startsWith("INVALID_ENUM")) shouldBe true
    reasons.exists(_.startsWith("OUT_OF_BOUNDS")) shouldBe true

    // ---- Assert Silver Data Quality metrics for Batch 1 ----
    val radarDq = ss.read.format("delta").load(config.deltaTablePath(DeltaTables.SilverDataQuality))
      .filter($"stream_name" === "radar")
      .head()
    radarDq.getAs[Long]("total_records") shouldBe 5L
    radarDq.getAs[Long]("valid_records") shouldBe 3L
    radarDq.getAs[Long]("quarantined_records") shouldBe 2L
    radarDq.getAs[Long]("duplicate_records") shouldBe 1L
    radarDq.getAs[Long]("missing_observation_count") shouldBe 1L

    // ---- Batch 2 (after query restart): cross-batch duplicate + severely late event + new valid event ----
    kafkaStream.addData(
      msg(
        "radar-events",
        "trk-1",
        """{"event_id":"rad-001","event_time":"2026-04-15T12:10:00Z","source_id":"radar-01","schema_version":"1.0","track_id":"trk-1","detection_available":true,"range_meters":2200.0}""",
        offset = 5L
      ),
      msg(
        "radar-events",
        "trk-late",
        """{"event_id":"rad-late","event_time":"2026-04-15T12:00:00Z","source_id":"radar-01","schema_version":"1.0","track_id":"trk-late","detection_available":true,"range_meters":1800.0}""",
        offset = 6L
      ),
      msg(
        "radar-events",
        "trk-3",
        """{"event_id":"rad-003","event_time":"2026-04-15T12:12:00Z","source_id":"radar-01","schema_version":"1.0","track_id":"trk-3","detection_available":true,"range_meters":1900.0,"speed_mps":60.0}""",
        offset = 7L
      )
    )

    LiveBronzeSilverJob.startFromKafkaLikeDataFrame(ss, kafkaStream.toDF(), config).awaitTermination()

    val silverAfterBatch2 = ss.read.format("delta").load(config.deltaTablePath(DeltaTables.SilverSensorObservations))
    val idsAfterBatch2 = silverAfterBatch2.select("event_id").as[String].collect().toVector
    idsAfterBatch2.count(_ == "rad-001") shouldBe 1 // cross-batch duplicate dropped after restart
    idsAfterBatch2 should contain("rad-003")        // new valid event accepted and weather-enriched
    idsAfterBatch2 should not contain "rad-late"    // late event beyond 5m watermark dropped

    // Verify rad-003 retained weather enrichment from persisted silver_weather across restart
    val rad3Row = silverAfterBatch2.filter($"event_id" === "rad-003").head()
    rad3Row.getAs[Boolean]("weather_enriched") shouldBe true
    rad3Row.getAs[String]("weather_regime") shouldBe "STORM"

    // Verify Batch 2 DQ accurately counted both the cross-batch duplicate and the late arrival
    val radarBatch2Dq = ss.read.format("delta").load(config.deltaTablePath(DeltaTables.SilverDataQuality))
      .filter($"stream_name" === "radar" && $"batch_id" === 1L)
      .head()
    radarBatch2Dq.getAs[Long]("duplicate_records") shouldBe 1L
    radarBatch2Dq.getAs[Long]("late_arrival_count") shouldBe 1L

    // Verify single-pass checkpoint exists
    val ckptDir = testDir.resolve("checkpoints").resolve(DeltaTables.LiveBronzeSilverCheckpoint)
    Files.isDirectory(ckptDir) shouldBe true
    Files.exists(ckptDir.resolve("metadata")) shouldBe true
  }
}
