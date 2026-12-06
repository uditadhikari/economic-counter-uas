package cuas.stream

import cuas.stream.config.{DeltaTables, SparkSessionFactory, StreamingConfig, StreamingTriggerMode, WeatherAlignmentMode}
import cuas.stream.gold.GoldAnalyticsJob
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

final class GoldAnalyticsIntegrationSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  private var tempRoot: Path = _
  private var spark: SparkSession = _

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    tempRoot = Files.createTempDirectory("cuas-gold-analytics-test-")
    val baseConfig = StreamingConfig(
      appName = "cuas-gold-integration-test",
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

  private def kafkaMsg(
    topic: String,
    key: String,
    payload: String,
    offset: Long,
    tsIso: String = "2026-04-15T12:00:05Z"
  ): SimulatedKafkaMessage =
    SimulatedKafkaMessage(
      key = key.getBytes(StandardCharsets.UTF_8),
      value = payload.getBytes(StandardCharsets.UTF_8),
      topic = topic,
      partition = 0,
      offset = offset,
      timestamp = Timestamp.from(Instant.parse(tsIso))
    )

  "GoldAnalyticsJob" should "populate all 6 Gold Delta tables with independent checkpoints from Silver tables and show cost_aware savings over baselines" in {
    val ss = spark
    implicit val sqlCtx = ss.sqlContext
    import ss.implicits._

    val testDir = tempRoot.resolve("gold-e2e")
    val config = StreamingConfig(
      appName = "cuas-gold-e2e",
      master = "local[2]",
      deltaBasePath = testDir.resolve("delta"),
      checkpointBasePath = testDir.resolve("checkpoints"),
      watermarkDelay = "10 minutes",
      triggerMode = StreamingTriggerMode.AvailableNow,
      weatherAlignmentMode = WeatherAlignmentMode.AsOfWithLatestFallback,
      shufflePartitions = 2
    )

    val kafkaStream = MemoryStream[SimulatedKafkaMessage]
    val msgs = Vector.newBuilder[SimulatedKafkaMessage]
    var off = 0L
    def nextOff(): Long = { val c = off; off += 1L; c }

    // 1. Live weather (CLEAR)
    msgs += kafkaMsg(
      "weather-events",
      "sector-alpha",
      """{"event_id":"wx-1","event_time":"2026-12-05T19:00:00Z","source_id":"wx-01","schema_version":"1.0","region_id":"sector-alpha","weather_regime":"CLEAR","provider":"open-meteo","temperature_c":15.0,"relative_humidity_pct":50.0,"wind_speed_mps":3.0,"wind_direction_deg":90.0,"precipitation_mm_per_hr":0.0,"visibility_meters":20000.0,"cloud_cover_pct":10.0}""",
      nextOff()
    )

    // 2. All 6 defense resources
    val resources = Seq(
      ("rf-jammer-01", "signal_jamming", 12.0, 500, 50.0, 4000.0, 5.0, 1500.0),
      ("gps-jammer-01", "gps_jamming", 15.0, 500, 100.0, 6000.0, 10.0, 3000.0),
      ("hel-laser-01", "laser_guns", 30.0, 120, 100.0, 3000.0, 10.0, 1500.0),
      ("hpm-microwave-01", "microwave_attack", 120.0, 80, 50.0, 1800.0, 5.0, 600.0),
      ("airburst-gun-01", "burst_shell", 1800.0, 240, 150.0, 3500.0, 5.0, 1800.0),
      ("sam-battery-01", "missiles", 250000.0, 16, 1000.0, 20000.0, 50.0, 12000.0)
    )
    resources.foreach { case (id, cm, cost, maxInv, minR, maxR, minA, maxA) =>
      msgs += kafkaMsg(
        "resource-events",
        id,
        s"""{"event_id":"res-$id","event_time":"2026-04-15T12:00:00Z","source_id":"sim-res","schema_version":"1.0","resource_id":"$id","countermeasure":"$cm","cost_per_shot_usd":$cost,"remaining_inventory":$maxInv,"max_inventory":$maxInv,"cooldown_remaining_sec":0.0,"min_range_meters":$minR,"max_range_meters":$maxR,"min_altitude_meters":$minA,"max_altitude_meters":$maxA,"operational":true}""",
        nextOff()
      )
    }

    // Helper emitting 4 synchronized sensor observations for a track
    def addTrackTick(
      trackId: String,
      parentId: Option[String],
      tsIso: String,
      range: Double,
      az: Double,
      alt: Double,
      speed: Double,
      radial: Double,
      rcs: Double,
      rfActive: Boolean,
      rfFreq: Double,
      gnss: Double,
      spl: Double,
      acFreq: Double,
      thermal: Double,
      groupCount: Option[Int],
      tickIdx: Int
    ): Unit = {
      val parentJson = parentId.fold("null")(p => s""""$p"""")
      val groupJson = groupCount.fold("null")(_.toString)
      msgs += kafkaMsg(
        "radar-events",
        trackId,
        s"""{"event_id":"rad-$trackId-$tickIdx","event_time":"$tsIso","source_id":"radar-1","schema_version":"1.0","track_id":"$trackId","parent_track_id":$parentJson,"detection_available":true,"range_meters":$range,"azimuth_deg":$az,"elevation_deg":10.0,"altitude_meters":$alt,"speed_mps":$speed,"radial_velocity_mps":$radial,"heading_deg":180.0,"angular_rate_deg_per_sec":1.0,"rcs_sqm":$rcs,"speed_std_dev_mps":1.2,"altitude_std_dev_meters":4.0,"signal_to_noise_db":16.0}""",
        nextOff()
      )
      msgs += kafkaMsg(
        "rf-events",
        trackId,
        s"""{"event_id":"rf-$trackId-$tickIdx","event_time":"$tsIso","source_id":"rf-1","schema_version":"1.0","track_id":"$trackId","rf_active":$rfActive,"center_frequency_mhz":${if (rfActive) rfFreq else "null"},"bandwidth_mhz":${if (rfActive) 20.0 else "null"},"received_power_dbm":${if (rfActive) -60.0 else "null"},"gnss_reliance_score":${if (rfActive) gnss else "null"},"link_protocol_confidence":${if (rfActive) 0.85 else "null"},"is_encrypted_link":${if (rfActive) "false" else "null"},"elint_emitter_detected":${if (rfActive) "false" else "null"},"bearing_deg":${if (rfActive) az else "null"},"bearing_std_dev_deg":${if (rfActive) 2.5 else "null"}}""",
        nextOff()
      )
      msgs += kafkaMsg(
        "acoustic-events",
        trackId,
        s"""{"event_id":"ac-$trackId-$tickIdx","event_time":"$tsIso","source_id":"ac-1","schema_version":"1.0","track_id":"$trackId","detection_available":true,"sound_pressure_level_db":$spl,"fundamental_freq_hz":$acFreq,"harmonic_index":0.75,"estimated_range_meters":$range,"range_std_dev_meters":70.0,"bearing_deg":$az,"bearing_std_dev_deg":4.0,"ambient_noise_db":42.0}""",
        nextOff()
      )
      msgs += kafkaMsg(
        "eoir-events",
        trackId,
        s"""{"event_id":"eoir-$trackId-$tickIdx","event_time":"$tsIso","source_id":"eoir-1","schema_version":"1.0","track_id":"$trackId","line_of_sight_clear":true,"thermal_signature_kelvin":$thermal,"optical_confidence":0.88,"estimated_speed_mps":$speed,"speed_std_dev_mps":1.0,"estimated_altitude_meters":$alt,"altitude_std_dev_meters":3.0,"apparent_angular_size_mrad":0.7,"estimated_group_count":$groupJson}""",
        nextOff()
      )
    }

    // 3. Mixed threats: 4 COTS quadcopters, 1 RF-silent scout, 4-unit swarm cluster, 1 standoff carrier + 1 spawned missile
    (1 to 4).foreach { i =>
      addTrackTick(s"cots-$i", None, f"2026-04-15T12:00:${i * 3}%02dZ", 1800.0, 30.0 * i, 120.0, 17.0, -15.0, 0.03, rfActive = true, 2440.0, 0.88, 64.0, 185.0, 318.0, None, 1)
    }
    addTrackTick("scout-1", None, "2026-04-15T12:00:15Z", 1500.0, 150.0, 110.0, 24.0, -2.0, 0.008, rfActive = false, 915.0, 0.10, 58.0, 145.0, 314.0, None, 1)

    // 4-unit spatial-temporal swarm cluster
    (1 to 4).foreach { i =>
      addTrackTick(s"swarm-$i", None, "2026-04-15T12:00:20Z", 1200.0 + i * 20.0, 220.0 + i * 1.0, 110.0 + i * 4.0, 30.0, -25.0, 0.03, rfActive = true, 2450.0, 0.72, 76.0, 210.0, 325.0, Some(6), 1)
    }

    // Standoff carrier + spawned inbound child missile (track split, spaced >8s SAM cooldown)
    addTrackTick("carrier-1", None, "2026-04-15T12:00:18Z", 10500.0, 300.0, 4200.0, 70.0, -3.0, 0.85, rfActive = true, 10500.0, 0.50, 52.0, 110.0, 430.0, None, 1)
    addTrackTick("missile-1", Some("carrier-1"), "2026-04-15T12:00:28Z", 5500.0, 300.0, 1200.0, 280.0, -260.0, 0.02, rfActive = false, 14200.0, 0.20, 92.0, 480.0, 620.0, None, 1)

    // 1 malformed row to verify gold_data_quality propagates quarantine counts & top reason
    msgs += kafkaMsg("radar-events", "corrupt", """{"event_id":"bad-gold", broken""", nextOff())

    kafkaStream.addData(msgs.result(): _*)

    // Run Step 4 Bronze + Silver (Pattern 2 single-pass)
    LiveBronzeSilverJob.startFromKafkaLikeDataFrame(ss, kafkaStream.toDF(), config).awaitTermination()

    // Run Step 5 Gold (all 6 independent streaming queries)
    GoldAnalyticsJob.runAllAndAwait(ss, config)

    // ---- Assert all 6 Gold Delta tables populated cleanly ----
    val eventStatsDf = ss.read.format("delta").load(config.deltaTablePath(DeltaTables.GoldEventStatistics))
    eventStatsDf.count() should be >= 1L
    val evRow = eventStatsDf.head()
    evRow.getAs[Long]("active_track_count") shouldBe 11L
    evRow.getAs[Long]("track_split_count") shouldBe 1L
    evRow.getAs[Long]("swarm_cluster_count") shouldBe 1L
    evRow.getAs[Long]("swarm_track_count") shouldBe 4L
    evRow.getAs[Long]("inbound_missile_tracks") shouldBe 1L
    evRow.getAs[Long]("standoff_orbit_tracks") shouldBe 1L

    val sensorStatsDf = ss.read.format("delta").load(config.deltaTablePath(DeltaTables.GoldSensorStatistics))
    sensorStatsDf.count() shouldBe 4L // radar, rf, acoustic, eoir
    val radarStats = sensorStatsDf.filter($"sensor_type" === "radar").head()
    radarStats.getAs[Long]("total_observations") shouldBe 11L
    radarStats.getAs[Double]("speed_variance") should be > 0.0

    val econMetricsDf = ss.read.format("delta").load(config.deltaTablePath(DeltaTables.GoldEconomicMetrics))
    // 11 tracks x 3 policies = 33 engagement records
    econMetricsDf.count() shouldBe 33L

    val policyCompDf = ss.read.format("delta").load(config.deltaTablePath(DeltaTables.GoldPolicyComparison))
    policyCompDf.count() shouldBe 3L
    val costAwareRow = policyCompDf.filter($"policy_name" === "cost_aware").head()
    val highestPKillRow = policyCompDf.filter($"policy_name" === "always_highest_pkill").head()

    costAwareRow.getAs[Long]("total_engagements") shouldBe 11L
    costAwareRow.getAs[Double]("cumulative_shot_cost_usd") should be < highestPKillRow.getAs[Double]("cumulative_shot_cost_usd")
    costAwareRow.getAs[Double]("cumulative_expected_loss_usd") should be < highestPKillRow.getAs[Double]("cumulative_expected_loss_usd")
    costAwareRow.getAs[Double]("cost_savings_vs_highest_pkill_usd") should be > 200000.0
    costAwareRow.getAs[Double]("expected_loss_savings_vs_highest_pkill_usd") should be > 1000000.0
    costAwareRow.getAs[Long]("missiles_shots") shouldBe 2L // carrier + spawned missile

    val perfDf = ss.read.format("delta").load(config.deltaTablePath(DeltaTables.GoldPipelinePerformance))
    perfDf.count() should be >= 1L
    perfDf.head().getAs[Double]("throughput_events_per_sec") should be > 0.0

    val goldDqDf = ss.read.format("delta").load(config.deltaTablePath(DeltaTables.GoldDataQuality))
    val allDqRow = goldDqDf.filter($"stream_name" === "ALL").head()
    allDqRow.getAs[Long]("quarantined_records") shouldBe 1L
    allDqRow.getAs[String]("top_quarantine_reason") should startWith("MALFORMED_JSON")

    // ---- Assert every Gold query created its own independent checkpoint directory ----
    DeltaTables.allGold.foreach { table =>
      val dir = testDir.resolve("checkpoints").resolve(table)
      withClue(s"Expected independent Gold checkpoint at $dir: ") {
        Files.isDirectory(dir) shouldBe true
        Files.exists(dir.resolve("metadata")) shouldBe true
      }
    }
  }
}
