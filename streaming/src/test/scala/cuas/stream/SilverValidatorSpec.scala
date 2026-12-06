package cuas.stream

import cuas.stream.config.{StreamingConfig, StreamingTriggerMode, WeatherAlignmentMode}
import cuas.stream.silver._
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.Timestamp
import java.time.Instant

final class SilverValidatorSpec extends AnyFlatSpec with Matchers {

  private val ingestionTs = Timestamp.from(Instant.parse("2026-04-15T12:00:02Z"))
  private val processedTs = Timestamp.from(Instant.parse("2026-04-15T12:00:03Z"))

  private def bronze(stream: String, payload: Option[String], offset: Long = 1L): BronzeRawRecord =
    BronzeRawRecord(
      streamName = stream,
      kafkaKey = Some("key-1"),
      rawPayload = payload,
      kafkaTopic = s"$stream-events",
      kafkaPartition = 0,
      kafkaOffset = offset,
      kafkaTimestamp = Some(ingestionTs),
      ingestionTime = ingestionTs
    )

  "SilverValidator.normalizeAngleDeg" should "wrap negative and >=360 angles into [0, 360)" in {
    SilverValidator.normalizeAngleDeg(-45.0) shouldBe 315.0 +- 1e-9
    SilverValidator.normalizeAngleDeg(405.0) shouldBe 45.0 +- 1e-9
    SilverValidator.normalizeAngleDeg(360.0) shouldBe 0.0 +- 1e-9
    SilverValidator.normalizeAngleDeg(0.0) shouldBe 0.0 +- 1e-9
  }

  "SilverValidator.validateRadar" should "parse, normalize angles/timestamps, and unify radar fields" in {
    val json =
      """{
        |  "event_id": "rad-1",
        |  "event_time": "2026-04-15T14:00:00+02:00",
        |  "source_id": "radar-01",
        |  "schema_version": "1.0",
        |  "track_id": "trk-100",
        |  "parent_track_id": "trk-parent-1",
        |  "detection_available": true,
        |  "range_meters": 2500.5,
        |  "azimuth_deg": -15.0,
        |  "elevation_deg": 12.5,
        |  "altitude_meters": 450.0,
        |  "speed_mps": 280.0,
        |  "radial_velocity_mps": -260.0,
        |  "heading_deg": 375.0,
        |  "angular_rate_deg_per_sec": 1.2,
        |  "rcs_sqm": 0.02,
        |  "speed_std_dev_mps": 2.1,
        |  "altitude_std_dev_meters": 5.0,
        |  "signal_to_noise_db": 18.5
        |}""".stripMargin

    val res = SilverValidator.validateRadar(bronze("radar", Some(json)), processedTs)
    res.isRight shouldBe true
    val row = res.toOption.get
    row.event_id shouldBe "rad-1"
    row.event_time shouldBe Timestamp.from(Instant.parse("2026-04-15T12:00:00Z"))
    row.sensor_type shouldBe "radar"
    row.track_id shouldBe "trk-100"
    row.parent_track_id shouldBe Some("trk-parent-1")
    row.azimuth_deg shouldBe Some(345.0)
    row.bearing_deg shouldBe Some(345.0)
    row.heading_deg shouldBe Some(15.0)
    row.is_missing_observation shouldBe false
    row.missing_field_count shouldBe 0
    row.observation_completeness shouldBe 1.0 +- 1e-9
  }

  it should "flag missing observations when detection_available is false" in {
    val json =
      """{
        |  "event_id": "rad-miss",
        |  "event_time": "2026-04-15T12:00:00Z",
        |  "source_id": "radar-01",
        |  "schema_version": "1.0",
        |  "track_id": "trk-101",
        |  "parent_track_id": null,
        |  "detection_available": false
        |}""".stripMargin

    val row = SilverValidator.validateRadar(bronze("radar", Some(json)), processedTs).toOption.get
    row.detection_available shouldBe false
    row.is_missing_observation shouldBe true
    row.missing_field_count shouldBe 12
    row.observation_completeness shouldBe 0.0 +- 1e-9
  }

  it should "quarantine malformed JSON, missing envelope fields, out-of-bounds values, and ground-truth leakage" in {
    val malformed = SilverValidator.validateRadar(bronze("radar", Some("{not-valid-json")), processedTs)
    malformed.left.toOption.get.reason should startWith("MALFORMED_JSON")

    val nullPayload = SilverValidator.validateRadar(bronze("radar", None), processedTs)
    nullPayload.left.toOption.get.reason should include("null payload")

    val missingEnv = SilverValidator.validateRadar(
      bronze("radar", Some("""{"event_time":"2026-04-15T12:00:00Z","source_id":"r1","schema_version":"1.0","track_id":"t1","detection_available":true}""")),
      processedTs
    )
    missingEnv.left.toOption.get.reason should include("MISSING_REQUIRED_FIELD: event_id")

    val negativeSpeed = SilverValidator.validateRadar(
      bronze("radar", Some("""{"event_id":"e1","event_time":"2026-04-15T12:00:00Z","source_id":"r1","schema_version":"1.0","track_id":"t1","detection_available":true,"speed_mps":-12.0}""")),
      processedTs
    )
    negativeSpeed.left.toOption.get.reason should include("OUT_OF_BOUNDS: speed_mps")

    val leakedGt = SilverValidator.validateRadar(
      bronze("radar", Some("""{"event_id":"e2","event_time":"2026-04-15T12:00:00Z","source_id":"r1","schema_version":"1.0","track_id":"t1","detection_available":true,"true_drone_class":"commercial_quadcopter"}""")),
      processedTs
    )
    leakedGt.left.toOption.get.reason should include("GROUND_TRUTH_LEAKAGE")
  }

  "SilverValidator.validateResource" should "validate envelopes, inventory ratio, and availability" in {
    val validJson =
      """{
        |  "event_id": "res-1",
        |  "event_time": "2026-04-15T12:00:00Z",
        |  "source_id": "resource-sim",
        |  "schema_version": "1.0",
        |  "resource_id": "hel-laser-01",
        |  "countermeasure": "laser_guns",
        |  "cost_per_shot_usd": 30.0,
        |  "remaining_inventory": 90,
        |  "max_inventory": 120,
        |  "cooldown_remaining_sec": 0.0,
        |  "min_range_meters": 100.0,
        |  "max_range_meters": 3000.0,
        |  "min_altitude_meters": 10.0,
        |  "max_altitude_meters": 1500.0,
        |  "operational": true,
        |  "charge_level_pct": 98.0
        |}""".stripMargin

    val row = SilverValidator.validateResource(bronze("resources", Some(validJson)), processedTs).toOption.get
    row.countermeasure shouldBe "laser_guns"
    row.inventory_ratio shouldBe 0.75 +- 1e-9
    row.is_available_to_engage shouldBe true

    val badInventory = validJson.replace("\"remaining_inventory\": 90", "\"remaining_inventory\": 150")
    SilverValidator.validateResource(bronze("resources", Some(badInventory)), processedTs)
      .left.toOption.get.reason should include("OUT_OF_BOUNDS: remaining_inventory")
  }

  "SilverValidator.validateWeather" should "normalize region_id, temperature_kelvin, and wind direction" in {
    val json =
      """{
        |  "event_id": "wx-1",
        |  "event_time": "2026-12-05T19:00:00Z",
        |  "source_id": "weather-collector-01",
        |  "schema_version": "1.0",
        |  "region_id": "Sector-Alpha",
        |  "weather_regime": "rain",
        |  "provider": "open-meteo",
        |  "temperature_c": 10.0,
        |  "relative_humidity_pct": 85.0,
        |  "wind_speed_mps": 6.5,
        |  "wind_direction_deg": -20.0,
        |  "precipitation_mm_per_hr": 2.4,
        |  "visibility_meters": 6000.0,
        |  "cloud_cover_pct": 95.0
        |}""".stripMargin

    val row = SilverValidator.validateWeather(bronze("weather", Some(json)), processedTs).toOption.get
    row.region_id shouldBe "sector-alpha"
    row.weather_regime shouldBe "RAIN"
    row.temperature_kelvin.get shouldBe 283.15 +- 1e-6
    row.wind_direction_deg shouldBe Some(340.0)
    row.is_missing_observation shouldBe false
    row.missing_field_count shouldBe 0
  }

  "WeatherTimeline" should "align as-of when timestamps overlap and fall back to latest when simulated timestamps predate live weather" in {
    val t1 = Instant.parse("2026-12-05T18:00:00Z").toEpochMilli
    val t2 = Instant.parse("2026-12-05T19:00:00Z").toEpochMilli
    val timeline = WeatherTimeline.fromSnapshots(
      Seq(
        WeatherSnapshot("wx-2", t2, "sector-alpha", "STORM", Some(8.0), Some(90.0), Some(16.0), Some(9.0), Some(1500.0), Some(100.0)),
        WeatherSnapshot("wx-1", t1, "sector-alpha", "CLEAR", Some(14.0), Some(50.0), Some(3.0), Some(0.0), Some(20000.0), Some(10.0))
      )
    )

    val simTime = Instant.parse("2026-04-15T12:00:00Z").toEpochMilli
    val (fallbackSnap, fallbackStrategy) = timeline.lookup(simTime, WeatherAlignmentMode.AsOfWithLatestFallback).get
    fallbackSnap.eventId shouldBe "wx-2"
    fallbackSnap.weatherRegime shouldBe "STORM"
    fallbackStrategy shouldBe "latest_fallback"

    val midTime = Instant.parse("2026-12-05T18:30:00Z").toEpochMilli
    val (asOfSnap, asOfStrategy) = timeline.lookup(midTime, WeatherAlignmentMode.AsOfWithLatestFallback).get
    asOfSnap.eventId shouldBe "wx-1"
    asOfSnap.weatherRegime shouldBe "CLEAR"
    asOfStrategy shouldBe "as_of"

    val (latestSnap, latestStrategy) = timeline.lookup(midTime, WeatherAlignmentMode.LatestOnly).get
    latestSnap.eventId shouldBe "wx-2"
    latestStrategy shouldBe "latest_only"
  }

  "SilverWatermarkState" should "deduplicate within and across batches, drop late arrivals, and bound state to watermark window" in {
    val delayMs = 5L * 60L * 1000L // 5 minutes
    val t0 = Instant.parse("2026-04-15T12:10:00Z").toEpochMilli
    val batch1 = Seq(
      ("e1", t0),
      ("e1", t0),
      ("e2", t0 + 1000L)
    )

    val res1 = SilverWatermarkState.empty.filterBatch(batch1, delayMs)(_._1, _._2)
    res1.accepted.map(_._1) shouldBe Vector("e1", "e2")
    res1.duplicateCount shouldBe 1L
    res1.lateCount shouldBe 0L

    // Batch 2: cross-batch duplicate e1, late event older than 12:05:01, and fresh event advancing watermark by 10m
    val batch2 = Seq(
      ("e1", t0),
      ("e-late", t0 - 10L * 60L * 1000L),
      ("e3", t0 + 10L * 60L * 1000L)
    )
    val res2 = res1.nextState.filterBatch(batch2, delayMs)(_._1, _._2)
    res2.accepted.map(_._1) shouldBe Vector("e3")
    res2.duplicateCount shouldBe 1L
    res2.lateCount shouldBe 1L
    // e1 and e2 are now >5m behind e3 (12:20:00), so they must be evicted from bounded seenEventIds
    res2.nextState.seenEventIds.keySet shouldBe Set("e3")
  }

  "SilverQualityCalculator" should "compute valid, quarantined, duplicate, missing, and late-arrival rates" in {
    val baseMs = Instant.parse("2026-04-15T12:10:00Z").toEpochMilli
    val samples = Seq(
      ValidationQualitySample("radar", isValid = true, Some("e1"), Some(baseMs), baseMs + 2000L, isMissingObservation = false, hasPartialMissingFields = false),
      ValidationQualitySample("radar", isValid = true, Some("e1"), Some(baseMs), baseMs + 3000L, isMissingObservation = false, hasPartialMissingFields = false),
      ValidationQualitySample("radar", isValid = true, Some("e2"), Some(baseMs - 120000L), baseMs + 4000L, isMissingObservation = true, hasPartialMissingFields = false),
      ValidationQualitySample("radar", isValid = false, None, None, baseMs + 5000L, isMissingObservation = false, hasPartialMissingFields = false)
    )

    val row = SilverQualityCalculator.computeStreamMetrics(
      batchId = 0L,
      streamName = "radar",
      samples = samples,
      duplicateCount = 1L,
      lateArrivalCount = 1L,
      computedAt = processedTs
    ).get

    row.total_records shouldBe 4L
    row.valid_records shouldBe 3L
    row.quarantined_records shouldBe 1L
    row.duplicate_records shouldBe 1L
    row.missing_observation_count shouldBe 1L
    row.late_arrival_count shouldBe 1L
    row.valid_rate shouldBe 0.75 +- 1e-9
    row.quarantine_rate shouldBe 0.25 +- 1e-9
  }

  "StreamingConfig.parseArgs" should "parse durations, trigger, weather alignment, and independent paths" in {
    StreamingConfig.parseDurationMillis("5 minutes") shouldBe Right(300000L)
    StreamingConfig.parseDurationMillis("30 seconds") shouldBe Right(30000L)
    StreamingConfig.parseDurationMillis("bad-unit").isLeft shouldBe true

    val cfg = StreamingConfig.parseArgs(
      Seq(
        "--bootstrap-servers", "kafka:29092",
        "--max-offsets-per-trigger", "50000",
        "--delta-dir", "data/custom_delta",
        "--checkpoint-dir", "data/custom_ckpt",
        "--watermark-delay", "5 minutes",
        "--trigger", "processing-time:10 seconds",
        "--weather-alignment", "latest-only"
      )
    ).toOption.get

    cfg.kafkaBootstrapServers shouldBe "kafka:29092"
    cfg.maxOffsetsPerTrigger shouldBe Some(50000L)
    cfg.watermarkDelayMillis shouldBe 300000L
    cfg.triggerMode shouldBe StreamingTriggerMode.ProcessingTime("10 seconds", 10000L)
    cfg.weatherAlignmentMode shouldBe WeatherAlignmentMode.LatestOnly
    cfg.checkpointPath("live_bronze_silver") should include("custom_ckpt")
  }
}
