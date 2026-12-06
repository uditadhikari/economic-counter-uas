package cuas.stream.silver

import cuas.stream.config.WeatherAlignmentMode
import org.apache.spark.sql.Encoders
import org.apache.spark.sql.types.StructType

import java.sql.Timestamp

/** Typed representation of a raw Kafka message carried in memory across the Bronze -> Silver pass. */
final case class BronzeRawRecord(
  streamName: String,
  kafkaKey: Option[String],
  rawPayload: Option[String],
  kafkaTopic: String,
  kafkaPartition: Int,
  kafkaOffset: Long,
  kafkaTimestamp: Option[Timestamp],
  ingestionTime: Timestamp
)

/** Explicit validation failure routed to `silver_quarantine`. */
final case class QuarantineFailure(
  eventId: Option[String],
  reason: String
)

/** Row written to `silver_quarantine`. */
final case class SilverQuarantineRow(
  stream_name: String,
  kafka_topic: String,
  kafka_partition: Int,
  kafka_offset: Long,
  kafka_timestamp: Option[Timestamp],
  ingestion_time: Timestamp,
  quarantined_at: Timestamp,
  event_id: Option[String],
  raw_payload: Option[String],
  quarantine_reason: String
)

/** Row written to `silver_weather`. */
final case class SilverWeatherRow(
  event_id: String,
  event_time: Timestamp,
  source_id: String,
  schema_version: String,
  region_id: String,
  weather_regime: String,
  provider: String,
  temperature_c: Option[Double],
  temperature_kelvin: Option[Double],
  relative_humidity_pct: Option[Double],
  wind_speed_mps: Option[Double],
  wind_direction_deg: Option[Double],
  precipitation_mm_per_hr: Option[Double],
  visibility_meters: Option[Double],
  cloud_cover_pct: Option[Double],
  is_missing_observation: Boolean,
  missing_field_count: Int,
  kafka_offset: Long,
  ingestion_time: Timestamp,
  processed_time: Timestamp
) {
  def toSnapshot: WeatherSnapshot =
    WeatherSnapshot(
      eventId = event_id,
      eventTimeEpochMs = event_time.getTime,
      regionId = region_id,
      weatherRegime = weather_regime,
      temperatureC = temperature_c,
      relativeHumidityPct = relative_humidity_pct,
      windSpeedMps = wind_speed_mps,
      precipitationMmPerHr = precipitation_mm_per_hr,
      visibilityMeters = visibility_meters,
      cloudCoverPct = cloud_cover_pct
    )
}

/** Row written to `silver_resources`. */
final case class SilverResourceRow(
  event_id: String,
  event_time: Timestamp,
  source_id: String,
  schema_version: String,
  resource_id: String,
  countermeasure: String,
  cost_per_shot_usd: Double,
  remaining_inventory: Int,
  max_inventory: Int,
  inventory_ratio: Double,
  cooldown_remaining_sec: Double,
  min_range_meters: Double,
  max_range_meters: Double,
  min_altitude_meters: Double,
  max_altitude_meters: Double,
  operational: Boolean,
  charge_level_pct: Option[Double],
  is_available_to_engage: Boolean,
  kafka_offset: Long,
  ingestion_time: Timestamp,
  processed_time: Timestamp
)

/** Unified, normalized, weather-enriched sensor observation written to `silver_sensor_observations`. */
final case class SilverSensorObservationRow(
  // Envelope & Track
  event_id: String,
  event_time: Timestamp,
  source_id: String,
  schema_version: String,
  sensor_type: String,
  track_id: String,
  parent_track_id: Option[String],
  // Availability & Missingness Indicators
  detection_available: Boolean,
  is_missing_observation: Boolean,
  missing_field_count: Int,
  observation_completeness: Double,
  // Unified / Normalized Kinematics & Spatial Measurements (SI units, [0, 360) angles)
  range_meters: Option[Double],
  range_std_dev_meters: Option[Double],
  azimuth_deg: Option[Double],
  bearing_deg: Option[Double],
  bearing_std_dev_deg: Option[Double],
  elevation_deg: Option[Double],
  altitude_meters: Option[Double],
  altitude_std_dev_meters: Option[Double],
  speed_mps: Option[Double],
  speed_std_dev_mps: Option[Double],
  radial_velocity_mps: Option[Double],
  heading_deg: Option[Double],
  angular_rate_deg_per_sec: Option[Double],
  rcs_sqm: Option[Double],
  signal_to_noise_db: Option[Double],
  // RF / ELINT Specific
  rf_active: Option[Boolean],
  center_frequency_mhz: Option[Double],
  bandwidth_mhz: Option[Double],
  received_power_dbm: Option[Double],
  gnss_reliance_score: Option[Double],
  link_protocol_confidence: Option[Double],
  is_encrypted_link: Option[Boolean],
  elint_emitter_detected: Option[Boolean],
  // Acoustic Specific
  sound_pressure_level_db: Option[Double],
  fundamental_freq_hz: Option[Double],
  harmonic_index: Option[Double],
  ambient_noise_db: Option[Double],
  // EO/IR Specific
  line_of_sight_clear: Option[Boolean],
  thermal_signature_kelvin: Option[Double],
  optical_confidence: Option[Double],
  apparent_angular_size_mrad: Option[Double],
  estimated_group_count: Option[Int],
  // Weather Enrichment
  weather_enriched: Boolean,
  weather_alignment_strategy: String,
  weather_event_id: Option[String],
  weather_event_time: Option[Timestamp],
  weather_region_id: Option[String],
  weather_regime: Option[String],
  weather_temperature_c: Option[Double],
  weather_relative_humidity_pct: Option[Double],
  weather_wind_speed_mps: Option[Double],
  weather_precipitation_mm_per_hr: Option[Double],
  weather_visibility_meters: Option[Double],
  weather_cloud_cover_pct: Option[Double],
  // Lineage
  kafka_topic: String,
  kafka_partition: Int,
  kafka_offset: Long,
  ingestion_time: Timestamp,
  processed_time: Timestamp
) {
  def withWeather(matched: Option[(WeatherSnapshot, String)]): SilverSensorObservationRow =
    matched match {
      case None =>
        copy(
          weather_enriched = false,
          weather_alignment_strategy = "none",
          weather_event_id = None,
          weather_event_time = None,
          weather_region_id = None,
          weather_regime = None,
          weather_temperature_c = None,
          weather_relative_humidity_pct = None,
          weather_wind_speed_mps = None,
          weather_precipitation_mm_per_hr = None,
          weather_visibility_meters = None,
          weather_cloud_cover_pct = None
        )
      case Some((snap, strategy)) =>
        copy(
          weather_enriched = true,
          weather_alignment_strategy = strategy,
          weather_event_id = Some(snap.eventId),
          weather_event_time = Some(new Timestamp(snap.eventTimeEpochMs)),
          weather_region_id = Some(snap.regionId),
          weather_regime = Some(snap.weatherRegime),
          weather_temperature_c = snap.temperatureC,
          weather_relative_humidity_pct = snap.relativeHumidityPct,
          weather_wind_speed_mps = snap.windSpeedMps,
          weather_precipitation_mm_per_hr = snap.precipitationMmPerHr,
          weather_visibility_meters = snap.visibilityMeters,
          weather_cloud_cover_pct = snap.cloudCoverPct
        )
    }
}

/** Per-batch quality metrics written to `silver_data_quality`. */
final case class SilverDataQualityRow(
  batch_id: Long,
  stream_name: String,
  computed_at: Timestamp,
  min_event_time: Option[Timestamp],
  max_event_time: Option[Timestamp],
  total_records: Long,
  valid_records: Long,
  quarantined_records: Long,
  duplicate_records: Long,
  missing_observation_count: Long,
  missing_observation_rate: Double,
  partial_missing_field_count: Long,
  late_arrival_count: Long,
  late_arrival_rate: Double,
  avg_ingestion_lag_sec: Double,
  valid_rate: Double,
  quarantine_rate: Double
)

/** Compact serializable meteorological snapshot used for in-memory weather enrichment. */
final case class WeatherSnapshot(
  eventId: String,
  eventTimeEpochMs: Long,
  regionId: String,
  weatherRegime: String,
  temperatureC: Option[Double],
  relativeHumidityPct: Option[Double],
  windSpeedMps: Option[Double],
  precipitationMmPerHr: Option[Double],
  visibilityMeters: Option[Double],
  cloudCoverPct: Option[Double]
)

/** Pure, immutable time-ordered weather lookup supporting as-of and latest-fallback alignment. */
final case class WeatherTimeline private (sortedSnapshots: Vector[WeatherSnapshot]) {

  def isEmpty: Boolean = sortedSnapshots.isEmpty

  def nonEmpty: Boolean = sortedSnapshots.nonEmpty

  /** Return a new `WeatherTimeline` with additional snapshots merged and deduplicated by `eventId`. */
  def mergedWith(additional: Seq[WeatherSnapshot]): WeatherTimeline =
    if (additional.isEmpty) this
    else {
      val byId = (sortedSnapshots ++ additional).map(s => s.eventId -> s).toMap
      WeatherTimeline.fromSnapshots(byId.values.toSeq)
    }

  /** Lookup matching weather snapshot for `eventTimeEpochMs` under the configured alignment mode. */
  def lookup(
    eventTimeEpochMs: Long,
    mode: WeatherAlignmentMode
  ): Option[(WeatherSnapshot, String)] = {
    if (sortedSnapshots.isEmpty) None
    else {
      mode match {
        case WeatherAlignmentMode.LatestOnly =>
          Some((sortedSnapshots.last, "latest_only"))

        case WeatherAlignmentMode.AsOfWithLatestFallback =>
          findAsOfIndex(eventTimeEpochMs) match {
            case Some(idx) => Some((sortedSnapshots(idx), "as_of"))
            case None      => Some((sortedSnapshots.last, "latest_fallback"))
          }
      }
    }
  }

  /** Binary search for the rightmost snapshot with `eventTimeEpochMs <= targetMs`. */
  private def findAsOfIndex(targetMs: Long): Option[Int] = {
    var low = 0
    var high = sortedSnapshots.length - 1
    var best = -1
    while (low <= high) {
      val mid = (low + high) >>> 1
      if (sortedSnapshots(mid).eventTimeEpochMs <= targetMs) {
        best = mid
        low = mid + 1
      } else {
        high = mid - 1
      }
    }
    if (best >= 0) Some(best) else None
  }
}

object WeatherTimeline {
  val empty: WeatherTimeline = new WeatherTimeline(Vector.empty)

  def fromSnapshots(snapshots: Seq[WeatherSnapshot]): WeatherTimeline =
    new WeatherTimeline(
      snapshots.toVector.sortBy(s => (s.eventTimeEpochMs, s.eventId))
    )
}

/** Result of applying pure event-time watermarking and `event_id` deduplication to a micro-batch. */
final case class WatermarkFilterResult[A](
  accepted: Vector[A],
  duplicateCount: Long,
  lateCount: Long,
  nextState: SilverWatermarkState
)

/** Pure, bounded in-memory event-time watermark and `event_id` deduplication state.
  *
  * Mirrors Spark's `withWatermark(...).dropDuplicatesWithinWatermark("event_id")` semantics:
  * - Events older than `priorHighWater - watermarkDelayMillis` are dropped as late arrivals.
  * - Repeated `event_id`s (within the same batch or across batches within the watermark window) are dropped.
  * - After each batch, `seenEventIds` older than `newHighWater - watermarkDelayMillis` are evicted so
  *   memory stays bounded by the watermark window.
  */
final case class SilverWatermarkState(
  highWaterEventTimeMs: Option[Long],
  seenEventIds: Map[String, Long]
) {
  def currentWatermarkMs(watermarkDelayMillis: Long): Option[Long] =
    highWaterEventTimeMs.map(_ - watermarkDelayMillis)

  def filterBatch[A](
    items: Seq[A],
    watermarkDelayMillis: Long
  )(
    eventIdOf: A => String,
    eventTimeMsOf: A => Long
  ): WatermarkFilterResult[A] = {
    val activeWatermark = currentWatermarkMs(watermarkDelayMillis)
    val acceptedBuilder = Vector.newBuilder[A]
    var seen = seenEventIds
    var maxTs = highWaterEventTimeMs
    var dupes = 0L
    var lates = 0L

    items.foreach { item =>
      val id = eventIdOf(item)
      val ts = eventTimeMsOf(item)
      val isLate = activeWatermark.exists(wm => ts < wm)
      if (isLate) {
        lates += 1L
      } else if (seen.contains(id)) {
        dupes += 1L
      } else {
        acceptedBuilder += item
        seen = seen.updated(id, ts)
        maxTs = Some(maxTs.fold(ts)(prev => math.max(prev, ts)))
      }
    }

    val nextWatermark = maxTs.map(_ - watermarkDelayMillis)
    val prunedSeen = nextWatermark match {
      case Some(wm) => seen.filter { case (_, ts) => ts >= wm }
      case None     => seen
    }

    WatermarkFilterResult(
      accepted = acceptedBuilder.result(),
      duplicateCount = dupes,
      lateCount = lates,
      nextState = SilverWatermarkState(maxTs, prunedSeen)
    )
  }
}

object SilverWatermarkState {
  val empty: SilverWatermarkState = SilverWatermarkState(None, Map.empty)

  def fromExisting(existing: Seq[(String, Long)], watermarkDelayMillis: Long): SilverWatermarkState =
    if (existing.isEmpty) empty
    else {
      val maxTs = existing.map(_._2).max
      val wm = maxTs - watermarkDelayMillis
      val bounded = existing.filter(_._2 >= wm).toMap
      SilverWatermarkState(Some(maxTs), bounded)
    }
}

/** Lightweight parsed validation summary used to compute `silver_data_quality` per micro-batch. */
final case class ValidationQualitySample(
  streamName: String,
  isValid: Boolean,
  eventId: Option[String],
  eventTimeEpochMs: Option[Long],
  ingestionTimeEpochMs: Long,
  isMissingObservation: Boolean,
  hasPartialMissingFields: Boolean
)

/** Pure functional quality calculator for `silver_data_quality`. */
object SilverQualityCalculator {

  def computeStreamMetrics(
    batchId: Long,
    streamName: String,
    samples: Seq[ValidationQualitySample],
    duplicateCount: Long,
    lateArrivalCount: Long,
    computedAt: Timestamp
  ): Option[SilverDataQualityRow] = {
    if (samples.isEmpty) None
    else {
      val total = samples.size.toLong
      val validSamples = samples.filter(_.isValid)
      val validCount = validSamples.size.toLong
      val quarantinedCount = total - validCount

      val eventTimes = validSamples.flatMap(_.eventTimeEpochMs)
      val minEventTimeMs = if (eventTimes.nonEmpty) Some(eventTimes.min) else None
      val maxEventTimeMs = if (eventTimes.nonEmpty) Some(eventTimes.max) else None

      val missingObsCount = validSamples.count(_.isMissingObservation).toLong
      val partialMissingCount = validSamples.count(_.hasPartialMissingFields).toLong

      val avgIngestionLagSec = {
        val lags = validSamples.flatMap(s => s.eventTimeEpochMs.map(et => (s.ingestionTimeEpochMs - et) / 1000.0))
        if (lags.isEmpty) 0.0 else lags.sum / lags.size.toDouble
      }

      val missingObsRate = if (validCount > 0L) missingObsCount.toDouble / validCount.toDouble else 0.0
      val lateRate = if (validCount > 0L) lateArrivalCount.toDouble / validCount.toDouble else 0.0
      val validRate = validCount.toDouble / total.toDouble
      val quarantineRate = quarantinedCount.toDouble / total.toDouble

      Some(
        SilverDataQualityRow(
          batch_id = batchId,
          stream_name = streamName,
          computed_at = computedAt,
          min_event_time = minEventTimeMs.map(new Timestamp(_)),
          max_event_time = maxEventTimeMs.map(new Timestamp(_)),
          total_records = total,
          valid_records = validCount,
          quarantined_records = quarantinedCount,
          duplicate_records = duplicateCount,
          missing_observation_count = missingObsCount,
          missing_observation_rate = missingObsRate,
          partial_missing_field_count = partialMissingCount,
          late_arrival_count = lateArrivalCount,
          late_arrival_rate = lateRate,
          avg_ingestion_lag_sec = avgIngestionLagSec,
          valid_rate = validRate,
          quarantine_rate = quarantineRate
        )
      )
    }
  }
}

/** Canonical Spark SQL `StructType` definitions for Silver Delta tables (used for empty table initialization). */
object SilverSchemas {
  val quarantineSchema: StructType        = Encoders.product[SilverQuarantineRow].schema
  val weatherSchema: StructType           = Encoders.product[SilverWeatherRow].schema
  val resourcesSchema: StructType         = Encoders.product[SilverResourceRow].schema
  val sensorObservationSchema: StructType = Encoders.product[SilverSensorObservationRow].schema
  val dataQualitySchema: StructType       = Encoders.product[SilverDataQualityRow].schema
}
