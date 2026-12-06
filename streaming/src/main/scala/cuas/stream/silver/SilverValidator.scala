package cuas.stream.silver

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import cuas.common.models.{Countermeasure, SensorType, WeatherRegime}

import java.sql.Timestamp
import java.time.{Instant, OffsetDateTime}
import scala.jdk.CollectionConverters._
import scala.util.Try

/** Pure, deterministic functional parser, schema validator, and unit normalizer for all 6 C-UAS streams.
  *
  * All parsing and validation errors return `Left(QuarantineFailure)` with explicit diagnostic reasons;
  * no business-logic exceptions or `null` returns escape this module.
  */
object SilverValidator {

  private val mapper: ObjectMapper = new ObjectMapper()

  /** Forbidden ground-truth fields that MUST NEVER appear in observed telemetry streams. */
  val ForbiddenGroundTruthFields: Set[String] = Set(
    "true_drone_class",
    "true_cost",
    "true_cost_usd",
    "true_asset_risk_usd",
    "ground_truth"
  )

  private final case class Envelope(
    eventId: String,
    eventTime: Timestamp,
    sourceId: String,
    schemaVersion: String
  )

  // ---------------------------------------------------------------------------
  // Pure Normalization & Extraction Helpers
  // ---------------------------------------------------------------------------

  /** Wrap an angle in degrees into the canonical half-open interval `[0.0, 360.0)`. */
  def normalizeAngleDeg(deg: Double): Double = {
    val wrapped = ((deg % 360.0) + 360.0) % 360.0
    if (wrapped == 360.0 || wrapped == -0.0) 0.0 else wrapped
  }

  /** Parse ISO-8601 UTC or offset timestamp string into a UTC `java.sql.Timestamp`. */
  def parseUtcTimestamp(raw: String): Either[String, Timestamp] = {
    val trimmed = raw.trim
    Try(Instant.parse(trimmed))
      .orElse(Try(OffsetDateTime.parse(trimmed).toInstant))
      .toEither
      .map(Timestamp.from)
      .left
      .map(_ => s"INVALID_TIMESTAMP: event_time='$raw'")
  }

  private def parseJsonObject(rawPayloadOpt: Option[String]): Either[QuarantineFailure, JsonNode] =
    rawPayloadOpt match {
      case None =>
        Left(QuarantineFailure(None, "MALFORMED_JSON: null payload"))
      case Some(raw) if raw.trim.isEmpty =>
        Left(QuarantineFailure(None, "MALFORMED_JSON: empty payload"))
      case Some(raw) =>
        Try(mapper.readTree(raw)).toEither match {
          case Left(err) =>
            val msg = Option(err.getMessage).map(_.take(200)).getOrElse("parse error")
            Left(QuarantineFailure(None, s"MALFORMED_JSON: $msg"))
          case Right(node) if node == null || !node.isObject =>
            Left(QuarantineFailure(None, "MALFORMED_JSON: root JSON value must be an object"))
          case Right(node) =>
            val fieldNames = node.fieldNames().asScala.toSet
            val leaked = fieldNames.intersect(ForbiddenGroundTruthFields)
            val bestEffortEventId = extractBestEffortEventId(node)
            if (leaked.nonEmpty) {
              Left(
                QuarantineFailure(
                  bestEffortEventId,
                  s"GROUND_TRUTH_LEAKAGE: forbidden field(s) ${leaked.toVector.sorted.mkString(",")}"
                )
              )
            } else {
              Right(node)
            }
        }
    }

  private def extractBestEffortEventId(node: JsonNode): Option[String] =
    Option(node.get("event_id")).filter(_.isTextual).map(_.asText().trim).filter(_.nonEmpty)

  private def requiredString(node: JsonNode, field: String): Either[String, String] =
    Option(node.get(field)) match {
      case None | Some(null) => Left(s"MISSING_REQUIRED_FIELD: $field")
      case Some(n) if n.isNull => Left(s"MISSING_REQUIRED_FIELD: $field")
      case Some(n) if !n.isTextual => Left(s"TYPE_MISMATCH: $field must be string")
      case Some(n) =>
        val trimmed = n.asText().trim
        if (trimmed.isEmpty) Left(s"MISSING_REQUIRED_FIELD: $field is blank")
        else Right(trimmed)
    }

  private def optionalString(node: JsonNode, field: String): Either[String, Option[String]] =
    Option(node.get(field)) match {
      case None | Some(null) => Right(None)
      case Some(n) if n.isNull => Right(None)
      case Some(n) if !n.isTextual => Left(s"TYPE_MISMATCH: $field must be string or null")
      case Some(n) =>
        val trimmed = n.asText().trim
        Right(if (trimmed.isEmpty) None else Some(trimmed))
    }

  private def requiredBoolean(node: JsonNode, field: String): Either[String, Boolean] =
    Option(node.get(field)) match {
      case None | Some(null) => Left(s"MISSING_REQUIRED_FIELD: $field")
      case Some(n) if n.isNull => Left(s"MISSING_REQUIRED_FIELD: $field")
      case Some(n) if !n.isBoolean => Left(s"TYPE_MISMATCH: $field must be boolean")
      case Some(n) => Right(n.asBoolean())
    }

  private def optionalBoolean(node: JsonNode, field: String): Either[String, Option[Boolean]] =
    Option(node.get(field)) match {
      case None | Some(null) => Right(None)
      case Some(n) if n.isNull => Right(None)
      case Some(n) if !n.isBoolean => Left(s"TYPE_MISMATCH: $field must be boolean or null")
      case Some(n) => Right(Some(n.asBoolean()))
    }

  private def requiredDouble(
    node: JsonNode,
    field: String,
    min: Double,
    max: Double,
    strictMin: Boolean = false
  ): Either[String, Double] =
    Option(node.get(field)) match {
      case None | Some(null) => Left(s"MISSING_REQUIRED_FIELD: $field")
      case Some(n) if n.isNull => Left(s"MISSING_REQUIRED_FIELD: $field")
      case Some(n) if !n.isNumber => Left(s"TYPE_MISMATCH: $field must be number")
      case Some(n) =>
        val v = n.asDouble()
        validateDoubleBounds(field, v, min, max, strictMin)
    }

  private def optionalDouble(
    node: JsonNode,
    field: String,
    min: Double,
    max: Double,
    strictMin: Boolean = false
  ): Either[String, Option[Double]] =
    Option(node.get(field)) match {
      case None | Some(null) => Right(None)
      case Some(n) if n.isNull => Right(None)
      case Some(n) if !n.isNumber => Left(s"TYPE_MISMATCH: $field must be number or null")
      case Some(n) =>
        validateDoubleBounds(field, n.asDouble(), min, max, strictMin).map(Some(_))
    }

  private def validateDoubleBounds(
    field: String,
    v: Double,
    min: Double,
    max: Double,
    strictMin: Boolean
  ): Either[String, Double] = {
    val lowerOk = if (strictMin) v > min else v >= min
    if (v.isNaN || v.isInfinite) Left(s"OUT_OF_BOUNDS: $field is non-finite")
    else if (!lowerOk || v > max) {
      val op = if (strictMin) "(" else "["
      Left(s"OUT_OF_BOUNDS: $field=$v outside $op$min, $max]")
    } else Right(v)
  }

  private def requiredInt(node: JsonNode, field: String, min: Int, max: Int): Either[String, Int] =
    Option(node.get(field)) match {
      case None | Some(null) => Left(s"MISSING_REQUIRED_FIELD: $field")
      case Some(n) if n.isNull => Left(s"MISSING_REQUIRED_FIELD: $field")
      case Some(n) if !n.isIntegralNumber => Left(s"TYPE_MISMATCH: $field must be integer")
      case Some(n) =>
        val v = n.asInt()
        if (v < min || v > max) Left(s"OUT_OF_BOUNDS: $field=$v outside [$min, $max]")
        else Right(v)
    }

  private def optionalInt(node: JsonNode, field: String, min: Int, max: Int): Either[String, Option[Int]] =
    Option(node.get(field)) match {
      case None | Some(null) => Right(None)
      case Some(n) if n.isNull => Right(None)
      case Some(n) if !n.isIntegralNumber => Left(s"TYPE_MISMATCH: $field must be integer or null")
      case Some(n) =>
        val v = n.asInt()
        if (v < min || v > max) Left(s"OUT_OF_BOUNDS: $field=$v outside [$min, $max]")
        else Right(Some(v))
    }

  private def validateEnvelope(node: JsonNode): Either[QuarantineFailure, Envelope] = {
    val bestId = extractBestEffortEventId(node)
    val res = for {
      eventId       <- requiredString(node, "event_id")
      eventTimeStr  <- requiredString(node, "event_time")
      eventTime     <- parseUtcTimestamp(eventTimeStr)
      sourceId      <- requiredString(node, "source_id")
      schemaVersion <- requiredString(node, "schema_version")
    } yield Envelope(eventId, eventTime, sourceId, schemaVersion)

    res.left.map(err => QuarantineFailure(bestId, err))
  }

  private def toFailure(eventId: Option[String], err: String): QuarantineFailure =
    QuarantineFailure(eventId, err)

  private def completeness(fields: Seq[Option[_]]): (Int, Int, Double) = {
    val total = fields.size
    val present = fields.count(_.isDefined)
    val missing = total - present
    val ratio = if (total == 0) 1.0 else present.toDouble / total.toDouble
    (missing, present, ratio)
  }

  // ---------------------------------------------------------------------------
  // Stream-Specific Validators
  // ---------------------------------------------------------------------------

  def validateRadar(
    raw: BronzeRawRecord,
    processedTime: Timestamp
  ): Either[QuarantineFailure, SilverSensorObservationRow] =
    for {
      node <- parseJsonObject(raw.rawPayload)
      env  <- validateEnvelope(node)
      row <- (for {
        trackId            <- requiredString(node, "track_id")
        parentTrackId      <- optionalString(node, "parent_track_id")
        detectionAvailable <- requiredBoolean(node, "detection_available")
        rangeMeters        <- optionalDouble(node, "range_meters", 0.0, 200000.0)
        azimuthRaw         <- optionalDouble(node, "azimuth_deg", -360.0, 720.0)
        elevationDeg       <- optionalDouble(node, "elevation_deg", -90.0, 90.0)
        altitudeMeters     <- optionalDouble(node, "altitude_meters", -500.0, 50000.0)
        speedMps           <- optionalDouble(node, "speed_mps", 0.0, 2000.0)
        radialVelMps       <- optionalDouble(node, "radial_velocity_mps", -2000.0, 2000.0)
        headingRaw         <- optionalDouble(node, "heading_deg", -360.0, 720.0)
        angularRate        <- optionalDouble(node, "angular_rate_deg_per_sec", -360.0, 360.0)
        rcsSqm             <- optionalDouble(node, "rcs_sqm", 0.0, 10000.0, strictMin = true)
        speedStd           <- optionalDouble(node, "speed_std_dev_mps", 0.0, 500.0)
        altStd             <- optionalDouble(node, "altitude_std_dev_meters", 0.0, 5000.0)
        snrDb              <- optionalDouble(node, "signal_to_noise_db", -60.0, 120.0)
      } yield {
        val azimuthNorm = azimuthRaw.map(normalizeAngleDeg)
        val headingNorm = headingRaw.map(normalizeAngleDeg)
        val expectedFields = Seq(
          rangeMeters, azimuthNorm, elevationDeg, altitudeMeters, speedMps,
          radialVelMps, headingNorm, angularRate, rcsSqm, speedStd, altStd, snrDb
        )
        val (missingCount, presentCount, compRatio) = completeness(expectedFields)
        val isMissingObs = !detectionAvailable || presentCount == 0

        SilverSensorObservationRow(
          event_id = env.eventId,
          event_time = env.eventTime,
          source_id = env.sourceId,
          schema_version = env.schemaVersion,
          sensor_type = SensorType.Radar.code,
          track_id = trackId,
          parent_track_id = parentTrackId,
          detection_available = detectionAvailable,
          is_missing_observation = isMissingObs,
          missing_field_count = missingCount,
          observation_completeness = compRatio,
          range_meters = rangeMeters,
          range_std_dev_meters = None,
          azimuth_deg = azimuthNorm,
          bearing_deg = azimuthNorm,
          bearing_std_dev_deg = None,
          elevation_deg = elevationDeg,
          altitude_meters = altitudeMeters,
          altitude_std_dev_meters = altStd,
          speed_mps = speedMps,
          speed_std_dev_mps = speedStd,
          radial_velocity_mps = radialVelMps,
          heading_deg = headingNorm,
          angular_rate_deg_per_sec = angularRate,
          rcs_sqm = rcsSqm,
          signal_to_noise_db = snrDb,
          rf_active = None,
          center_frequency_mhz = None,
          bandwidth_mhz = None,
          received_power_dbm = None,
          gnss_reliance_score = None,
          link_protocol_confidence = None,
          is_encrypted_link = None,
          elint_emitter_detected = None,
          sound_pressure_level_db = None,
          fundamental_freq_hz = None,
          harmonic_index = None,
          ambient_noise_db = None,
          line_of_sight_clear = None,
          thermal_signature_kelvin = None,
          optical_confidence = None,
          apparent_angular_size_mrad = None,
          estimated_group_count = None,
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
          weather_cloud_cover_pct = None,
          kafka_topic = raw.kafkaTopic,
          kafka_partition = raw.kafkaPartition,
          kafka_offset = raw.kafkaOffset,
          ingestion_time = raw.ingestionTime,
          processed_time = processedTime
        )
      }).left.map(toFailure(Some(env.eventId), _))
    } yield row

  def validateRf(
    raw: BronzeRawRecord,
    processedTime: Timestamp
  ): Either[QuarantineFailure, SilverSensorObservationRow] =
    for {
      node <- parseJsonObject(raw.rawPayload)
      env  <- validateEnvelope(node)
      row <- (for {
        trackId          <- requiredString(node, "track_id")
        rfActive         <- requiredBoolean(node, "rf_active")
        centerFreqMhz    <- optionalDouble(node, "center_frequency_mhz", 0.0, 100000.0, strictMin = true)
        bandwidthMhz     <- optionalDouble(node, "bandwidth_mhz", 0.0, 10000.0, strictMin = true)
        receivedPowerDbm <- optionalDouble(node, "received_power_dbm", -200.0, 50.0)
        gnssScore        <- optionalDouble(node, "gnss_reliance_score", 0.0, 1.0)
        linkConf         <- optionalDouble(node, "link_protocol_confidence", 0.0, 1.0)
        isEncrypted      <- optionalBoolean(node, "is_encrypted_link")
        elintDetected    <- optionalBoolean(node, "elint_emitter_detected")
        bearingRaw       <- optionalDouble(node, "bearing_deg", -360.0, 720.0)
        bearingStd       <- optionalDouble(node, "bearing_std_dev_deg", 0.0, 180.0)
      } yield {
        val bearingNorm = bearingRaw.map(normalizeAngleDeg)
        val expectedFields = Seq(
          centerFreqMhz, bandwidthMhz, receivedPowerDbm, gnssScore,
          linkConf, isEncrypted, elintDetected, bearingNorm, bearingStd
        )
        val (missingCount, presentCount, compRatio) = completeness(expectedFields)
        val isMissingObs = !rfActive || presentCount == 0

        SilverSensorObservationRow(
          event_id = env.eventId,
          event_time = env.eventTime,
          source_id = env.sourceId,
          schema_version = env.schemaVersion,
          sensor_type = SensorType.RfElint.code,
          track_id = trackId,
          parent_track_id = None,
          detection_available = rfActive,
          is_missing_observation = isMissingObs,
          missing_field_count = missingCount,
          observation_completeness = compRatio,
          range_meters = None,
          range_std_dev_meters = None,
          azimuth_deg = None,
          bearing_deg = bearingNorm,
          bearing_std_dev_deg = bearingStd,
          elevation_deg = None,
          altitude_meters = None,
          altitude_std_dev_meters = None,
          speed_mps = None,
          speed_std_dev_mps = None,
          radial_velocity_mps = None,
          heading_deg = None,
          angular_rate_deg_per_sec = None,
          rcs_sqm = None,
          signal_to_noise_db = None,
          rf_active = Some(rfActive),
          center_frequency_mhz = centerFreqMhz,
          bandwidth_mhz = bandwidthMhz,
          received_power_dbm = receivedPowerDbm,
          gnss_reliance_score = gnssScore,
          link_protocol_confidence = linkConf,
          is_encrypted_link = isEncrypted,
          elint_emitter_detected = elintDetected,
          sound_pressure_level_db = None,
          fundamental_freq_hz = None,
          harmonic_index = None,
          ambient_noise_db = None,
          line_of_sight_clear = None,
          thermal_signature_kelvin = None,
          optical_confidence = None,
          apparent_angular_size_mrad = None,
          estimated_group_count = None,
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
          weather_cloud_cover_pct = None,
          kafka_topic = raw.kafkaTopic,
          kafka_partition = raw.kafkaPartition,
          kafka_offset = raw.kafkaOffset,
          ingestion_time = raw.ingestionTime,
          processed_time = processedTime
        )
      }).left.map(toFailure(Some(env.eventId), _))
    } yield row

  def validateAcoustic(
    raw: BronzeRawRecord,
    processedTime: Timestamp
  ): Either[QuarantineFailure, SilverSensorObservationRow] =
    for {
      node <- parseJsonObject(raw.rawPayload)
      env  <- validateEnvelope(node)
      row <- (for {
        trackId            <- requiredString(node, "track_id")
        detectionAvailable <- requiredBoolean(node, "detection_available")
        splDb              <- optionalDouble(node, "sound_pressure_level_db", 0.0, 200.0)
        freqHz             <- optionalDouble(node, "fundamental_freq_hz", 0.0, 20000.0, strictMin = true)
        harmonicIdx        <- optionalDouble(node, "harmonic_index", 0.0, 1.0)
        estRange           <- optionalDouble(node, "estimated_range_meters", 0.0, 50000.0)
        rangeStd           <- optionalDouble(node, "range_std_dev_meters", 0.0, 25000.0)
        bearingRaw         <- optionalDouble(node, "bearing_deg", -360.0, 720.0)
        bearingStd         <- optionalDouble(node, "bearing_std_dev_deg", 0.0, 180.0)
        ambientNoiseDb     <- optionalDouble(node, "ambient_noise_db", 0.0, 180.0)
      } yield {
        val bearingNorm = bearingRaw.map(normalizeAngleDeg)
        val expectedFields = Seq(
          splDb, freqHz, harmonicIdx, estRange, rangeStd, bearingNorm, bearingStd, ambientNoiseDb
        )
        val (missingCount, presentCount, compRatio) = completeness(expectedFields)
        val isMissingObs = !detectionAvailable || presentCount == 0

        SilverSensorObservationRow(
          event_id = env.eventId,
          event_time = env.eventTime,
          source_id = env.sourceId,
          schema_version = env.schemaVersion,
          sensor_type = SensorType.Acoustic.code,
          track_id = trackId,
          parent_track_id = None,
          detection_available = detectionAvailable,
          is_missing_observation = isMissingObs,
          missing_field_count = missingCount,
          observation_completeness = compRatio,
          range_meters = estRange,
          range_std_dev_meters = rangeStd,
          azimuth_deg = None,
          bearing_deg = bearingNorm,
          bearing_std_dev_deg = bearingStd,
          elevation_deg = None,
          altitude_meters = None,
          altitude_std_dev_meters = None,
          speed_mps = None,
          speed_std_dev_mps = None,
          radial_velocity_mps = None,
          heading_deg = None,
          angular_rate_deg_per_sec = None,
          rcs_sqm = None,
          signal_to_noise_db = None,
          rf_active = None,
          center_frequency_mhz = None,
          bandwidth_mhz = None,
          received_power_dbm = None,
          gnss_reliance_score = None,
          link_protocol_confidence = None,
          is_encrypted_link = None,
          elint_emitter_detected = None,
          sound_pressure_level_db = splDb,
          fundamental_freq_hz = freqHz,
          harmonic_index = harmonicIdx,
          ambient_noise_db = ambientNoiseDb,
          line_of_sight_clear = None,
          thermal_signature_kelvin = None,
          optical_confidence = None,
          apparent_angular_size_mrad = None,
          estimated_group_count = None,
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
          weather_cloud_cover_pct = None,
          kafka_topic = raw.kafkaTopic,
          kafka_partition = raw.kafkaPartition,
          kafka_offset = raw.kafkaOffset,
          ingestion_time = raw.ingestionTime,
          processed_time = processedTime
        )
      }).left.map(toFailure(Some(env.eventId), _))
    } yield row

  def validateEoIr(
    raw: BronzeRawRecord,
    processedTime: Timestamp
  ): Either[QuarantineFailure, SilverSensorObservationRow] =
    for {
      node <- parseJsonObject(raw.rawPayload)
      env  <- validateEnvelope(node)
      row <- (for {
        trackId         <- requiredString(node, "track_id")
        losClear        <- requiredBoolean(node, "line_of_sight_clear")
        thermalK        <- optionalDouble(node, "thermal_signature_kelvin", 150.0, 4000.0)
        opticalConf     <- optionalDouble(node, "optical_confidence", 0.0, 1.0)
        estSpeedMps     <- optionalDouble(node, "estimated_speed_mps", 0.0, 2000.0)
        speedStdMps     <- optionalDouble(node, "speed_std_dev_mps", 0.0, 500.0)
        estAltMeters    <- optionalDouble(node, "estimated_altitude_meters", -500.0, 50000.0)
        altStdMeters    <- optionalDouble(node, "altitude_std_dev_meters", 0.0, 5000.0)
        angularSizeMrad <- optionalDouble(node, "apparent_angular_size_mrad", 0.0, 1000.0, strictMin = true)
        estGroupCount   <- optionalInt(node, "estimated_group_count", 1, 1000)
      } yield {
        val coreFields = Seq(
          thermalK, opticalConf, estSpeedMps, speedStdMps, estAltMeters, altStdMeters, angularSizeMrad
        )
        val (missingCount, presentCount, compRatio) = completeness(coreFields)
        val isMissingObs = !losClear || presentCount == 0

        SilverSensorObservationRow(
          event_id = env.eventId,
          event_time = env.eventTime,
          source_id = env.sourceId,
          schema_version = env.schemaVersion,
          sensor_type = SensorType.EoIr.code,
          track_id = trackId,
          parent_track_id = None,
          detection_available = losClear,
          is_missing_observation = isMissingObs,
          missing_field_count = missingCount,
          observation_completeness = compRatio,
          range_meters = None,
          range_std_dev_meters = None,
          azimuth_deg = None,
          bearing_deg = None,
          bearing_std_dev_deg = None,
          elevation_deg = None,
          altitude_meters = estAltMeters,
          altitude_std_dev_meters = altStdMeters,
          speed_mps = estSpeedMps,
          speed_std_dev_mps = speedStdMps,
          radial_velocity_mps = None,
          heading_deg = None,
          angular_rate_deg_per_sec = None,
          rcs_sqm = None,
          signal_to_noise_db = None,
          rf_active = None,
          center_frequency_mhz = None,
          bandwidth_mhz = None,
          received_power_dbm = None,
          gnss_reliance_score = None,
          link_protocol_confidence = None,
          is_encrypted_link = None,
          elint_emitter_detected = None,
          sound_pressure_level_db = None,
          fundamental_freq_hz = None,
          harmonic_index = None,
          ambient_noise_db = None,
          line_of_sight_clear = Some(losClear),
          thermal_signature_kelvin = thermalK,
          optical_confidence = opticalConf,
          apparent_angular_size_mrad = angularSizeMrad,
          estimated_group_count = estGroupCount,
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
          weather_cloud_cover_pct = None,
          kafka_topic = raw.kafkaTopic,
          kafka_partition = raw.kafkaPartition,
          kafka_offset = raw.kafkaOffset,
          ingestion_time = raw.ingestionTime,
          processed_time = processedTime
        )
      }).left.map(toFailure(Some(env.eventId), _))
    } yield row

  def validateResource(
    raw: BronzeRawRecord,
    processedTime: Timestamp
  ): Either[QuarantineFailure, SilverResourceRow] =
    for {
      node <- parseJsonObject(raw.rawPayload)
      env  <- validateEnvelope(node)
      row <- (for {
        resourceId         <- requiredString(node, "resource_id")
        countermeasureRaw  <- requiredString(node, "countermeasure")
        countermeasure     <- Countermeasure.fromCode(countermeasureRaw).left.map(m => s"INVALID_ENUM: $m")
        costPerShotUsd     <- requiredDouble(node, "cost_per_shot_usd", 0.0, 1e9)
        maxInventory       <- requiredInt(node, "max_inventory", 1, 1000000)
        remainingInventory <- requiredInt(node, "remaining_inventory", 0, maxInventory)
        cooldownSec        <- requiredDouble(node, "cooldown_remaining_sec", 0.0, 86400.0)
        minRange           <- requiredDouble(node, "min_range_meters", 0.0, 200000.0)
        maxRange           <- requiredDouble(node, "max_range_meters", 0.0, 200000.0, strictMin = true)
        _ <- if (maxRange > minRange) Right(())
             else Left(s"OUT_OF_BOUNDS: max_range_meters=$maxRange must be > min_range_meters=$minRange")
        minAlt <- requiredDouble(node, "min_altitude_meters", 0.0, 50000.0)
        maxAlt <- requiredDouble(node, "max_altitude_meters", 0.0, 50000.0, strictMin = true)
        _ <- if (maxAlt > minAlt) Right(())
             else Left(s"OUT_OF_BOUNDS: max_altitude_meters=$maxAlt must be > min_altitude_meters=$minAlt")
        operational <- requiredBoolean(node, "operational")
        chargePct   <- optionalDouble(node, "charge_level_pct", 0.0, 100.0)
      } yield {
        val ratio = remainingInventory.toDouble / maxInventory.toDouble
        val available = operational && remainingInventory > 0 && cooldownSec == 0.0
        SilverResourceRow(
          event_id = env.eventId,
          event_time = env.eventTime,
          source_id = env.sourceId,
          schema_version = env.schemaVersion,
          resource_id = resourceId,
          countermeasure = countermeasure.code,
          cost_per_shot_usd = costPerShotUsd,
          remaining_inventory = remainingInventory,
          max_inventory = maxInventory,
          inventory_ratio = ratio,
          cooldown_remaining_sec = cooldownSec,
          min_range_meters = minRange,
          max_range_meters = maxRange,
          min_altitude_meters = minAlt,
          max_altitude_meters = maxAlt,
          operational = operational,
          charge_level_pct = chargePct,
          is_available_to_engage = available,
          kafka_offset = raw.kafkaOffset,
          ingestion_time = raw.ingestionTime,
          processed_time = processedTime
        )
      }).left.map(toFailure(Some(env.eventId), _))
    } yield row

  def validateWeather(
    raw: BronzeRawRecord,
    processedTime: Timestamp
  ): Either[QuarantineFailure, SilverWeatherRow] =
    for {
      node <- parseJsonObject(raw.rawPayload)
      env  <- validateEnvelope(node)
      row <- (for {
        regionRaw    <- requiredString(node, "region_id")
        regimeRaw    <- requiredString(node, "weather_regime")
        regime       <- WeatherRegime.fromCode(regimeRaw).left.map(m => s"INVALID_ENUM: $m")
        provider     <- requiredString(node, "provider")
        tempC        <- optionalDouble(node, "temperature_c", -90.0, 70.0)
        humidityPct  <- optionalDouble(node, "relative_humidity_pct", 0.0, 100.0)
        windSpeedMps <- optionalDouble(node, "wind_speed_mps", 0.0, 150.0)
        windDirRaw   <- optionalDouble(node, "wind_direction_deg", -360.0, 720.0)
        precipMmHr   <- optionalDouble(node, "precipitation_mm_per_hr", 0.0, 500.0)
        visMeters    <- optionalDouble(node, "visibility_meters", 0.0, 200000.0)
        cloudPct     <- optionalDouble(node, "cloud_cover_pct", 0.0, 100.0)
      } yield {
        val windDirNorm = windDirRaw.map(normalizeAngleDeg)
        val tempK = tempC.map(_ + 273.15)
        val coreFields = Seq(tempC, humidityPct, windSpeedMps, windDirNorm, precipMmHr, visMeters, cloudPct)
        val (missingCount, presentCount, _) = completeness(coreFields)
        SilverWeatherRow(
          event_id = env.eventId,
          event_time = env.eventTime,
          source_id = env.sourceId,
          schema_version = env.schemaVersion,
          region_id = regionRaw.toLowerCase,
          weather_regime = regime.code,
          provider = provider,
          temperature_c = tempC,
          temperature_kelvin = tempK,
          relative_humidity_pct = humidityPct,
          wind_speed_mps = windSpeedMps,
          wind_direction_deg = windDirNorm,
          precipitation_mm_per_hr = precipMmHr,
          visibility_meters = visMeters,
          cloud_cover_pct = cloudPct,
          is_missing_observation = presentCount == 0,
          missing_field_count = missingCount,
          kafka_offset = raw.kafkaOffset,
          ingestion_time = raw.ingestionTime,
          processed_time = processedTime
        )
      }).left.map(toFailure(Some(env.eventId), _))
    } yield row

  /** Dispatch validation for any of the 6 streams into a `SilverQuarantineRow` if invalid, or `None` if valid. */
  def validateToQuarantine(
    raw: BronzeRawRecord,
    processedTime: Timestamp
  ): Option[SilverQuarantineRow] = {
    val result: Either[QuarantineFailure, _] = raw.streamName match {
      case "radar"     => validateRadar(raw, processedTime)
      case "rf"        => validateRf(raw, processedTime)
      case "acoustic"  => validateAcoustic(raw, processedTime)
      case "eoir"      => validateEoIr(raw, processedTime)
      case "resources" => validateResource(raw, processedTime)
      case "weather"   => validateWeather(raw, processedTime)
      case other       => Left(QuarantineFailure(None, s"UNKNOWN_STREAM: $other"))
    }
    result.left.toOption.map { failure =>
      SilverQuarantineRow(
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
    }
  }

  /** Dispatch validation for any of the 6 streams into a lightweight `ValidationQualitySample`. */
  def validateToQualitySample(
    raw: BronzeRawRecord,
    processedTime: Timestamp
  ): ValidationQualitySample = {
    val ingMs = raw.ingestionTime.getTime
    raw.streamName match {
      case "radar" =>
        sensorQualitySample(raw.streamName, ingMs, validateRadar(raw, processedTime))
      case "rf" =>
        sensorQualitySample(raw.streamName, ingMs, validateRf(raw, processedTime))
      case "acoustic" =>
        sensorQualitySample(raw.streamName, ingMs, validateAcoustic(raw, processedTime))
      case "eoir" =>
        sensorQualitySample(raw.streamName, ingMs, validateEoIr(raw, processedTime))
      case "resources" =>
        validateResource(raw, processedTime) match {
          case Right(r) =>
            ValidationQualitySample(
              streamName = raw.streamName,
              isValid = true,
              eventId = Some(r.event_id),
              eventTimeEpochMs = Some(r.event_time.getTime),
              ingestionTimeEpochMs = ingMs,
              isMissingObservation = false,
              hasPartialMissingFields = false
            )
          case Left(f) =>
            invalidQualitySample(raw.streamName, ingMs, f.eventId)
        }
      case "weather" =>
        validateWeather(raw, processedTime) match {
          case Right(w) =>
            ValidationQualitySample(
              streamName = raw.streamName,
              isValid = true,
              eventId = Some(w.event_id),
              eventTimeEpochMs = Some(w.event_time.getTime),
              ingestionTimeEpochMs = ingMs,
              isMissingObservation = w.is_missing_observation,
              hasPartialMissingFields = !w.is_missing_observation && w.missing_field_count > 0
            )
          case Left(f) =>
            invalidQualitySample(raw.streamName, ingMs, f.eventId)
        }
      case _ =>
        invalidQualitySample(raw.streamName, ingMs, None)
    }
  }

  private def sensorQualitySample(
    streamName: String,
    ingestionMs: Long,
    validated: Either[QuarantineFailure, SilverSensorObservationRow]
  ): ValidationQualitySample =
    validated match {
      case Right(s) =>
        ValidationQualitySample(
          streamName = streamName,
          isValid = true,
          eventId = Some(s.event_id),
          eventTimeEpochMs = Some(s.event_time.getTime),
          ingestionTimeEpochMs = ingestionMs,
          isMissingObservation = s.is_missing_observation,
          hasPartialMissingFields = s.detection_available && s.missing_field_count > 0
        )
      case Left(f) =>
        invalidQualitySample(streamName, ingestionMs, f.eventId)
    }

  private def invalidQualitySample(
    streamName: String,
    ingestionMs: Long,
    eventId: Option[String]
  ): ValidationQualitySample =
    ValidationQualitySample(
      streamName = streamName,
      isValid = false,
      eventId = eventId,
      eventTimeEpochMs = None,
      ingestionTimeEpochMs = ingestionMs,
      isMissingObservation = false,
      hasPartialMissingFields = false
    )
}
