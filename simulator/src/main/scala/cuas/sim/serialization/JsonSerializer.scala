package cuas.sim.serialization

import cuas.common.models._

import java.io.BufferedWriter
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, StandardOpenOption}
import scala.util.Try

/** Pure, deterministic JSON serializer for `CuasEvent` streams and isolated `GroundTruthRecord`s. */
object JsonSerializer {

  private def escapeJson(s: String): String = {
    val sb = new StringBuilder(s.length + 4)
    sb.append('"')
    var i = 0
    while (i < s.length) {
      s.charAt(i) match {
        case '"'  => sb.append("\\\"")
        case '\\' => sb.append("\\\\")
        case '\b' => sb.append("\\b")
        case '\f' => sb.append("\\f")
        case '\n' => sb.append("\\n")
        case '\r' => sb.append("\\r")
        case '\t' => sb.append("\\t")
        case c if c < 0x20 =>
          sb.append(f"\\u${c.toInt}%04x")
        case c =>
          sb.append(c)
      }
      i += 1
    }
    sb.append('"')
    sb.toString()
  }

  private def jsonStr(s: String): String = escapeJson(s)

  private def jsonOptStr(opt: Option[String]): String =
    opt.fold("null")(jsonStr)

  private def jsonDouble(d: Double): String =
    if (d.isNaN || d.isInfinite) "null"
    else {
      val rounded = math.rint(d * 1e6) / 1e6
      if (rounded == 0.0) "0.0" else rounded.toString
    }

  private def jsonOptDouble(opt: Option[Double]): String =
    opt.fold("null")(jsonDouble)

  private def jsonOptInt(opt: Option[Int]): String =
    opt.fold("null")(_.toString)

  private def jsonOptBool(opt: Option[Boolean]): String =
    opt.fold("null")(_.toString)

  private def jsonObj(fields: (String, String)*): String = {
    val sb = new StringBuilder(256)
    sb.append('{')
    var first = true
    fields.foreach { case (k, v) =>
      if (!first) sb.append(',')
      first = false
      sb.append('"').append(k).append("\":").append(v)
    }
    sb.append('}')
    sb.toString()
  }

  def toJson(event: CuasEvent): String = event match {
    case e: RadarEvent =>
      jsonObj(
        "event_id"                 -> jsonStr(e.eventId),
        "event_time"               -> jsonStr(e.eventTime.toString),
        "source_id"                -> jsonStr(e.sourceId),
        "schema_version"           -> jsonStr(e.schemaVersion),
        "track_id"                 -> jsonStr(e.trackId),
        "parent_track_id"          -> jsonOptStr(e.parentTrackId),
        "detection_available"      -> e.detectionAvailable.toString,
        "range_meters"             -> jsonOptDouble(e.rangeMeters),
        "azimuth_deg"              -> jsonOptDouble(e.azimuthDeg),
        "elevation_deg"            -> jsonOptDouble(e.elevationDeg),
        "altitude_meters"          -> jsonOptDouble(e.altitudeMeters),
        "speed_mps"                -> jsonOptDouble(e.speedMps),
        "radial_velocity_mps"      -> jsonOptDouble(e.radialVelocityMps),
        "heading_deg"              -> jsonOptDouble(e.headingDeg),
        "angular_rate_deg_per_sec" -> jsonOptDouble(e.angularRateDegPerSec),
        "rcs_sqm"                  -> jsonOptDouble(e.rcsSqm),
        "speed_std_dev_mps"        -> jsonOptDouble(e.speedStdDevMps),
        "altitude_std_dev_meters"  -> jsonOptDouble(e.altitudeStdDevMeters),
        "signal_to_noise_db"       -> jsonOptDouble(e.signalToNoiseDb)
      )

    case e: RfEvent =>
      jsonObj(
        "event_id"                 -> jsonStr(e.eventId),
        "event_time"               -> jsonStr(e.eventTime.toString),
        "source_id"                -> jsonStr(e.sourceId),
        "schema_version"           -> jsonStr(e.schemaVersion),
        "track_id"                 -> jsonStr(e.trackId),
        "rf_active"                -> e.rfActive.toString,
        "center_frequency_mhz"     -> jsonOptDouble(e.centerFrequencyMhz),
        "bandwidth_mhz"            -> jsonOptDouble(e.bandwidthMhz),
        "received_power_dbm"       -> jsonOptDouble(e.receivedPowerDbm),
        "gnss_reliance_score"      -> jsonOptDouble(e.gnssRelianceScore),
        "link_protocol_confidence" -> jsonOptDouble(e.linkProtocolConfidence),
        "is_encrypted_link"        -> jsonOptBool(e.isEncryptedLink),
        "elint_emitter_detected"   -> jsonOptBool(e.elintEmitterDetected),
        "bearing_deg"              -> jsonOptDouble(e.bearingDeg),
        "bearing_std_dev_deg"      -> jsonOptDouble(e.bearingStdDevDeg)
      )

    case e: AcousticEvent =>
      jsonObj(
        "event_id"                -> jsonStr(e.eventId),
        "event_time"              -> jsonStr(e.eventTime.toString),
        "source_id"               -> jsonStr(e.sourceId),
        "schema_version"          -> jsonStr(e.schemaVersion),
        "track_id"                -> jsonStr(e.trackId),
        "detection_available"     -> e.detectionAvailable.toString,
        "sound_pressure_level_db" -> jsonOptDouble(e.soundPressureLevelDb),
        "fundamental_freq_hz"     -> jsonOptDouble(e.fundamentalFreqHz),
        "harmonic_index"          -> jsonOptDouble(e.harmonicIndex),
        "estimated_range_meters"  -> jsonOptDouble(e.estimatedRangeMeters),
        "range_std_dev_meters"    -> jsonOptDouble(e.rangeStdDevMeters),
        "bearing_deg"             -> jsonOptDouble(e.bearingDeg),
        "bearing_std_dev_deg"     -> jsonOptDouble(e.bearingStdDevDeg),
        "ambient_noise_db"        -> jsonOptDouble(e.ambientNoiseDb)
      )

    case e: EoIrEvent =>
      jsonObj(
        "event_id"                   -> jsonStr(e.eventId),
        "event_time"                 -> jsonStr(e.eventTime.toString),
        "source_id"                  -> jsonStr(e.sourceId),
        "schema_version"             -> jsonStr(e.schemaVersion),
        "track_id"                   -> jsonStr(e.trackId),
        "line_of_sight_clear"        -> e.lineOfSightClear.toString,
        "thermal_signature_kelvin"   -> jsonOptDouble(e.thermalSignatureKelvin),
        "optical_confidence"         -> jsonOptDouble(e.opticalConfidence),
        "estimated_speed_mps"        -> jsonOptDouble(e.estimatedSpeedMps),
        "speed_std_dev_mps"          -> jsonOptDouble(e.speedStdDevMps),
        "estimated_altitude_meters"  -> jsonOptDouble(e.estimatedAltitudeMeters),
        "altitude_std_dev_meters"    -> jsonOptDouble(e.altitudeStdDevMeters),
        "apparent_angular_size_mrad" -> jsonOptDouble(e.apparentAngularSizeMrad),
        "estimated_group_count"      -> jsonOptInt(e.estimatedGroupCount)
      )

    case e: ResourceEvent =>
      jsonObj(
        "event_id"               -> jsonStr(e.eventId),
        "event_time"             -> jsonStr(e.eventTime.toString),
        "source_id"              -> jsonStr(e.sourceId),
        "schema_version"         -> jsonStr(e.schemaVersion),
        "resource_id"            -> jsonStr(e.resourceId),
        "countermeasure"         -> jsonStr(e.countermeasure.code),
        "cost_per_shot_usd"      -> jsonDouble(e.costPerShotUsd),
        "remaining_inventory"    -> e.remainingInventory.toString,
        "max_inventory"          -> e.maxInventory.toString,
        "cooldown_remaining_sec" -> jsonDouble(e.cooldownRemainingSec),
        "min_range_meters"       -> jsonDouble(e.minRangeMeters),
        "max_range_meters"       -> jsonDouble(e.maxRangeMeters),
        "min_altitude_meters"    -> jsonDouble(e.minAltitudeMeters),
        "max_altitude_meters"    -> jsonDouble(e.maxAltitudeMeters),
        "operational"            -> e.operational.toString,
        "charge_level_pct"       -> jsonOptDouble(e.chargeLevelPct)
      )

    case e: WeatherEvent =>
      jsonObj(
        "event_id"               -> jsonStr(e.eventId),
        "event_time"             -> jsonStr(e.eventTime.toString),
        "source_id"              -> jsonStr(e.sourceId),
        "schema_version"         -> jsonStr(e.schemaVersion),
        "region_id"              -> jsonStr(e.regionId),
        "weather_regime"         -> jsonStr(e.weatherRegime.code),
        "provider"               -> jsonStr(e.provider),
        "temperature_c"          -> jsonOptDouble(e.temperatureC),
        "relative_humidity_pct"  -> jsonOptDouble(e.relativeHumidityPct),
        "wind_speed_mps"         -> jsonOptDouble(e.windSpeedMps),
        "wind_direction_deg"     -> jsonOptDouble(e.windDirectionDeg),
        "precipitation_mm_per_hr" -> jsonOptDouble(e.precipitationMmPerHr),
        "visibility_meters"      -> jsonOptDouble(e.visibilityMeters),
        "cloud_cover_pct"        -> jsonOptDouble(e.cloudCoverPct)
      )
  }

  /** Serialize an isolated `GroundTruthRecord` exclusively for local JSONL offline evaluation logs. */
  def toGroundTruthJson(gt: GroundTruthRecord): String =
    jsonObj(
      "track_id"            -> jsonStr(gt.trackId),
      "parent_track_id"     -> jsonOptStr(gt.parentTrackId),
      "scenario_id"         -> jsonStr(gt.scenarioId),
      "true_drone_class"    -> jsonStr(gt.trueDroneClass.code),
      "true_cost_usd"       -> jsonDouble(gt.trueCostUsd),
      "true_asset_risk_usd" -> jsonDouble(gt.trueAssetRiskUsd),
      "initial_phase"       -> jsonStr(gt.initialPhase.code),
      "spawn_time"          -> jsonStr(gt.spawnTime.toString),
      "swarm_group_id"      -> jsonOptStr(gt.swarmGroupId),
      "seed"                -> gt.seed.toString
    )
}

/** Writes `GroundTruthRecord` JSONL strictly to local disk (never to Kafka). */
final class GroundTruthWriter private (writer: BufferedWriter, val outputPath: Path) extends AutoCloseable {
  def write(record: GroundTruthRecord): Unit = {
    writer.write(JsonSerializer.toGroundTruthJson(record))
    writer.newLine()
  }

  def flush(): Unit = writer.flush()

  override def close(): Unit = writer.close()
}

object GroundTruthWriter {
  def open(outputPath: Path): Either[String, GroundTruthWriter] =
    Try {
      Option(outputPath.getParent).foreach(parent => Files.createDirectories(parent))
      val bw = Files.newBufferedWriter(
        outputPath,
        StandardCharsets.UTF_8,
        StandardOpenOption.CREATE,
        StandardOpenOption.TRUNCATE_EXISTING,
        StandardOpenOption.WRITE
      )
      new GroundTruthWriter(bw, outputPath)
    }.toEither.left.map(err => s"Failed to open ground-truth file '$outputPath': ${err.getMessage}")
}
