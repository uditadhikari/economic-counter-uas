package cuas.common.models

import java.time.Instant

/** Canonical Kafka topic names for the six observed C-UAS ingestion streams. */
object KafkaTopics {
  val RadarEvents: String = "radar-events"
  val RfEvents: String = "rf-events"
  val AcousticEvents: String = "acoustic-events"
  val EoIrEvents: String = "eoir-events"
  val ResourceEvents: String = "resource-events"
  val WeatherEvents: String = "weather-events"

  val all: Vector[String] = Vector(
    RadarEvents,
    RfEvents,
    AcousticEvents,
    EoIrEvents,
    ResourceEvents,
    WeatherEvents
  )
}

/** Base ADT for all events ingested via Kafka.
  *
  * Ground-truth labels MUST NEVER appear in any `CuasEvent` subtype.
  */
sealed trait CuasEvent extends Product with Serializable {
  def eventId: String
  def eventTime: Instant
  def sourceId: String
  def schemaVersion: String
  def kafkaTopic: String
  def partitionKey: String
}

object CuasEvent {
  val CurrentSchemaVersion: String = "1.0"
}

/** Observed per-track sensor telemetry keyed by `trackId`. */
sealed trait SensorObservationEvent extends CuasEvent {
  def trackId: String
  def sensorType: SensorType
  override def partitionKey: String = trackId
}

/** Radar kinematics telemetry (`radar-events`).
  *
  * `parentTrackId` is populated when a standoff strike carrier spawns an inbound child missile track.
  */
final case class RadarEvent(
  eventId: String,
  eventTime: Instant,
  sourceId: String,
  schemaVersion: String = CuasEvent.CurrentSchemaVersion,
  trackId: String,
  parentTrackId: Option[String] = None,
  detectionAvailable: Boolean = true,
  rangeMeters: Option[Double] = None,
  azimuthDeg: Option[Double] = None,
  elevationDeg: Option[Double] = None,
  altitudeMeters: Option[Double] = None,
  speedMps: Option[Double] = None,
  radialVelocityMps: Option[Double] = None,
  headingDeg: Option[Double] = None,
  angularRateDegPerSec: Option[Double] = None,
  rcsSqm: Option[Double] = None,
  speedStdDevMps: Option[Double] = None,
  altitudeStdDevMeters: Option[Double] = None,
  signalToNoiseDb: Option[Double] = None
) extends SensorObservationEvent {
  override val sensorType: SensorType = SensorType.Radar
  override val kafkaTopic: String = KafkaTopics.RadarEvents
}

/** RF / ELINT emission observations (`rf-events`). */
final case class RfEvent(
  eventId: String,
  eventTime: Instant,
  sourceId: String,
  schemaVersion: String = CuasEvent.CurrentSchemaVersion,
  trackId: String,
  rfActive: Boolean,
  centerFrequencyMhz: Option[Double] = None,
  bandwidthMhz: Option[Double] = None,
  receivedPowerDbm: Option[Double] = None,
  gnssRelianceScore: Option[Double] = None,
  linkProtocolConfidence: Option[Double] = None,
  isEncryptedLink: Option[Boolean] = None,
  elintEmitterDetected: Option[Boolean] = None,
  bearingDeg: Option[Double] = None,
  bearingStdDevDeg: Option[Double] = None
) extends SensorObservationEvent {
  override val sensorType: SensorType = SensorType.RfElint
  override val kafkaTopic: String = KafkaTopics.RfEvents
}

/** Acoustic harmonic and rotor/motor cueing observations (`acoustic-events`). */
final case class AcousticEvent(
  eventId: String,
  eventTime: Instant,
  sourceId: String,
  schemaVersion: String = CuasEvent.CurrentSchemaVersion,
  trackId: String,
  detectionAvailable: Boolean = true,
  soundPressureLevelDb: Option[Double] = None,
  fundamentalFreqHz: Option[Double] = None,
  harmonicIndex: Option[Double] = None,
  estimatedRangeMeters: Option[Double] = None,
  rangeStdDevMeters: Option[Double] = None,
  bearingDeg: Option[Double] = None,
  bearingStdDevDeg: Option[Double] = None,
  ambientNoiseDb: Option[Double] = None
) extends SensorObservationEvent {
  override val sensorType: SensorType = SensorType.Acoustic
  override val kafkaTopic: String = KafkaTopics.AcousticEvents
}

/** Close-range electro-optical / infrared confirmation observations (`eoir-events`). */
final case class EoIrEvent(
  eventId: String,
  eventTime: Instant,
  sourceId: String,
  schemaVersion: String = CuasEvent.CurrentSchemaVersion,
  trackId: String,
  lineOfSightClear: Boolean,
  thermalSignatureKelvin: Option[Double] = None,
  opticalConfidence: Option[Double] = None,
  estimatedSpeedMps: Option[Double] = None,
  speedStdDevMps: Option[Double] = None,
  estimatedAltitudeMeters: Option[Double] = None,
  altitudeStdDevMeters: Option[Double] = None,
  apparentAngularSizeMrad: Option[Double] = None,
  estimatedGroupCount: Option[Int] = None
) extends SensorObservationEvent {
  override val sensorType: SensorType = SensorType.EoIr
  override val kafkaTopic: String = KafkaTopics.EoIrEvents
}

/** Simulated defense effector inventory, cost, envelope, and cooldown state (`resource-events`). */
final case class ResourceEvent(
  eventId: String,
  eventTime: Instant,
  sourceId: String,
  schemaVersion: String = CuasEvent.CurrentSchemaVersion,
  resourceId: String,
  countermeasure: Countermeasure,
  costPerShotUsd: Double,
  remainingInventory: Int,
  maxInventory: Int,
  cooldownRemainingSec: Double,
  minRangeMeters: Double,
  maxRangeMeters: Double,
  minAltitudeMeters: Double,
  maxAltitudeMeters: Double,
  operational: Boolean = true,
  chargeLevelPct: Option[Double] = None
) extends CuasEvent {
  override val kafkaTopic: String = KafkaTopics.ResourceEvents
  override def partitionKey: String = resourceId
}

/** External meteorological observations polled from NWS / Open-Meteo (`weather-events`). */
final case class WeatherEvent(
  eventId: String,
  eventTime: Instant,
  sourceId: String,
  schemaVersion: String = CuasEvent.CurrentSchemaVersion,
  regionId: String,
  weatherRegime: WeatherRegime,
  provider: String,
  temperatureC: Option[Double] = None,
  relativeHumidityPct: Option[Double] = None,
  windSpeedMps: Option[Double] = None,
  windDirectionDeg: Option[Double] = None,
  precipitationMmPerHr: Option[Double] = None,
  visibilityMeters: Option[Double] = None,
  cloudCoverPct: Option[Double] = None
) extends CuasEvent {
  override val kafkaTopic: String = KafkaTopics.WeatherEvents
  override def partitionKey: String = regionId
}
