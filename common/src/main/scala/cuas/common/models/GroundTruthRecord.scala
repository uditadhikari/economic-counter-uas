package cuas.common.models

import java.time.Instant

/** Offline ground-truth evaluation record written strictly outside Kafka and streaming features.
  *
  * Intentionally does NOT extend `CuasEvent` so the type system prevents accidental publication
  * to observed telemetry topics.
  */
final case class GroundTruthRecord(
  trackId: String,
  parentTrackId: Option[String] = None,
  scenarioId: String,
  trueDroneClass: ThreatArchetype,
  trueCostUsd: Double,
  trueAssetRiskUsd: Double,
  initialPhase: FlightPhase,
  spawnTime: Instant,
  swarmGroupId: Option[String] = None,
  seed: Long
)
