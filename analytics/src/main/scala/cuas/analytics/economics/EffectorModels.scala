package cuas.analytics.economics

import cuas.analytics.statistical.ThreatInferenceResult
import cuas.common.models.{Countermeasure, FlightPhase, ThreatArchetype, WeatherRegime}

/** Engagement policy ADT evaluated side-by-side by the economic comparison engine. */
sealed trait EngagementPolicy extends Product with Serializable {
  def code: String
  def displayName: String
}

object EngagementPolicy {
  case object CostAware extends EngagementPolicy {
    val code: String = "cost_aware"
    val displayName: String = "Cost-Aware ExpectedLoss Optimizer"
  }

  case object AlwaysHighestPKill extends EngagementPolicy {
    val code: String = "always_highest_pkill"
    val displayName: String = "Naive Conservative (Always Highest P_kill)"
  }

  case object FixedPriority extends EngagementPolicy {
    val code: String = "fixed_priority"
    val displayName: String = "Naive Fixed-Priority Escalation"
  }

  val all: Vector[EngagementPolicy] = Vector(CostAware, AlwaysHighestPKill, FixedPriority)

  def fromCode(raw: String): Either[String, EngagementPolicy] =
    Option(raw).map(_.trim.toLowerCase) match {
      case Some("cost_aware")           => Right(CostAware)
      case Some("always_highest_pkill") => Right(AlwaysHighestPKill)
      case Some("fixed_priority")       => Right(FixedPriority)
      case _                            => Left(s"Unknown engagement policy: '$raw'")
    }
}

/** Immutable state of a single simulated defense effector tracked inside Gold per policy. */
final case class EffectorState(
  resourceId: String,
  countermeasure: Countermeasure,
  costPerShotUsd: Double,
  remainingInventory: Int,
  maxInventory: Int,
  cooldownDurationSec: Double,
  cooldownAvailableAtEpochMs: Long = 0L,
  minRangeMeters: Double,
  maxRangeMeters: Double,
  minAltitudeMeters: Double,
  maxAltitudeMeters: Double,
  operational: Boolean = true,
  chargeLevelPct: Option[Double] = None
) {
  def isDepleted: Boolean = remainingInventory <= 0

  def isOnCooldown(nowEpochMs: Long): Boolean = nowEpochMs < cooldownAvailableAtEpochMs

  def isWithinEnvelope(rangeMeters: Double, altitudeMeters: Double): Boolean =
    rangeMeters >= minRangeMeters && rangeMeters <= maxRangeMeters &&
      altitudeMeters >= minAltitudeMeters && altitudeMeters <= maxAltitudeMeters

  /** Pure transition returning updated effector state after firing one engagement shot. */
  def consumeShot(nowEpochMs: Long): EffectorState = {
    val nextInv = math.max(0, remainingInventory - 1)
    val nextAvail = nowEpochMs + (cooldownDurationSec * 1000.0).toLong
    val nextCharge = chargeLevelPct.map(c => math.max(0.0, c - 0.5))
    copy(
      remainingInventory = nextInv,
      cooldownAvailableAtEpochMs = nextAvail,
      chargeLevelPct = nextCharge
    )
  }
}

/** Default Section 6 defense effector catalog from `docs/statistical_assumptions.md`. */
object DefaultEffectorCatalog {
  val defaultEffectors: Vector[EffectorState] = Vector(
    EffectorState(
      resourceId = "rf-jammer-01",
      countermeasure = Countermeasure.SignalJamming,
      costPerShotUsd = 12.0,
      remainingInventory = 500,
      maxInventory = 500,
      cooldownDurationSec = 1.5,
      minRangeMeters = 50.0,
      maxRangeMeters = 4000.0,
      minAltitudeMeters = 5.0,
      maxAltitudeMeters = 1500.0,
      operational = true,
      chargeLevelPct = Some(100.0)
    ),
    EffectorState(
      resourceId = "gps-jammer-01",
      countermeasure = Countermeasure.GpsJamming,
      costPerShotUsd = 15.0,
      remainingInventory = 500,
      maxInventory = 500,
      cooldownDurationSec = 1.5,
      minRangeMeters = 100.0,
      maxRangeMeters = 6000.0,
      minAltitudeMeters = 10.0,
      maxAltitudeMeters = 3000.0,
      operational = true,
      chargeLevelPct = Some(100.0)
    ),
    EffectorState(
      resourceId = "hel-laser-01",
      countermeasure = Countermeasure.LaserGuns,
      costPerShotUsd = 30.0,
      remainingInventory = 120,
      maxInventory = 120,
      cooldownDurationSec = 3.0,
      minRangeMeters = 100.0,
      maxRangeMeters = 3000.0,
      minAltitudeMeters = 10.0,
      maxAltitudeMeters = 1500.0,
      operational = true,
      chargeLevelPct = Some(98.0)
    ),
    EffectorState(
      resourceId = "hpm-microwave-01",
      countermeasure = Countermeasure.MicrowaveAttack,
      costPerShotUsd = 120.0,
      remainingInventory = 80,
      maxInventory = 80,
      cooldownDurationSec = 4.0,
      minRangeMeters = 50.0,
      maxRangeMeters = 1800.0,
      minAltitudeMeters = 5.0,
      maxAltitudeMeters = 600.0,
      operational = true,
      chargeLevelPct = Some(95.0)
    ),
    EffectorState(
      resourceId = "airburst-gun-01",
      countermeasure = Countermeasure.BurstShell,
      costPerShotUsd = 1800.0,
      remainingInventory = 240,
      maxInventory = 240,
      cooldownDurationSec = 2.0,
      minRangeMeters = 150.0,
      maxRangeMeters = 3500.0,
      minAltitudeMeters = 5.0,
      maxAltitudeMeters = 1800.0,
      operational = true,
      chargeLevelPct = None
    ),
    EffectorState(
      resourceId = "sam-battery-01",
      countermeasure = Countermeasure.Missiles,
      costPerShotUsd = 250000.0,
      remainingInventory = 16,
      maxInventory = 16,
      cooldownDurationSec = 8.0,
      minRangeMeters = 1000.0,
      maxRangeMeters = 20000.0,
      minAltitudeMeters = 50.0,
      maxAltitudeMeters = 12000.0,
      operational = true,
      chargeLevelPct = None
    )
  )
}

/** Observed threat engagement context evaluated by the economic optimizer (strictly no ground truth). */
final case class ThreatEngagementContext(
  trackId: String,
  parentTrackId: Option[String] = None,
  eventTimeEpochMs: Long,
  rangeMeters: Double,
  altitudeMeters: Double,
  speedMps: Double,
  flightPhase: FlightPhase,
  weatherRegime: WeatherRegime,
  lineOfSightClear: Option[Boolean] = None,
  rfActive: Option[Boolean] = None,
  gnssRelianceScore: Option[Double] = None,
  swarmClusterSize: Int = 1,
  inference: ThreatInferenceResult
)

/** Per-effector eligibility & `ExpectedLoss(c)` evaluation detail. */
final case class EffectorScore(
  resourceId: String,
  countermeasure: Countermeasure,
  eligible: Boolean,
  ineligibleReason: Option[String],
  costPerShotUsd: Double,
  pKill: Double,
  collateralUsd: Double,
  residualRiskUsd: Double,
  expectedLossUsd: Double
)

/** Engagement decision emitted for a single policy on a single threat context. */
final case class EngagementDecision(
  policy: EngagementPolicy,
  trackId: String,
  parentTrackId: Option[String],
  eventTimeEpochMs: Long,
  predictedClass: ThreatArchetype,
  predictionConfidence: Double,
  flightPhase: FlightPhase,
  weatherRegime: WeatherRegime,
  swarmClusterSize: Int,
  chosenCountermeasure: Option[Countermeasure],
  chosenResourceId: Option[String],
  noEligibleEffector: Boolean,
  shotCostUsd: Double,
  pKill: Double,
  collateralUsd: Double,
  residualRiskUsd: Double,
  expectedLossUsd: Double,
  inferredUasValueUsd: Double,
  inferredAssetRiskUsd: Double,
  remainingInventoryAfterShot: Option[Int],
  allScores: Vector[EffectorScore]
)

/** Cumulative side-by-side policy evaluation summary. */
final case class PolicySummary(
  policy: EngagementPolicy,
  totalEngagements: Long,
  engagedCount: Long,
  unengagedCount: Long,
  cumulativeShotCostUsd: Double,
  cumulativeResidualRiskUsd: Double,
  cumulativeExpectedLossUsd: Double,
  avgShotCostUsd: Double,
  avgPKill: Double,
  effectorCounts: Map[Countermeasure, Long]
)
