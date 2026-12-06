package cuas.analytics.economics

import cuas.common.models.Countermeasure._
import cuas.common.models.FlightPhase._
import cuas.common.models.ThreatArchetype._
import cuas.common.models.{Countermeasure, WeatherRegime}

/** Pure, deterministic `ExpectedLoss(c)` economic defense scorer and eligibility gate.
  *
  * Objective from Section 5.1 of `docs/c_uas_streaming_analytics_architecture.md`:
  *   `ExpectedLoss(c) = Cost_shot(c) + (1 - P_kill(c, state)) * (V_inferred_uas + V_collateral(c) + V_asset_risk)`
  */
object ExpectedLossOptimizer {

  /** Hypothetical collateral exposure cost per countermeasure modality (USD). */
  def collateralCostUsd(countermeasure: Countermeasure): Double = countermeasure match {
    case SignalJamming   => 25.0
    case GpsJamming      => 50.0
    case LaserGuns       => 75.0
    case MicrowaveAttack => 200.0
    case BurstShell      => 1500.0
    case Missiles        => 12000.0
  }

  /** Fixed escalation priority rank used by the naive `FixedPriority` baseline (lower = higher priority). */
  private val fixedPriorityRank: Map[Countermeasure, Int] = Map(
    BurstShell      -> 1,
    Missiles        -> 2,
    LaserGuns       -> 3,
    MicrowaveAttack -> 4,
    SignalJamming   -> 5,
    GpsJamming      -> 6
  )

  /** Check operational, inventory, cooldown, envelope, and weather/LOS eligibility constraints. */
  def checkEligibility(
    effector: EffectorState,
    ctx: ThreatEngagementContext
  ): Either[String, Unit] = {
    if (!effector.operational) {
      Left("NOT_OPERATIONAL")
    } else if (effector.isDepleted) {
      Left("DEPLETED")
    } else if (effector.isOnCooldown(ctx.eventTimeEpochMs)) {
      Left("ON_COOLDOWN")
    } else if (!effector.isWithinEnvelope(ctx.rangeMeters, ctx.altitudeMeters)) {
      Left(
        f"OUT_OF_ENVELOPE(range=${ctx.rangeMeters}%.0fm,alt=${ctx.altitudeMeters}%.0fm)"
      )
    } else {
      effector.countermeasure match {
        case LaserGuns =>
          if (ctx.weatherRegime == WeatherRegime.Fog || ctx.weatherRegime == WeatherRegime.Storm) {
            Left(s"WEATHER_BLOCKED(${ctx.weatherRegime.code})")
          } else if (ctx.lineOfSightClear.contains(false)) {
            Left("NO_LINE_OF_SIGHT")
          } else {
            Right(())
          }

        case SignalJamming =>
          if (ctx.rfActive.contains(false)) Left("RF_SILENT_TARGET")
          else Right(())

        case GpsJamming =>
          if (ctx.gnssRelianceScore.exists(_ < 0.25)) Left("LOW_GNSS_RELIANCE")
          else Right(())

        case _ =>
          Right(())
      }
    }
  }

  /** Pure posterior-weighted kill probability `P_kill(c, state)` across all 7 archetypes,
    * modulated by flight phase, weather regime, and swarm density.
    */
  def estimatePKill(
    countermeasure: Countermeasure,
    ctx: ThreatEngagementContext
  ): Double = {
    val baseByClass: Map[cuas.common.models.ThreatArchetype, Double] = countermeasure match {
      case SignalJamming =>
        Map(
          CommercialQuadcopter   -> 0.90,
          LowRcsRfSilentScout    -> 0.05,
          LowAltitudeFastFpv     -> 0.38,
          LoiteringMunition      -> 0.58,
          CoordinatedSwarm       -> 0.62,
          StandoffStrikeUav      -> 0.20,
          SpawnedStandoffMissile -> 0.05
        )
      case GpsJamming =>
        Map(
          CommercialQuadcopter   -> 0.84,
          LowRcsRfSilentScout    -> 0.12,
          LowAltitudeFastFpv     -> 0.18,
          LoiteringMunition      -> 0.66,
          CoordinatedSwarm       -> 0.58,
          StandoffStrikeUav      -> 0.25,
          SpawnedStandoffMissile -> 0.10
        )
      case LaserGuns =>
        Map(
          CommercialQuadcopter   -> 0.89,
          LowRcsRfSilentScout    -> 0.91,
          LowAltitudeFastFpv     -> 0.44,
          LoiteringMunition      -> 0.84,
          CoordinatedSwarm       -> 0.36,
          StandoffStrikeUav      -> 0.25,
          SpawnedStandoffMissile -> 0.18
        )
      case MicrowaveAttack =>
        Map(
          CommercialQuadcopter   -> 0.85,
          LowRcsRfSilentScout    -> 0.78,
          LowAltitudeFastFpv     -> 0.82,
          LoiteringMunition      -> 0.80,
          CoordinatedSwarm       -> 0.93,
          StandoffStrikeUav      -> 0.15,
          SpawnedStandoffMissile -> 0.15
        )
      case BurstShell =>
        Map(
          CommercialQuadcopter   -> 0.86,
          LowRcsRfSilentScout    -> 0.85,
          LowAltitudeFastFpv     -> 0.88,
          LoiteringMunition      -> 0.85,
          CoordinatedSwarm       -> 0.46,
          StandoffStrikeUav      -> 0.35,
          SpawnedStandoffMissile -> 0.56
        )
      case Missiles =>
        Map(
          CommercialQuadcopter   -> 0.94,
          LowRcsRfSilentScout    -> 0.92,
          LowAltitudeFastFpv     -> 0.91,
          LoiteringMunition      -> 0.94,
          CoordinatedSwarm       -> 0.52,
          StandoffStrikeUav      -> 0.96,
          SpawnedStandoffMissile -> 0.93
        )
    }

    val posteriorBase = ctx.inference.posteriors.map { case (arch, prob) =>
      prob * baseByClass.getOrElse(arch, 0.2)
    }.sum

    // Phase adjustments (e.g., loitering munition transitioning to terminal dive reduces jammer/laser efficacy)
    val phaseFactor = (countermeasure, ctx.flightPhase) match {
      case (SignalJamming | GpsJamming, TerminalDive) => 0.65
      case (LaserGuns, TerminalDive)                  => 0.68
      case (BurstShell | MicrowaveAttack, TerminalDive) => 1.04
      case (Missiles, InboundMissile)                 => 1.02
      case _                                          => 1.0
    }

    // Weather adjustments
    val weatherFactor = (countermeasure, ctx.weatherRegime) match {
      case (LaserGuns, WeatherRegime.Cloudy)   => 0.90
      case (LaserGuns, WeatherRegime.HighWind) => 0.88
      case (LaserGuns, WeatherRegime.Rain)     => 0.58
      case (LaserGuns, WeatherRegime.Fog)      => 0.0
      case (LaserGuns, WeatherRegime.Storm)    => 0.0
      case (BurstShell, WeatherRegime.Storm)   => 0.92
      case (BurstShell, WeatherRegime.HighWind) => 0.95
      case (Missiles, WeatherRegime.Storm)     => 0.95
      case (MicrowaveAttack, WeatherRegime.Rain)  => 0.94
      case (MicrowaveAttack, WeatherRegime.Storm) => 0.90
      case _                                   => 1.0
    }

    // Swarm cluster boost for area-effect HPM vs single-target dilution for point effectors
    val swarmFactor =
      if (ctx.swarmClusterSize >= 4) {
        countermeasure match {
          case MicrowaveAttack => 1.06
          case SignalJamming   => 0.95
          case LaserGuns       => 0.55
          case BurstShell      => 0.68
          case Missiles        => 0.60
          case GpsJamming      => 0.90
        }
      } else 1.0

    // GNSS reliance scaling for GPS jamming
    val gnssFactor = countermeasure match {
      case GpsJamming =>
        ctx.gnssRelianceScore.map(s => 0.35 + 0.65 * math.max(0.0, math.min(1.0, s))).getOrElse(1.0)
      case _ => 1.0
    }

    val raw = posteriorBase * phaseFactor * weatherFactor * swarmFactor * gnssFactor
    math.max(0.01, math.min(0.99, raw))
  }

  /** Pure `ExpectedLoss(c)` calculation for one effector on a threat context. */
  def scoreEffector(
    effector: EffectorState,
    ctx: ThreatEngagementContext
  ): EffectorScore = {
    val collateral = collateralCostUsd(effector.countermeasure)
    val failureLossBase = ctx.inference.inferredUasValueUsd + collateral + ctx.inference.inferredAssetRiskUsd

    checkEligibility(effector, ctx) match {
      case Left(reason) =>
        EffectorScore(
          resourceId = effector.resourceId,
          countermeasure = effector.countermeasure,
          eligible = false,
          ineligibleReason = Some(reason),
          costPerShotUsd = effector.costPerShotUsd,
          pKill = 0.0,
          collateralUsd = collateral,
          residualRiskUsd = ctx.inference.inferredUasValueUsd + ctx.inference.inferredAssetRiskUsd,
          expectedLossUsd = Double.PositiveInfinity
        )

      case Right(()) =>
        val pKill = estimatePKill(effector.countermeasure, ctx)
        val residual = (1.0 - pKill) * failureLossBase
        val expectedLoss = effector.costPerShotUsd + residual
        EffectorScore(
          resourceId = effector.resourceId,
          countermeasure = effector.countermeasure,
          eligible = true,
          ineligibleReason = None,
          costPerShotUsd = effector.costPerShotUsd,
          pKill = pKill,
          collateralUsd = collateral,
          residualRiskUsd = residual,
          expectedLossUsd = expectedLoss
        )
    }
  }

  /** Score all effectors and select the countermeasure dictated by `policy`, returning the
    * immutable `EngagementDecision` alongside the updated effector inventory/cooldown states.
    */
  def evaluate(
    policy: EngagementPolicy,
    ctx: ThreatEngagementContext,
    effectors: Vector[EffectorState]
  ): (EngagementDecision, Vector[EffectorState]) = {
    val scores = effectors.map(e => scoreEffector(e, ctx))
    val eligibleScores = scores.filter(_.eligible)

    val selectedOpt: Option[EffectorScore] =
      if (eligibleScores.isEmpty) None
      else {
        policy match {
          case EngagementPolicy.CostAware =>
            Some(eligibleScores.minBy(s => (s.expectedLossUsd, s.costPerShotUsd, s.resourceId)))

          case EngagementPolicy.AlwaysHighestPKill =>
            Some(eligibleScores.maxBy(s => (s.pKill, s.costPerShotUsd, s.resourceId)))

          case EngagementPolicy.FixedPriority =>
            Some(
              eligibleScores.minBy(s =>
                (fixedPriorityRank.getOrElse(s.countermeasure, 99), s.resourceId)
              )
            )
        }
      }

    selectedOpt match {
      case None =>
        val unengagedLoss = ctx.inference.inferredUasValueUsd + ctx.inference.inferredAssetRiskUsd
        val decision = EngagementDecision(
          policy = policy,
          trackId = ctx.trackId,
          parentTrackId = ctx.parentTrackId,
          eventTimeEpochMs = ctx.eventTimeEpochMs,
          predictedClass = ctx.inference.predictedClass,
          predictionConfidence = ctx.inference.confidence,
          flightPhase = ctx.flightPhase,
          weatherRegime = ctx.weatherRegime,
          swarmClusterSize = ctx.swarmClusterSize,
          chosenCountermeasure = None,
          chosenResourceId = None,
          noEligibleEffector = true,
          shotCostUsd = 0.0,
          pKill = 0.0,
          collateralUsd = 0.0,
          residualRiskUsd = unengagedLoss,
          expectedLossUsd = unengagedLoss,
          inferredUasValueUsd = ctx.inference.inferredUasValueUsd,
          inferredAssetRiskUsd = ctx.inference.inferredAssetRiskUsd,
          remainingInventoryAfterShot = None,
          allScores = scores
        )
        (decision, effectors)

      case Some(chosen) =>
        var remainingAfter: Option[Int] = None
        val updatedEffectors = effectors.map { eff =>
          if (eff.resourceId == chosen.resourceId) {
            val next = eff.consumeShot(ctx.eventTimeEpochMs)
            remainingAfter = Some(next.remainingInventory)
            next
          } else eff
        }
        val decision = EngagementDecision(
          policy = policy,
          trackId = ctx.trackId,
          parentTrackId = ctx.parentTrackId,
          eventTimeEpochMs = ctx.eventTimeEpochMs,
          predictedClass = ctx.inference.predictedClass,
          predictionConfidence = ctx.inference.confidence,
          flightPhase = ctx.flightPhase,
          weatherRegime = ctx.weatherRegime,
          swarmClusterSize = ctx.swarmClusterSize,
          chosenCountermeasure = Some(chosen.countermeasure),
          chosenResourceId = Some(chosen.resourceId),
          noEligibleEffector = false,
          shotCostUsd = chosen.costPerShotUsd,
          pKill = chosen.pKill,
          collateralUsd = chosen.collateralUsd,
          residualRiskUsd = chosen.residualRiskUsd,
          expectedLossUsd = chosen.expectedLossUsd,
          inferredUasValueUsd = ctx.inference.inferredUasValueUsd,
          inferredAssetRiskUsd = ctx.inference.inferredAssetRiskUsd,
          remainingInventoryAfterShot = remainingAfter,
          allScores = scores
        )
        (decision, updatedEffectors)
    }
  }
}
