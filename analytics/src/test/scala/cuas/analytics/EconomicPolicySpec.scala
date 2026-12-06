package cuas.analytics

import cuas.analytics.economics._
import cuas.analytics.statistical.{BayesianThreatClassifier, FusedTrackFeatures}
import cuas.common.models.{Countermeasure, FlightPhase, ThreatArchetype, WeatherRegime}
import cuas.common.statistics.{PrecisionWeighting, WeightedMeasurement}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

final class EconomicPolicySpec extends AnyFlatSpec with Matchers {

  private def est(v: Double, s: Double) =
    PrecisionWeighting.fuse(Seq(WeightedMeasurement.fromStdDev(v, s).toOption.get)).toOption

  private def cotsContext(trackId: String, tMs: Long, weather: WeatherRegime = WeatherRegime.Clear): ThreatEngagementContext = {
    val features = FusedTrackFeatures(
      trackId = trackId,
      weatherRegime = weather,
      speedEstimate = est(17.0, 1.0),
      altitudeEstimate = est(120.0, 4.0),
      rangeEstimate = est(1500.0, 8.0),
      rcsSqm = Some(0.03),
      rfActive = Some(true),
      centerFrequencyMhz = Some(2440.0),
      gnssRelianceScore = Some(0.88),
      elintEmitterDetected = Some(false),
      soundPressureLevelDb = Some(64.0),
      fundamentalFreqHz = Some(185.0),
      lineOfSightClear = Some(weather == WeatherRegime.Clear),
      thermalSignatureKelvin = Some(318.0)
    )
    ThreatEngagementContext(
      trackId = trackId,
      eventTimeEpochMs = tMs,
      rangeMeters = 1500.0,
      altitudeMeters = 120.0,
      speedMps = 17.0,
      flightPhase = FlightPhase.Transit,
      weatherRegime = weather,
      lineOfSightClear = Some(weather == WeatherRegime.Clear),
      rfActive = Some(true),
      gnssRelianceScore = Some(0.88),
      inference = BayesianThreatClassifier.classify(features)
    )
  }

  private def rfSilentScoutContext(trackId: String, tMs: Long, weather: WeatherRegime): ThreatEngagementContext = {
    val losClear = weather != WeatherRegime.Fog && weather != WeatherRegime.Storm
    val features = FusedTrackFeatures(
      trackId = trackId,
      weatherRegime = weather,
      speedEstimate = est(24.0, 1.5),
      altitudeEstimate = est(110.0, 4.0),
      rangeEstimate = est(1400.0, 10.0),
      rcsSqm = Some(0.008),
      rfActive = Some(false),
      gnssRelianceScore = Some(0.12),
      soundPressureLevelDb = Some(58.0),
      fundamentalFreqHz = Some(145.0),
      lineOfSightClear = Some(losClear),
      thermalSignatureKelvin = Some(314.0)
    )
    ThreatEngagementContext(
      trackId = trackId,
      eventTimeEpochMs = tMs,
      rangeMeters = 1400.0,
      altitudeMeters = 110.0,
      speedMps = 24.0,
      flightPhase = FlightPhase.Loiter,
      weatherRegime = weather,
      lineOfSightClear = Some(losClear),
      rfActive = Some(false),
      gnssRelianceScore = Some(0.12),
      inference = BayesianThreatClassifier.classify(features)
    )
  }

  private def swarmContext(trackId: String, tMs: Long): ThreatEngagementContext = {
    val features = FusedTrackFeatures(
      trackId = trackId,
      weatherRegime = WeatherRegime.Clear,
      speedEstimate = est(30.0, 1.5),
      altitudeEstimate = est(115.0, 4.0),
      rangeEstimate = est(1200.0, 8.0),
      rcsSqm = Some(0.03),
      rfActive = Some(true),
      centerFrequencyMhz = Some(2450.0),
      gnssRelianceScore = Some(0.70),
      estimatedGroupCount = Some(10),
      swarmClusterSize = 10
    )
    ThreatEngagementContext(
      trackId = trackId,
      eventTimeEpochMs = tMs,
      rangeMeters = 1200.0,
      altitudeMeters = 115.0,
      speedMps = 30.0,
      flightPhase = FlightPhase.Transit,
      weatherRegime = WeatherRegime.Clear,
      lineOfSightClear = Some(true),
      rfActive = Some(true),
      gnssRelianceScore = Some(0.70),
      swarmClusterSize = 10,
      inference = BayesianThreatClassifier.classify(features)
    )
  }

  private def inboundMissileContext(trackId: String, tMs: Long): ThreatEngagementContext = {
    val features = FusedTrackFeatures(
      trackId = trackId,
      parentTrackId = Some("carrier-01"),
      weatherRegime = WeatherRegime.Clear,
      speedEstimate = est(285.0, 4.0),
      altitudeEstimate = est(1200.0, 10.0),
      rangeEstimate = est(5500.0, 10.0),
      rcsSqm = Some(0.02),
      rfActive = Some(false),
      thermalSignatureKelvin = Some(625.0)
    )
    ThreatEngagementContext(
      trackId = trackId,
      parentTrackId = Some("carrier-01"),
      eventTimeEpochMs = tMs,
      rangeMeters = 5500.0,
      altitudeMeters = 1200.0,
      speedMps = 285.0,
      flightPhase = FlightPhase.InboundMissile,
      weatherRegime = WeatherRegime.Clear,
      lineOfSightClear = Some(true),
      rfActive = Some(false),
      gnssRelianceScore = Some(0.20),
      inference = BayesianThreatClassifier.classify(features)
    )
  }

  "ExpectedLossOptimizer.checkEligibility" should "enforce range/altitude envelope, inventory, cooldown, and weather/LOS constraints" in {
    val laser = DefaultEffectorCatalog.defaultEffectors.find(_.countermeasure == Countermeasure.LaserGuns).get
    val jammer = DefaultEffectorCatalog.defaultEffectors.find(_.countermeasure == Countermeasure.SignalJamming).get
    val ctxClear = cotsContext("t1", 10000L, WeatherRegime.Clear)

    // Out of range
    ExpectedLossOptimizer.checkEligibility(laser, ctxClear.copy(rangeMeters = 9000.0)).left.toOption.get should
      include("OUT_OF_ENVELOPE")

    // Depleted
    ExpectedLossOptimizer.checkEligibility(laser.copy(remainingInventory = 0), ctxClear) shouldBe Left("DEPLETED")

    // On cooldown
    ExpectedLossOptimizer.checkEligibility(laser.copy(cooldownAvailableAtEpochMs = 15000L), ctxClear) shouldBe Left("ON_COOLDOWN")

    // Fog / Storm blocks laser_guns
    ExpectedLossOptimizer.checkEligibility(laser, ctxClear.copy(weatherRegime = WeatherRegime.Fog)).left.toOption.get should
      include("WEATHER_BLOCKED")
    ExpectedLossOptimizer.checkEligibility(laser, ctxClear.copy(lineOfSightClear = Some(false))) shouldBe Left("NO_LINE_OF_SIGHT")

    // RF-silent blocks signal_jamming
    ExpectedLossOptimizer.checkEligibility(jammer, rfSilentScoutContext("s1", 10000L, WeatherRegime.Clear)) shouldBe Left("RF_SILENT_TARGET")
  }

  "ExpectedLossOptimizer.evaluate" should "select optimal countermeasures across threat types and weather regimes" in {
    val catalog = DefaultEffectorCatalog.defaultEffectors

    // 1. COTS quadcopter -> signal_jamming ($12)
    val (cotsDec, _) = ExpectedLossOptimizer.evaluate(EngagementPolicy.CostAware, cotsContext("t1", 10000L), catalog)
    cotsDec.chosenCountermeasure shouldBe Some(Countermeasure.SignalJamming)
    cotsDec.shotCostUsd shouldBe 12.0

    // 2. RF-silent scout in CLEAR -> laser_guns ($30); in FOG -> burst_shell ($1,800) or microwave ($120)
    val (scoutClear, _) = ExpectedLossOptimizer.evaluate(
      EngagementPolicy.CostAware,
      rfSilentScoutContext("s1", 10000L, WeatherRegime.Clear),
      catalog
    )
    scoutClear.chosenCountermeasure shouldBe Some(Countermeasure.LaserGuns)

    val (scoutFog, _) = ExpectedLossOptimizer.evaluate(
      EngagementPolicy.CostAware,
      rfSilentScoutContext("s2", 20000L, WeatherRegime.Fog),
      catalog
    )
    scoutFog.chosenCountermeasure should not be Some(Countermeasure.LaserGuns)
    scoutFog.chosenCountermeasure should not be Some(Countermeasure.SignalJamming)

    // 3. Coordinated swarm -> microwave_attack ($120)
    val (swarmDec, _) = ExpectedLossOptimizer.evaluate(EngagementPolicy.CostAware, swarmContext("sw1", 10000L), catalog)
    swarmDec.chosenCountermeasure shouldBe Some(Countermeasure.MicrowaveAttack)

    // 4. Spawned inbound missile -> missiles ($250k) justified by $2.5M asset risk
    val (missileDec, _) = ExpectedLossOptimizer.evaluate(EngagementPolicy.CostAware, inboundMissileContext("m1", 10000L), catalog)
    missileDec.predictedClass shouldBe ThreatArchetype.SpawnedStandoffMissile
    missileDec.chosenCountermeasure shouldBe Some(Countermeasure.Missiles)

    // 5. All effectors depleted -> noEligibleEffector = true
    val depletedCatalog = catalog.map(_.copy(remainingInventory = 0))
    val (noneDec, _) = ExpectedLossOptimizer.evaluate(EngagementPolicy.CostAware, cotsContext("t-none", 10000L), depletedCatalog)
    noneDec.noEligibleEffector shouldBe true
    noneDec.chosenCountermeasure shouldBe None
    noneDec.shotCostUsd shouldBe 0.0
  }

  "PolicyComparisonEngine" should "demonstrate significant cost & expected-loss savings of cost_aware over naive baselines while isolating per-policy inventory" in {
    // Mixed scenario: 20 COTS quadcopters, 4 RF-silent scouts, 4 swarm units, then 2 critical inbound missiles
    val cotsBatch = (1 to 20).map(i => cotsContext(s"cots-$i", i * 10000L))
    val scoutBatch = (1 to 4).map(i => rfSilentScoutContext(s"scout-$i", 250000L + i * 10000L, WeatherRegime.Clear))
    val swarmBatch = (1 to 4).map(i => swarmContext(s"swarm-$i", 320000L + i * 10000L))
    val missileBatch = (1 to 2).map(i => inboundMissileContext(s"missile-$i", 400000L + i * 15000L))

    val allThreats = cotsBatch ++ scoutBatch ++ swarmBatch ++ missileBatch
    val result = PolicyComparisonEngine.compareAll(allThreats)

    val costAware = result.summariesByPolicy(EngagementPolicy.CostAware)
    val highestP = result.summariesByPolicy(EngagementPolicy.AlwaysHighestPKill)
    val fixedPrio = result.summariesByPolicy(EngagementPolicy.FixedPriority)

    // Cost-aware must spend dramatically less and achieve lower cumulative ExpectedLoss than both baselines
    costAware.cumulativeShotCostUsd should be < highestP.cumulativeShotCostUsd
    costAware.cumulativeExpectedLossUsd should be < highestP.cumulativeExpectedLossUsd
    costAware.cumulativeExpectedLossUsd should be < fixedPrio.cumulativeExpectedLossUsd

    result.costSavingsVs(EngagementPolicy.CostAware, EngagementPolicy.AlwaysHighestPKill) should be > 1000000.0
    result.expectedLossSavingsVs(EngagementPolicy.CostAware, EngagementPolicy.AlwaysHighestPKill) should be > 1000000.0

    // Independent magazine tracking: AlwaysHighestPKill depleted all 16 missiles on cheap drones and had 0 left for the 2 critical missiles!
    highestP.effectorCounts.getOrElse(Countermeasure.Missiles, 0L) shouldBe 16L
    highestP.unengagedCount should be >= 2L

    // CostAware saved its missiles for the 2 inbound missiles and engaged all 30 threats cleanly!
    costAware.effectorCounts.getOrElse(Countermeasure.Missiles, 0L) shouldBe 2L
    costAware.unengagedCount shouldBe 0L
  }
}
