package cuas.analytics

import cuas.analytics.performance.{DataQualitySlice, PerformanceMetrics}
import cuas.analytics.statistical._
import cuas.common.models.{FlightPhase, ThreatArchetype, WeatherRegime}
import cuas.common.statistics.{PrecisionWeighting, WeightedMeasurement, WelfordStats}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

final class StatisticalAnalyticsSpec extends AnyFlatSpec with Matchers {

  "SensorFusion" should "weight higher-precision sensors more heavily and widen EO/IR variance in fog/storm" in {
    // Clear weather: EO/IR has tighter stdDev (0.9) than radar (2.0), so fused mean leans toward EO/IR (30.0)
    val clearSpeed = SensorFusion.fuseSpeed(
      radarSpeedMps = Some(20.0),
      radarSpeedStdMps = Some(2.0),
      eoirSpeedMps = Some(30.0),
      eoirSpeedStdMps = Some(0.9),
      weather = WeatherRegime.Clear
    ).get
    clearSpeed.mean should be > 27.0
    clearSpeed.sampleCount shouldBe 2

    // Fog weather: EO/IR sigma multiplier is 2.20 vs radar 1.10, shifting fused mean back toward radar (20.0)
    val fogSpeed = SensorFusion.fuseSpeed(
      radarSpeedMps = Some(20.0),
      radarSpeedStdMps = Some(2.0),
      eoirSpeedMps = Some(30.0),
      eoirSpeedStdMps = Some(0.9),
      weather = WeatherRegime.Fog
    ).get
    fogSpeed.mean should be < clearSpeed.mean
    fogSpeed.variance should be > clearSpeed.variance

    // Missing EO/IR degrades cleanly to radar-only estimate
    val radarOnly = SensorFusion.fuseAltitude(
      radarAltMeters = Some(150.0),
      radarAltStdMeters = Some(4.0),
      eoirAltMeters = None,
      eoirAltStdMeters = None,
      weather = WeatherRegime.Clear
    ).get
    radarOnly.mean shouldBe 150.0 +- 1e-9
    radarOnly.sampleCount shouldBe 1
  }

  "BayesianThreatClassifier" should "correctly distinguish all key threat archetypes strictly from observed features" in {
    def est(v: Double, s: Double) = PrecisionWeighting.fuse(Seq(WeightedMeasurement.fromStdDev(v, s).toOption.get)).toOption

    // 1. Commercial quadcopter (COTS)
    val cots = BayesianThreatClassifier.classify(
      FusedTrackFeatures(
        trackId = "t-cots",
        speedEstimate = est(17.0, 1.2),
        altitudeEstimate = est(110.0, 4.0),
        rcsSqm = Some(0.03),
        rfActive = Some(true),
        centerFrequencyMhz = Some(2440.0),
        gnssRelianceScore = Some(0.88),
        elintEmitterDetected = Some(false),
        soundPressureLevelDb = Some(64.0),
        fundamentalFreqHz = Some(185.0),
        thermalSignatureKelvin = Some(318.0)
      )
    )
    cots.predictedClass shouldBe ThreatArchetype.CommercialQuadcopter
    cots.posteriors.values.sum shouldBe 1.0 +- 1e-6
    cots.inferredUasValueUsd should be < 5000.0

    // 2. Low-RCS / RF-Silent Scout
    val scout = BayesianThreatClassifier.classify(
      FusedTrackFeatures(
        trackId = "t-scout",
        speedEstimate = est(24.0, 1.5),
        altitudeEstimate = est(100.0, 4.0),
        rcsSqm = Some(0.008),
        rfActive = Some(false),
        soundPressureLevelDb = Some(58.0),
        fundamentalFreqHz = Some(145.0),
        thermalSignatureKelvin = Some(314.0)
      )
    )
    scout.predictedClass shouldBe ThreatArchetype.LowRcsRfSilentScout

    // 3. Low-Altitude Fast FPV
    val fpv = BayesianThreatClassifier.classify(
      FusedTrackFeatures(
        trackId = "t-fpv",
        speedEstimate = est(60.0, 2.0),
        altitudeEstimate = est(25.0, 3.0),
        rcsSqm = Some(0.005),
        rfActive = Some(true),
        centerFrequencyMhz = Some(5800.0),
        gnssRelianceScore = Some(0.18),
        soundPressureLevelDb = Some(75.0),
        fundamentalFreqHz = Some(365.0),
        thermalSignatureKelvin = Some(334.0)
      )
    )
    fpv.predictedClass shouldBe ThreatArchetype.LowAltitudeFastFpv

    // 4. Coordinated Swarm
    val swarm = BayesianThreatClassifier.classify(
      FusedTrackFeatures(
        trackId = "t-swarm",
        speedEstimate = est(30.0, 1.5),
        altitudeEstimate = est(110.0, 4.0),
        rcsSqm = Some(0.03),
        rfActive = Some(true),
        centerFrequencyMhz = Some(2450.0),
        estimatedGroupCount = Some(8),
        swarmClusterSize = 8
      )
    )
    swarm.predictedClass shouldBe ThreatArchetype.CoordinatedSwarm

    // 5. Standoff Strike Carrier UAV
    val carrier = BayesianThreatClassifier.classify(
      FusedTrackFeatures(
        trackId = "t-carrier",
        speedEstimate = est(70.0, 2.5),
        altitudeEstimate = est(4200.0, 15.0),
        rcsSqm = Some(0.85),
        rfActive = Some(true),
        centerFrequencyMhz = Some(10500.0),
        elintEmitterDetected = Some(true),
        thermalSignatureKelvin = Some(435.0)
      )
    )
    carrier.predictedClass shouldBe ThreatArchetype.StandoffStrikeUav
    carrier.inferredUasValueUsd should be > 500000.0

    // 6. Spawned Standoff Missile (child track split)
    val missile = BayesianThreatClassifier.classify(
      FusedTrackFeatures(
        trackId = "t-missile",
        parentTrackId = Some("t-carrier"),
        speedEstimate = est(280.0, 5.0),
        altitudeEstimate = est(1200.0, 10.0),
        rcsSqm = Some(0.02),
        rfActive = Some(false),
        thermalSignatureKelvin = Some(625.0)
      )
    )
    missile.predictedClass shouldBe ThreatArchetype.SpawnedStandoffMissile
    missile.inferredAssetRiskUsd should be > 1500000.0
  }

  "TrackPhaseDetector" should "detect phase transitions and spatial-temporal swarm clusters" in {
    TrackPhaseDetector.detectPhase(Some("carrier-1"), Some(260.0), Some(1500.0), Some(6000.0), Some(-240.0), None, None) shouldBe
      FlightPhase.InboundMissile

    TrackPhaseDetector.detectPhase(None, Some(68.0), Some(4100.0), Some(10000.0), Some(-5.0), None, None) shouldBe
      FlightPhase.StandoffOrbit

    TrackPhaseDetector.detectPhase(None, Some(30.0), Some(450.0), Some(3000.0), Some(-2.0), Some(FlightPhase.Transit), Some(452.0)) shouldBe
      FlightPhase.Loiter

    TrackPhaseDetector.detectPhase(None, Some(85.0), Some(200.0), Some(1800.0), Some(-75.0), Some(FlightPhase.Loiter), Some(350.0)) shouldBe
      FlightPhase.TerminalDive

    val now = 100000L
    val swarmPoints = (1 to 5).map(i => TrackSpatialPoint(s"sw-$i", now + i * 500L, 2000.0 + i * 25.0, 45.0 + i * 1.5, 110.0 + i * 5.0))
    val isolated = TrackSpatialPoint("solo-1", now, 8500.0, 210.0, 3500.0)
    val summary = TrackPhaseDetector.detectSwarms(swarmPoints :+ isolated)

    summary.swarmClusterCount shouldBe 1
    summary.swarmTrackCount shouldBe 5
    summary.clusterSizeByTrack("sw-1") shouldBe 5
    summary.clusterSizeByTrack("solo-1") shouldBe 1
  }

  "DistributedWelford and PerformanceMetrics" should "preserve exact global variance and compute percentiles/rollups" in {
    val xs = Vector(10.0, 20.0, 30.0, 40.0, 50.0, 60.0)
    val global = WelfordStats.fromValues(xs)
    val merged = DistributedWelford.mergePartitions(Seq(WelfordStats.fromValues(xs.take(3)), WelfordStats.fromValues(xs.drop(3))))
    val summary = DistributedWelford.summarize(merged)

    summary.count shouldBe 6L
    summary.mean.get shouldBe global.mean.get +- 1e-9
    summary.variance.get shouldBe global.variance.get +- 1e-9
    summary.precision.get shouldBe (1.0 / global.variance.get) +- 1e-9

    PerformanceMetrics.throughputEventsPerSec(1000L, 500L) shouldBe 2000.0 +- 1e-9
    val lat = PerformanceMetrics.summarizeLatencies((1 to 100).map(_.toDouble))
    lat.p50Ms shouldBe 50.5 +- 1e-6
    lat.p95Ms shouldBe 95.05 +- 1e-6
    lat.p99Ms shouldBe 99.01 +- 1e-6

    val rollup = PerformanceMetrics.rollupQuality(
      "ALL",
      Seq(
        DataQualitySlice("radar", 100, 95, 5, 10, 15, 2, 1.0),
        DataQualitySlice("rf", 100, 100, 0, 5, 25, 0, 2.0)
      )
    )
    rollup.totalRecords shouldBe 200L
    rollup.validRecords shouldBe 195L
    rollup.quarantinedRecords shouldBe 5L
    rollup.duplicateRecords shouldBe 15L
    rollup.validRate shouldBe 0.975 +- 1e-9
  }
}
