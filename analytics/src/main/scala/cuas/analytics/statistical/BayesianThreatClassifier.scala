package cuas.analytics.statistical

import cuas.common.models.ThreatArchetype
import cuas.common.models.ThreatArchetype._

/** Posterior inference output produced strictly from observed multi-sensor features. */
final case class ThreatInferenceResult(
  posteriors: Map[ThreatArchetype, Double],
  predictedClass: ThreatArchetype,
  confidence: Double,
  inferredUasValueUsd: Double,
  inferredAssetRiskUsd: Double,
  logLikelihoods: Map[ThreatArchetype, Double]
)

/** Archetype likelihood profile derived from hypothetical simulation assumptions in
  * `docs/statistical_assumptions.md` (Sections 2 & 3).
  */
final case class ArchetypeProfile(
  archetype: ThreatArchetype,
  prior: Double,
  expectedUasValueUsd: Double,
  assetRiskUsd: Double,
  speedMean: Double,
  speedStd: Double,
  altitudeMean: Double,
  altitudeStd: Double,
  logRcsMean: Double,
  logRcsStd: Double,
  pRfActive: Double,
  rfFreqMeanMhz: Double,
  rfFreqStdMhz: Double,
  gnssAlpha: Double,
  gnssBeta: Double,
  pElint: Double,
  acousticSplMean: Double,
  acousticSplStd: Double,
  acousticFreqMeanHz: Double,
  acousticFreqStdHz: Double,
  thermalMeanK: Double,
  thermalStdK: Double
)

/** Pure Bayesian log-likelihood threat classifier over the 7 `ThreatArchetype`s.
  *
  * Evaluates:
  *   `l(C) = log P(C) + sum_{s in observed} log P(x_s | C, weather)`
  * using numerically stable log-sum-exp normalization and zero access to ground-truth labels.
  */
object BayesianThreatClassifier {

  private val HalfLogTwoPi: Double = 0.5 * math.log(2.0 * math.Pi)

  val profiles: Vector[ArchetypeProfile] = Vector(
    ArchetypeProfile(
      archetype = CommercialQuadcopter,
      prior = 0.28,
      expectedUasValueUsd = 1500.0,
      assetRiskUsd = 15000.0,
      speedMean = 17.0,
      speedStd = 5.0,
      altitudeMean = 120.0,
      altitudeStd = 70.0,
      logRcsMean = -3.51,
      logRcsStd = 0.45,
      pRfActive = 0.96,
      rfFreqMeanMhz = 2440.0,
      rfFreqStdMhz = 180.0,
      gnssAlpha = 8.5,
      gnssBeta = 1.5,
      pElint = 0.05,
      acousticSplMean = 64.0,
      acousticSplStd = 6.0,
      acousticFreqMeanHz = 185.0,
      acousticFreqStdHz = 35.0,
      thermalMeanK = 318.0,
      thermalStdK = 10.0
    ),
    ArchetypeProfile(
      archetype = LowRcsRfSilentScout,
      prior = 0.17,
      expectedUasValueUsd = 8500.0,
      assetRiskUsd = 45000.0,
      speedMean = 24.0,
      speedStd = 6.0,
      altitudeMean = 110.0,
      altitudeStd = 65.0,
      logRcsMean = -4.83,
      logRcsStd = 0.45,
      pRfActive = 0.03,
      rfFreqMeanMhz = 915.0,
      rfFreqStdMhz = 120.0,
      gnssAlpha = 2.0,
      gnssBeta = 8.0,
      pElint = 0.02,
      acousticSplMean = 58.0,
      acousticSplStd = 6.0,
      acousticFreqMeanHz = 145.0,
      acousticFreqStdHz = 30.0,
      thermalMeanK = 314.0,
      thermalStdK = 10.0
    ),
    ArchetypeProfile(
      archetype = LowAltitudeFastFpv,
      prior = 0.19,
      expectedUasValueUsd = 4500.0,
      assetRiskUsd = 120000.0,
      speedMean = 56.0,
      speedStd = 11.0,
      altitudeMean = 35.0,
      altitudeStd = 30.0,
      logRcsMean = -5.30,
      logRcsStd = 0.50,
      pRfActive = 0.70,
      rfFreqMeanMhz = 5800.0,
      rfFreqStdMhz = 350.0,
      gnssAlpha = 2.0,
      gnssBeta = 7.0,
      pElint = 0.05,
      acousticSplMean = 74.0,
      acousticSplStd = 7.0,
      acousticFreqMeanHz = 360.0,
      acousticFreqStdHz = 65.0,
      thermalMeanK = 332.0,
      thermalStdK = 12.0
    ),
    ArchetypeProfile(
      archetype = LoiteringMunition,
      prior = 0.13,
      expectedUasValueUsd = 55000.0,
      assetRiskUsd = 350000.0,
      speedMean = 48.0,
      speedStd = 24.0,
      altitudeMean = 480.0,
      altitudeStd = 260.0,
      logRcsMean = -2.30,
      logRcsStd = 0.45,
      pRfActive = 0.55,
      rfFreqMeanMhz = 1350.0,
      rfFreqStdMhz = 220.0,
      gnssAlpha = 6.0,
      gnssBeta = 4.0,
      pElint = 0.35,
      acousticSplMean = 78.0,
      acousticSplStd = 8.0,
      acousticFreqMeanHz = 220.0,
      acousticFreqStdHz = 45.0,
      thermalMeanK = 365.0,
      thermalStdK = 18.0
    ),
    ArchetypeProfile(
      archetype = CoordinatedSwarm,
      prior = 0.08,
      expectedUasValueUsd = 3000.0,
      assetRiskUsd = 250000.0,
      speedMean = 30.0,
      speedStd = 9.0,
      altitudeMean = 115.0,
      altitudeStd = 65.0,
      logRcsMean = -3.51,
      logRcsStd = 0.45,
      pRfActive = 0.88,
      rfFreqMeanMhz = 2450.0,
      rfFreqStdMhz = 200.0,
      gnssAlpha = 7.0,
      gnssBeta = 3.0,
      pElint = 0.20,
      acousticSplMean = 76.0,
      acousticSplStd = 7.0,
      acousticFreqMeanHz = 210.0,
      acousticFreqStdHz = 50.0,
      thermalMeanK = 325.0,
      thermalStdK = 12.0
    ),
    ArchetypeProfile(
      archetype = StandoffStrikeUav,
      prior = 0.09,
      expectedUasValueUsd = 1100000.0,
      assetRiskUsd = 600000.0,
      speedMean = 68.0,
      speedStd = 14.0,
      altitudeMean = 4000.0,
      altitudeStd = 1100.0,
      logRcsMean = -0.22,
      logRcsStd = 0.40,
      pRfActive = 0.92,
      rfFreqMeanMhz = 10500.0,
      rfFreqStdMhz = 800.0,
      gnssAlpha = 5.0,
      gnssBeta = 5.0,
      pElint = 0.92,
      acousticSplMean = 52.0,
      acousticSplStd = 8.0,
      acousticFreqMeanHz = 110.0,
      acousticFreqStdHz = 35.0,
      thermalMeanK = 430.0,
      thermalStdK = 28.0
    ),
    ArchetypeProfile(
      archetype = SpawnedStandoffMissile,
      prior = 0.06,
      expectedUasValueUsd = 320000.0,
      assetRiskUsd = 2500000.0,
      speedMean = 275.0,
      speedStd = 45.0,
      altitudeMean = 1200.0,
      altitudeStd = 950.0,
      logRcsMean = -3.91,
      logRcsStd = 0.45,
      pRfActive = 0.18,
      rfFreqMeanMhz = 14200.0,
      rfFreqStdMhz = 900.0,
      gnssAlpha = 3.0,
      gnssBeta = 7.0,
      pElint = 0.65,
      acousticSplMean = 92.0,
      acousticSplStd = 9.0,
      acousticFreqMeanHz = 480.0,
      acousticFreqStdHz = 90.0,
      thermalMeanK = 620.0,
      thermalStdK = 55.0
    )
  )

  private def gaussianLogPdf(x: Double, mean: Double, std: Double): Double = {
    val safeStd = math.max(std, 1e-6)
    val z = (x - mean) / safeStd
    // Cap extreme z-scores so a single noisy outlier cannot numerically underflow all classes
    val clampedZ = math.max(-8.0, math.min(8.0, z))
    -HalfLogTwoPi - math.log(safeStd) - 0.5 * clampedZ * clampedZ
  }

  private def bernoulliLogPmf(observed: Boolean, pTrue: Double): Double = {
    val p = math.max(1e-4, math.min(1.0 - 1e-4, pTrue))
    if (observed) math.log(p) else math.log(1.0 - p)
  }

  private def betaLikeLogScore(xRaw: Double, alpha: Double, beta: Double): Double = {
    val x = math.max(0.01, math.min(0.99, xRaw))
    val mean = alpha / (alpha + beta)
    val variance = (alpha * beta) / ((alpha + beta) * (alpha + beta) * (alpha + beta + 1.0))
    gaussianLogPdf(x, mean, math.sqrt(variance) + 0.05)
  }

  private def scoreArchetype(features: FusedTrackFeatures, profile: ArchetypeProfile): Double = {
    val penalties = WeatherDegradationModel.penaltiesFor(features.weatherRegime)
    var ll = math.log(profile.prior)

    // Structural evidence from radar track split (`parent_track_id`)
    if (features.parentTrackId.isDefined) {
      ll += (if (profile.archetype == SpawnedStandoffMissile) 4.5 else -3.5)
    }

    // Structural evidence from spatial-temporal swarm cluster or EO/IR group count
    val groupSize = features.effectiveGroupSize
    if (groupSize >= 4) {
      ll += (if (profile.archetype == CoordinatedSwarm) 4.0 else -2.5)
    }

    // Continuous kinematics (fused speed & altitude)
    features.speedEstimate.foreach { est =>
      val effStd = math.hypot(profile.speedStd, est.stdDev)
      ll += gaussianLogPdf(est.mean, profile.speedMean, effStd)
    }

    features.altitudeEstimate.foreach { est =>
      val effStd = math.hypot(profile.altitudeStd, est.stdDev)
      ll += gaussianLogPdf(est.mean, profile.altitudeMean, effStd)
    }

    // Log-normal radar cross-section (RCS)
    features.rcsSqm.filter(_ > 0.0).foreach { rcs =>
      val logRcs = math.log(rcs)
      val effStd = profile.logRcsStd * math.sqrt(penalties.radarSigmaMult)
      ll += gaussianLogPdf(logRcs, profile.logRcsMean, effStd)
    }

    // RF / ELINT modality
    features.rfActive.foreach { active =>
      ll += bernoulliLogPmf(active, profile.pRfActive)
      if (active) {
        features.centerFrequencyMhz.foreach { freq =>
          ll += gaussianLogPdf(freq, profile.rfFreqMeanMhz, profile.rfFreqStdMhz * penalties.rfSigmaMult)
        }
        features.gnssRelianceScore.foreach { gnss =>
          ll += betaLikeLogScore(gnss, profile.gnssAlpha, profile.gnssBeta)
        }
        features.elintEmitterDetected.foreach { elint =>
          ll += bernoulliLogPmf(elint, profile.pElint)
        }
      }
    }

    // Acoustic modality (weather-widened variance)
    features.soundPressureLevelDb.foreach { spl =>
      ll += gaussianLogPdf(spl, profile.acousticSplMean, profile.acousticSplStd * penalties.acousticSigmaMult)
    }
    features.fundamentalFreqHz.foreach { freq =>
      ll += gaussianLogPdf(freq, profile.acousticFreqMeanHz, profile.acousticFreqStdHz * penalties.acousticSigmaMult)
    }

    // EO/IR thermal modality (weather-widened variance)
    features.thermalSignatureKelvin.foreach { tempK =>
      ll += gaussianLogPdf(tempK, profile.thermalMeanK, profile.thermalStdK * penalties.eoirSigmaMult)
    }

    ll
  }

  /** Classify a track strictly from observed multi-sensor features and weather context. */
  def classify(features: FusedTrackFeatures): ThreatInferenceResult = {
    val scored = profiles.map(p => p -> scoreArchetype(features, p))
    val maxLog = scored.map(_._2).max
    val expWeights = scored.map { case (p, ll) => p -> math.exp(ll - maxLog) }
    val z = expWeights.map(_._2).sum

    val posteriors: Map[ThreatArchetype, Double] = expWeights.map { case (p, w) =>
      p.archetype -> (w / z)
    }.toMap

    val (bestProfile, bestProb) = expWeights
      .map { case (p, w) => p -> (w / z) }
      .maxBy(_._2)

    val expectedUasValue = profiles.map(p => posteriors(p.archetype) * p.expectedUasValueUsd).sum
    val expectedAssetRisk = profiles.map(p => posteriors(p.archetype) * p.assetRiskUsd).sum

    ThreatInferenceResult(
      posteriors = posteriors,
      predictedClass = bestProfile.archetype,
      confidence = bestProb,
      inferredUasValueUsd = expectedUasValue,
      inferredAssetRiskUsd = expectedAssetRisk,
      logLikelihoods = scored.map { case (p, ll) => p.archetype -> ll }.toMap
    )
  }
}
