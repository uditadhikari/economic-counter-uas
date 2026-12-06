package cuas.analytics.statistical

import cuas.common.models.WeatherRegime
import cuas.common.statistics.{PrecisionWeightedEstimate, PrecisionWeighting, WeightedMeasurement}

/** Weather-dependent sensor variance degradation multipliers derived from Section 4.1
  * of `docs/statistical_assumptions.md` (hypothetical modeling assumptions).
  */
final case class WeatherSensorPenalties(
  radarSigmaMult: Double,
  rfSigmaMult: Double,
  acousticSigmaMult: Double,
  eoirSigmaMult: Double,
  eoirLosMult: Double
) {
  def radarVariancePenalty: Double    = radarSigmaMult * radarSigmaMult
  def rfVariancePenalty: Double       = rfSigmaMult * rfSigmaMult
  def acousticVariancePenalty: Double = acousticSigmaMult * acousticSigmaMult
  def eoirVariancePenalty: Double     = eoirSigmaMult * eoirSigmaMult
}

object WeatherDegradationModel {

  def penaltiesFor(regime: WeatherRegime): WeatherSensorPenalties = regime match {
    case WeatherRegime.Clear =>
      WeatherSensorPenalties(1.00, 1.00, 1.00, 1.00, 1.00)
    case WeatherRegime.Cloudy =>
      WeatherSensorPenalties(1.05, 1.02, 1.05, 1.10, 0.92)
    case WeatherRegime.HighWind =>
      WeatherSensorPenalties(1.12, 1.05, 1.85, 1.20, 0.88)
    case WeatherRegime.Rain =>
      WeatherSensorPenalties(1.35, 1.15, 1.60, 1.65, 0.55)
    case WeatherRegime.Fog =>
      WeatherSensorPenalties(1.10, 1.05, 1.10, 2.20, 0.22)
    case WeatherRegime.Storm =>
      WeatherSensorPenalties(1.75, 1.35, 2.30, 2.60, 0.18)
  }
}

/** Observed multi-sensor features for a single track (strictly free of ground-truth labels). */
final case class FusedTrackFeatures(
  trackId: String,
  parentTrackId: Option[String] = None,
  weatherRegime: WeatherRegime = WeatherRegime.Clear,
  speedEstimate: Option[PrecisionWeightedEstimate] = None,
  altitudeEstimate: Option[PrecisionWeightedEstimate] = None,
  rangeEstimate: Option[PrecisionWeightedEstimate] = None,
  azimuthDeg: Option[Double] = None,
  radialVelocityMps: Option[Double] = None,
  angularRateDegPerSec: Option[Double] = None,
  rcsSqm: Option[Double] = None,
  rfActive: Option[Boolean] = None,
  centerFrequencyMhz: Option[Double] = None,
  gnssRelianceScore: Option[Double] = None,
  elintEmitterDetected: Option[Boolean] = None,
  soundPressureLevelDb: Option[Double] = None,
  fundamentalFreqHz: Option[Double] = None,
  harmonicIndex: Option[Double] = None,
  lineOfSightClear: Option[Boolean] = None,
  thermalSignatureKelvin: Option[Double] = None,
  opticalConfidence: Option[Double] = None,
  apparentAngularSizeMrad: Option[Double] = None,
  estimatedGroupCount: Option[Int] = None,
  swarmClusterSize: Int = 1
) {
  def effectiveGroupSize: Int =
    math.max(swarmClusterSize, estimatedGroupCount.getOrElse(1))
}

/** Pure inverse-variance precision-weighted fusion across overlapping sensor modalities. */
object SensorFusion {

  private val DefaultRadarSpeedStdMps: Double      = 1.5
  private val DefaultEoIrSpeedStdMps: Double       = 1.8
  private val DefaultRadarAltStdMeters: Double     = 5.0
  private val DefaultEoIrAltStdMeters: Double      = 4.0
  private val DefaultRadarRangeStdMeters: Double   = 8.0
  private val DefaultAcousticRangeStdMeters: Double = 90.0

  private def buildWeatherAdjusted(
    valueOpt: Option[Double],
    stdDevOpt: Option[Double],
    defaultStdDev: Double,
    variancePenalty: Double
  ): Option[WeightedMeasurement] =
    valueOpt.flatMap { value =>
      val sigma = stdDevOpt.filter(s => !s.isNaN && !s.isInfinite && s > 0.0).getOrElse(defaultStdDev)
      val baseVar = sigma * sigma
      for {
        adjVar <- PrecisionWeighting.weatherAdjustedVariance(baseVar, variancePenalty).toOption
        wm     <- WeightedMeasurement.create(value, adjVar).toOption
      } yield wm
    }

  /** Fuse overlapping scalar speed estimates from Radar and EO/IR via inverse-variance weighting. */
  def fuseSpeed(
    radarSpeedMps: Option[Double],
    radarSpeedStdMps: Option[Double],
    eoirSpeedMps: Option[Double],
    eoirSpeedStdMps: Option[Double],
    weather: WeatherRegime
  ): Option[PrecisionWeightedEstimate] = {
    val penalties = WeatherDegradationModel.penaltiesFor(weather)
    val radarMeas = buildWeatherAdjusted(
      radarSpeedMps,
      radarSpeedStdMps,
      DefaultRadarSpeedStdMps,
      penalties.radarVariancePenalty
    )
    val eoirMeas = buildWeatherAdjusted(
      eoirSpeedMps,
      eoirSpeedStdMps,
      DefaultEoIrSpeedStdMps,
      penalties.eoirVariancePenalty
    )
    PrecisionWeighting.fuseOptional(Seq(radarMeas, eoirMeas))
  }

  /** Fuse overlapping scalar altitude estimates from Radar and EO/IR via inverse-variance weighting. */
  def fuseAltitude(
    radarAltMeters: Option[Double],
    radarAltStdMeters: Option[Double],
    eoirAltMeters: Option[Double],
    eoirAltStdMeters: Option[Double],
    weather: WeatherRegime
  ): Option[PrecisionWeightedEstimate] = {
    val penalties = WeatherDegradationModel.penaltiesFor(weather)
    val radarMeas = buildWeatherAdjusted(
      radarAltMeters,
      radarAltStdMeters,
      DefaultRadarAltStdMeters,
      penalties.radarVariancePenalty
    )
    val eoirMeas = buildWeatherAdjusted(
      eoirAltMeters,
      eoirAltStdMeters,
      DefaultEoIrAltStdMeters,
      penalties.eoirVariancePenalty
    )
    PrecisionWeighting.fuseOptional(Seq(radarMeas, eoirMeas))
  }

  /** Fuse overlapping range estimates from Radar and Acoustic sensors via inverse-variance weighting. */
  def fuseRange(
    radarRangeMeters: Option[Double],
    acousticRangeMeters: Option[Double],
    acousticRangeStdMeters: Option[Double],
    weather: WeatherRegime
  ): Option[PrecisionWeightedEstimate] = {
    val penalties = WeatherDegradationModel.penaltiesFor(weather)
    val radarMeas = buildWeatherAdjusted(
      radarRangeMeters,
      None,
      DefaultRadarRangeStdMeters,
      penalties.radarVariancePenalty
    )
    val acousticMeas = buildWeatherAdjusted(
      acousticRangeMeters,
      acousticRangeStdMeters,
      DefaultAcousticRangeStdMeters,
      penalties.acousticVariancePenalty
    )
    PrecisionWeighting.fuseOptional(Seq(radarMeas, acousticMeas))
  }
}
