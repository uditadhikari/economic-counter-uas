package cuas.sim.distributions

import cuas.common.models.WeatherRegime

/** Weather-dependent sensor noise, dropout, and LOS multipliers from `docs/statistical_assumptions.md`. */
final case class WeatherSensorMultipliers(
  radarNoiseMult: Double,
  radarDetectionMult: Double,
  rfNoiseMult: Double,
  acousticNoiseMult: Double,
  acousticDetectionMult: Double,
  ambientNoiseShiftDb: Double,
  eoirLosMult: Double,
  eoirNoiseMult: Double,
  eoirConfidenceScale: Double
)

object WeatherEffects {

  /** Base ambient acoustic noise floor in clear weather (dB). */
  val BaseAmbientNoiseDb: Double = 42.0

  def forRegime(regime: WeatherRegime): WeatherSensorMultipliers = regime match {
    case WeatherRegime.Clear =>
      WeatherSensorMultipliers(
        radarNoiseMult = 1.00,
        radarDetectionMult = 1.00,
        rfNoiseMult = 1.00,
        acousticNoiseMult = 1.00,
        acousticDetectionMult = 1.00,
        ambientNoiseShiftDb = 0.0,
        eoirLosMult = 1.00,
        eoirNoiseMult = 1.00,
        eoirConfidenceScale = 1.00
      )
    case WeatherRegime.Cloudy =>
      WeatherSensorMultipliers(
        radarNoiseMult = 1.05,
        radarDetectionMult = 0.99,
        rfNoiseMult = 1.02,
        acousticNoiseMult = 1.05,
        acousticDetectionMult = 0.98,
        ambientNoiseShiftDb = 2.0,
        eoirLosMult = 0.92,
        eoirNoiseMult = 1.10,
        eoirConfidenceScale = 0.95
      )
    case WeatherRegime.HighWind =>
      WeatherSensorMultipliers(
        radarNoiseMult = 1.12,
        radarDetectionMult = 0.97,
        rfNoiseMult = 1.05,
        acousticNoiseMult = 1.85,
        acousticDetectionMult = 0.58,
        ambientNoiseShiftDb = 16.0,
        eoirLosMult = 0.88,
        eoirNoiseMult = 1.20,
        eoirConfidenceScale = 0.92
      )
    case WeatherRegime.Rain =>
      WeatherSensorMultipliers(
        radarNoiseMult = 1.35,
        radarDetectionMult = 0.90,
        rfNoiseMult = 1.15,
        acousticNoiseMult = 1.60,
        acousticDetectionMult = 0.68,
        ambientNoiseShiftDb = 12.0,
        eoirLosMult = 0.55,
        eoirNoiseMult = 1.65,
        eoirConfidenceScale = 0.74
      )
    case WeatherRegime.Fog =>
      WeatherSensorMultipliers(
        radarNoiseMult = 1.10,
        radarDetectionMult = 0.96,
        rfNoiseMult = 1.05,
        acousticNoiseMult = 1.10,
        acousticDetectionMult = 0.95,
        ambientNoiseShiftDb = 1.0,
        eoirLosMult = 0.22,
        eoirNoiseMult = 2.20,
        eoirConfidenceScale = 0.52
      )
    case WeatherRegime.Storm =>
      WeatherSensorMultipliers(
        radarNoiseMult = 1.75,
        radarDetectionMult = 0.78,
        rfNoiseMult = 1.35,
        acousticNoiseMult = 2.30,
        acousticDetectionMult = 0.35,
        ambientNoiseShiftDb = 22.0,
        eoirLosMult = 0.18,
        eoirNoiseMult = 2.60,
        eoirConfidenceScale = 0.45
      )
  }
}
