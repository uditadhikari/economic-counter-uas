package cuas.weather

import cuas.common.models.WeatherRegime

/** Pure rule-based classifier mapping meteorological observations to discrete `WeatherRegime`s.
  *
  * Priority rules are documented in Section 4.2 of `docs/statistical_assumptions.md`.
  */
object WeatherRegimeMapper {

  private val StormWmoCodes: Set[Int] = Set(95, 96, 99)
  private val FogWmoCodes: Set[Int]   = Set(45, 48)
  private val RainWmoCodes: Set[Int] =
    (51 to 67).toSet ++ (71 to 77).toSet ++ (80 to 86).toSet
  private val CloudyWmoCodes: Set[Int] = Set(2, 3)

  def classify(
    wmoWeatherCode: Option[Int] = None,
    precipitationMmPerHr: Option[Double] = None,
    visibilityMeters: Option[Double] = None,
    windSpeedMps: Option[Double] = None,
    cloudCoverPct: Option[Double] = None
  ): WeatherRegime = {
    val precip = precipitationMmPerHr.getOrElse(0.0)
    val wind = windSpeedMps.getOrElse(0.0)

    val isStorm =
      wmoWeatherCode.exists(StormWmoCodes.contains) ||
        (precip >= 7.5 && wind >= 12.0) ||
        (precip >= 2.0 && wind >= 18.0)

    val isFog =
      wmoWeatherCode.exists(FogWmoCodes.contains) ||
        visibilityMeters.exists(_ < 1000.0)

    val isRain =
      wmoWeatherCode.exists(RainWmoCodes.contains) ||
        precip >= 0.5

    val isHighWind =
      wind >= 10.8

    val isCloudy =
      cloudCoverPct.exists(_ >= 50.0) ||
        wmoWeatherCode.exists(CloudyWmoCodes.contains)

    if (isStorm) WeatherRegime.Storm
    else if (isFog) WeatherRegime.Fog
    else if (isRain) WeatherRegime.Rain
    else if (isHighWind) WeatherRegime.HighWind
    else if (isCloudy) WeatherRegime.Cloudy
    else WeatherRegime.Clear
  }
}
