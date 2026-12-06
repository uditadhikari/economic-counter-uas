package cuas.weather

import cuas.common.models.WeatherEvent
import cuas.weather.json.{JsonValue, SimpleJson}

import java.time.{Instant, LocalDateTime, ZoneOffset}
import scala.util.Try

/** Pure parser converting Open-Meteo REST JSON responses into `WeatherEvent` records. */
object OpenMeteoParser {

  private def parseTimestamp(raw: String): Option[Instant] =
    Try(Instant.parse(raw)).toOption
      .orElse(Try(LocalDateTime.parse(raw).toInstant(ZoneOffset.UTC)).toOption)

  /** Parse an Open-Meteo `/v1/forecast` JSON response containing a `current` block. */
  def parse(
    jsonPayload: String,
    regionId: String,
    sourceId: String,
    eventId: String,
    fallbackTime: Instant,
    provider: String = "open-meteo"
  ): Either[String, WeatherEvent] = {
    SimpleJson.parse(jsonPayload).flatMap { root =>
      root.field("current") match {
        case None =>
          Left("Open-Meteo response missing 'current' object")
        case Some(current: JsonValue) =>
          val observedTime = current
            .field("time")
            .flatMap(_.asString)
            .flatMap(parseTimestamp)
            .getOrElse(fallbackTime)

          val tempC = current.field("temperature_2m").flatMap(_.asDouble)
          val humidity = current.field("relative_humidity_2m").flatMap(_.asDouble)
          val windSpeed = current.field("wind_speed_10m").flatMap(_.asDouble)
          val windDir = current.field("wind_direction_10m").flatMap(_.asDouble)
          val precip = current.field("precipitation").flatMap(_.asDouble)
          val visibility = current.field("visibility").flatMap(_.asDouble)
          val cloudCover = current.field("cloud_cover").flatMap(_.asDouble)
          val wmoCode = current.field("weather_code").flatMap(_.asInt)

          if (tempC.isEmpty && windSpeed.isEmpty && precip.isEmpty && wmoCode.isEmpty) {
            Left("Open-Meteo 'current' object contained no recognizable meteorological fields")
          } else {
            val regime = WeatherRegimeMapper.classify(
              wmoWeatherCode = wmoCode,
              precipitationMmPerHr = precip,
              visibilityMeters = visibility,
              windSpeedMps = windSpeed,
              cloudCoverPct = cloudCover
            )

            Right(
              WeatherEvent(
                eventId = eventId,
                eventTime = observedTime,
                sourceId = sourceId,
                regionId = regionId,
                weatherRegime = regime,
                provider = provider,
                temperatureC = tempC,
                relativeHumidityPct = humidity,
                windSpeedMps = windSpeed,
                windDirectionDeg = windDir,
                precipitationMmPerHr = precip,
                visibilityMeters = visibility,
                cloudCoverPct = cloudCover
              )
            )
          }
      }
    }
  }
}
