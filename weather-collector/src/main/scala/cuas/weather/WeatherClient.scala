package cuas.weather

import cuas.common.models.{WeatherEvent, WeatherRegime}

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.{Duration, Instant}
import java.util.{Locale, Random}
import scala.util.Try

/** Abstraction over live HTTP and offline mock weather observation sources. */
trait WeatherClient {
  def fetch(pollIndex: Int, now: Instant): Either[String, WeatherEvent]
}

/** Live Open-Meteo REST client using Java 17's built-in `java.net.http.HttpClient`. */
final class HttpOpenMeteoClient(config: WeatherCollectorConfig) extends WeatherClient {

  private val httpClient: HttpClient =
    HttpClient
      .newBuilder()
      .connectTimeout(Duration.ofSeconds(config.httpTimeoutSec.toLong))
      .build()

  def buildRequestUri(): URI = {
    val latStr = String.format(Locale.US, "%.4f", Double.box(config.latitude))
    val lonStr = String.format(Locale.US, "%.4f", Double.box(config.longitude))
    val query =
      s"latitude=$latStr&longitude=$lonStr" +
        "&wind_speed_unit=ms&timezone=UTC" +
        "&current=temperature_2m,relative_humidity_2m,wind_speed_10m,wind_direction_10m,precipitation,cloud_cover,weather_code,visibility"
    URI.create(s"${config.apiBaseUrl}?$query")
  }

  override def fetch(pollIndex: Int, now: Instant): Either[String, WeatherEvent] = {
    val request = HttpRequest
      .newBuilder()
      .uri(buildRequestUri())
      .timeout(Duration.ofSeconds(config.httpTimeoutSec.toLong))
      .header("Accept", "application/json")
      .header("User-Agent", "cuas-weather-collector/0.1")
      .GET()
      .build()

    Try(httpClient.send(request, HttpResponse.BodyHandlers.ofString())).toEither.left
      .map(err => s"Open-Meteo HTTP request failed: ${err.getClass.getSimpleName}: ${err.getMessage}")
      .flatMap { response =>
        if (response.statusCode() >= 200 && response.statusCode() < 300) {
          val eventId = f"wx-${config.regionId}-${now.toEpochMilli}-$pollIndex%05d"
          OpenMeteoParser.parse(
            jsonPayload = response.body(),
            regionId = config.regionId,
            sourceId = config.sourceId,
            eventId = eventId,
            fallbackTime = now,
            provider = "open-meteo"
          )
        } else {
          Left(s"Open-Meteo returned HTTP ${response.statusCode()}: ${response.body().take(200)}")
        }
      }
  }
}

/** Deterministic seeded mock weather source for offline tests and fallback operation. */
final class MockWeatherClient(
  regionId: String,
  sourceId: String,
  seed: Long,
  providerName: String = "mock"
) extends WeatherClient {

  private val rng = new Random(seed)

  private val templates: Vector[(WeatherRegime, Double, Double, Double, Double, Double, Double)] = Vector(
    // (regime, tempC, humidityPct, windMps, precipMmHr, visibilityM, cloudPct)
    (WeatherRegime.Clear, 21.0, 45.0, 3.5, 0.0, 16000.0, 12.0),
    (WeatherRegime.Cloudy, 17.5, 62.0, 5.2, 0.0, 12000.0, 74.0),
    (WeatherRegime.HighWind, 15.0, 55.0, 13.4, 0.0, 11000.0, 38.0),
    (WeatherRegime.Rain, 13.0, 86.0, 6.8, 3.6, 5500.0, 92.0),
    (WeatherRegime.Fog, 10.5, 97.0, 2.1, 0.0, 450.0, 88.0),
    (WeatherRegime.Storm, 14.0, 94.0, 16.5, 11.2, 1800.0, 100.0)
  )

  override def fetch(pollIndex: Int, now: Instant): Either[String, WeatherEvent] = {
    val (expectedRegime, baseTemp, baseHum, baseWind, basePrecip, baseVis, baseCloud) =
      templates(math.abs(pollIndex) % templates.length)

    val temp = baseTemp + rng.nextGaussian() * 0.6
    val hum = math.max(10.0, math.min(100.0, baseHum + rng.nextGaussian() * 2.0))
    val wind = math.max(0.0, baseWind + rng.nextGaussian() * 0.3)
    val windDir = rng.nextDouble() * 360.0
    val precip = math.max(0.0, basePrecip + (if (basePrecip > 0.0) rng.nextGaussian() * 0.2 else 0.0))
    val vis = math.max(100.0, baseVis + rng.nextGaussian() * 50.0)
    val cloud = math.max(0.0, math.min(100.0, baseCloud + rng.nextGaussian() * 2.0))

    val classified = WeatherRegimeMapper.classify(
      wmoWeatherCode = None,
      precipitationMmPerHr = Some(precip),
      visibilityMeters = Some(vis),
      windSpeedMps = Some(wind),
      cloudCoverPct = Some(cloud)
    )

    val regime = if (classified == expectedRegime) classified else expectedRegime
    val eventId = f"wx-mock-$regionId-s$seed-$pollIndex%05d"

    Right(
      WeatherEvent(
        eventId = eventId,
        eventTime = now,
        sourceId = sourceId,
        regionId = regionId,
        weatherRegime = regime,
        provider = providerName,
        temperatureC = Some(temp),
        relativeHumidityPct = Some(hum),
        windSpeedMps = Some(wind),
        windDirectionDeg = Some(windDir),
        precipitationMmPerHr = Some(precip),
        visibilityMeters = Some(vis),
        cloudCoverPct = Some(cloud)
      )
    )
  }
}

/** Tries live HTTP weather polling first and gracefully falls back to `MockWeatherClient` if offline. */
final class FallbackWeatherClient(
  primary: WeatherClient,
  fallback: WeatherClient
) extends WeatherClient {

  override def fetch(pollIndex: Int, now: Instant): Either[String, WeatherEvent] =
    primary.fetch(pollIndex, now) match {
      case right @ Right(_) => right
      case Left(err) =>
        System.err.println(s"[cuas-weather-collector] Primary fetch failed ($err); using mock fallback.")
        fallback.fetch(pollIndex, now)
    }
}
