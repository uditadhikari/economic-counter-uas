package cuas.weather

import cuas.common.models.{CuasEvent, KafkaTopics, WeatherEvent, WeatherRegime}
import cuas.weather.json.{JBoolean, JNull, JNumber, JString, SimpleJson, WeatherJsonSerializer}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import scala.collection.mutable.ArrayBuffer

class WeatherCollectorSpec extends AnyFlatSpec with Matchers {

  private val fallbackInstant: Instant = Instant.parse("2026-04-15T12:00:00Z")

  "SimpleJson" should "parse objects, arrays, numbers, escapes, booleans, and nulls" in {
    val raw =
      """{
        |  "name": "open-meteo \"v1\"",
        |  "temp": -4.25,
        |  "exp": 1.5e3,
        |  "active": true,
        |  "missing": null,
        |  "items": [1, 2, false]
        |}""".stripMargin

    val parsed = SimpleJson.parse(raw).fold(fail(_), identity)
    parsed.field("name") shouldBe Some(JString("""open-meteo "v1""""))
    parsed.field("temp") shouldBe Some(JNumber(-4.25))
    parsed.field("exp") shouldBe Some(JNumber(1500.0))
    parsed.field("active") shouldBe Some(JBoolean(true))
    parsed.asObject.flatMap(_.get("missing")) shouldBe Some(JNull)
    parsed.field("missing") shouldBe None
    parsed.field("items").flatMap(_.asArray).map(_.size) shouldBe Some(3)

    SimpleJson.parse("{invalid").isLeft shouldBe true
    SimpleJson.parse("""{"a": 1} trailing""").isLeft shouldBe true
  }

  "WeatherRegimeMapper" should "classify all six WeatherRegimes with correct priority rules" in {
    // Storm via WMO thunderstorm code
    WeatherRegimeMapper.classify(wmoWeatherCode = Some(95), precipitationMmPerHr = Some(0.0)) shouldBe WeatherRegime.Storm
    // Storm via heavy rain + strong wind
    WeatherRegimeMapper.classify(precipitationMmPerHr = Some(9.0), windSpeedMps = Some(14.0)) shouldBe WeatherRegime.Storm
    // Fog via WMO code or visibility < 1000 m
    WeatherRegimeMapper.classify(wmoWeatherCode = Some(45), cloudCoverPct = Some(90.0)) shouldBe WeatherRegime.Fog
    WeatherRegimeMapper.classify(visibilityMeters = Some(600.0), cloudCoverPct = Some(80.0)) shouldBe WeatherRegime.Fog
    // Rain via WMO drizzle/rain code or precipitation >= 0.5 mm/hr
    WeatherRegimeMapper.classify(wmoWeatherCode = Some(63), windSpeedMps = Some(5.0)) shouldBe WeatherRegime.Rain
    WeatherRegimeMapper.classify(precipitationMmPerHr = Some(1.4), windSpeedMps = Some(4.0)) shouldBe WeatherRegime.Rain
    // High wind >= 10.8 m/s without rain/fog/storm
    WeatherRegimeMapper.classify(windSpeedMps = Some(12.5), cloudCoverPct = Some(20.0)) shouldBe WeatherRegime.HighWind
    // Cloudy via cloud cover >= 50% or WMO code 2/3
    WeatherRegimeMapper.classify(cloudCoverPct = Some(65.0), windSpeedMps = Some(3.0)) shouldBe WeatherRegime.Cloudy
    WeatherRegimeMapper.classify(wmoWeatherCode = Some(3), cloudCoverPct = Some(10.0)) shouldBe WeatherRegime.Cloudy
    // Clear fallback
    WeatherRegimeMapper.classify(
      wmoWeatherCode = Some(0),
      precipitationMmPerHr = Some(0.0),
      visibilityMeters = Some(16000.0),
      windSpeedMps = Some(3.2),
      cloudCoverPct = Some(10.0)
    ) shouldBe WeatherRegime.Clear
  }

  "OpenMeteoParser" should "parse a complete Open-Meteo current JSON payload into a WeatherEvent" in {
    val openMeteoJson =
      """{
        |  "latitude": 42.36,
        |  "longitude": -71.06,
        |  "timezone": "GMT",
        |  "current": {
        |    "time": "2026-04-15T14:30",
        |    "interval": 900,
        |    "temperature_2m": 16.4,
        |    "relative_humidity_2m": 88,
        |    "wind_speed_10m": 7.2,
        |    "wind_direction_10m": 215,
        |    "precipitation": 2.8,
        |    "cloud_cover": 95,
        |    "weather_code": 61,
        |    "visibility": 4800.0
        |  }
        |}""".stripMargin

    val event = OpenMeteoParser
      .parse(
        jsonPayload = openMeteoJson,
        regionId = "sector-alpha",
        sourceId = "open-meteo-poller-01",
        eventId = "wx-evt-001",
        fallbackTime = fallbackInstant
      )
      .fold(fail(_), identity)

    event.eventId shouldBe "wx-evt-001"
    event.eventTime shouldBe Instant.parse("2026-04-15T14:30:00Z")
    event.regionId shouldBe "sector-alpha"
    event.partitionKey shouldBe "sector-alpha"
    event.kafkaTopic shouldBe KafkaTopics.WeatherEvents
    event.schemaVersion shouldBe CuasEvent.CurrentSchemaVersion
    event.provider shouldBe "open-meteo"
    event.weatherRegime shouldBe WeatherRegime.Rain
    event.temperatureC shouldBe Some(16.4)
    event.relativeHumidityPct shouldBe Some(88.0)
    event.windSpeedMps shouldBe Some(7.2)
    event.windDirectionDeg shouldBe Some(215.0)
    event.precipitationMmPerHr shouldBe Some(2.8)
    event.visibilityMeters shouldBe Some(4800.0)
    event.cloudCoverPct shouldBe Some(95.0)
  }

  it should "handle null/omitted optional fields gracefully and reject invalid payloads" in {
    val partialJson =
      """{
        |  "current": {
        |    "time": "2026-04-15T15:00:00Z",
        |    "temperature_2m": 11.2,
        |    "wind_speed_10m": 2.0,
        |    "precipitation": 0.0,
        |    "weather_code": 45,
        |    "visibility": null
        |  }
        |}""".stripMargin

    val event = OpenMeteoParser
      .parse(partialJson, "sector-beta", "poller", "wx-002", fallbackInstant)
      .fold(fail(_), identity)

    event.weatherRegime shouldBe WeatherRegime.Fog
    event.visibilityMeters shouldBe None
    event.cloudCoverPct shouldBe None
    event.relativeHumidityPct shouldBe None

    OpenMeteoParser.parse("""{"latitude": 42.0}""", "s", "p", "id", fallbackInstant).isLeft shouldBe true
    OpenMeteoParser.parse("""{"current": {}}""", "s", "p", "id", fallbackInstant).isLeft shouldBe true
    OpenMeteoParser.parse("not-json", "s", "p", "id", fallbackInstant).isLeft shouldBe true
  }

  "MockWeatherClient and FallbackWeatherClient" should "be reproducible and fall back cleanly when offline" in {
    val c1 = new MockWeatherClient("sector-alpha", "mock-src", seed = 42L)
    val c2 = new MockWeatherClient("sector-alpha", "mock-src", seed = 42L)

    val seq1 = (0 until 6).map(i => c1.fetch(i, fallbackInstant.plusSeconds(i * 60L)).fold(fail(_), identity))
    val seq2 = (0 until 6).map(i => c2.fetch(i, fallbackInstant.plusSeconds(i * 60L)).fold(fail(_), identity))

    seq1 shouldBe seq2
    seq1.map(_.weatherRegime).toSet shouldBe WeatherRegime.values.toSet

    val failingPrimary = new WeatherClient {
      override def fetch(pollIndex: Int, now: Instant): Either[String, WeatherEvent] =
        Left("Simulated network unreachable")
    }
    val fallbackClient = new FallbackWeatherClient(
      primary = failingPrimary,
      fallback = new MockWeatherClient("sector-alpha", "src", seed = 42L, providerName = "mock-fallback")
    )

    val recovered = fallbackClient.fetch(0, fallbackInstant).fold(fail(_), identity)
    recovered.provider shouldBe "mock-fallback"
    recovered.regionId shouldBe "sector-alpha"

    // Verify WeatherJsonSerializer produces valid JSON round-trippable by SimpleJson
    val serialized = WeatherJsonSerializer.toJson(recovered)
    val reparsed = SimpleJson.parse(serialized).fold(fail(_), identity)
    reparsed.field("region_id") shouldBe Some(JString("sector-alpha"))
    reparsed.field("weather_regime") shouldBe Some(JString(recovered.weatherRegime.code))
    reparsed.field("provider") shouldBe Some(JString("mock-fallback"))
    serialized should not include "true_drone_class"
  }

  "WeatherCollectorApp.run" should "poll maxPolls times and publish every WeatherEvent" in {
    val published = ArrayBuffer.empty[WeatherEvent]
    val publisher = new WeatherPublisher {
      override def publish(event: WeatherEvent): Either[String, Unit] = {
        published += event
        Right(())
      }
      override def close(): Unit = ()
    }
    val cfg = WeatherCollectorConfig(
      regionId = "sector-test",
      pollIntervalSec = 0,
      maxPolls = Some(3),
      mode = WeatherSourceMode.Mock,
      mockSeed = 7L
    )
    val client = WeatherCollectorApp.buildClient(cfg)
    val collected = WeatherCollectorApp
      .run(cfg, client, publisher, nowFn = () => fallbackInstant, sleepFn = _ => ())
      .fold(fail(_), identity)

    collected should have size 3
    published.toVector shouldBe collected
  }

  "WeatherCollectorConfig.parseArgs" should "parse valid arguments and reject invalid bounds" in {
    val parsed = WeatherCollectorConfig.parseArgs(
      Seq("--region-id", "sector-north", "--lat", "42.37", "--lon", "-71.11", "--mode", "mock", "--max-polls", "2", "--dry-run")
    )
    parsed.isRight shouldBe true
    parsed.foreach { c =>
      c.regionId shouldBe "sector-north"
      c.mode shouldBe WeatherSourceMode.Mock
      c.maxPolls shouldBe Some(2)
      c.dryRun shouldBe true
    }

    WeatherCollectorConfig.parseArgs(Seq("--lat", "120.0")).isLeft shouldBe true
    WeatherCollectorConfig.parseArgs(Seq("--mode", "invalid")).isLeft shouldBe true
  }
}
