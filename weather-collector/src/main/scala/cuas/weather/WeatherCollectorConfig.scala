package cuas.weather

import scala.util.Try

/** Execution mode for the external weather collector. */
sealed trait WeatherSourceMode extends Product with Serializable {
  def code: String
}

object WeatherSourceMode {
  case object OpenMeteo extends WeatherSourceMode { val code: String = "open-meteo" }
  case object Mock extends WeatherSourceMode { val code: String = "mock" }
  case object OpenMeteoWithFallback extends WeatherSourceMode { val code: String = "open-meteo-fallback" }

  def fromCode(raw: String): Either[String, WeatherSourceMode] =
    Option(raw).map(_.trim.toLowerCase) match {
      case Some("open-meteo")          => Right(OpenMeteo)
      case Some("mock")                => Right(Mock)
      case Some("open-meteo-fallback") => Right(OpenMeteoWithFallback)
      case _                           => Left(s"Unknown weather mode '$raw' (expected open-meteo, mock, or open-meteo-fallback)")
    }
}

/** Configuration for the periodic Open-Meteo weather poller. */
final case class WeatherCollectorConfig(
  regionId: String = "sector-alpha",
  latitude: Double = 42.3601,
  longitude: Double = -71.0589,
  pollIntervalSec: Int = 60,
  maxPolls: Option[Int] = None,
  sourceId: String = "open-meteo-poller-01",
  apiBaseUrl: String = "https://api.open-meteo.com/v1/forecast",
  mode: WeatherSourceMode = WeatherSourceMode.OpenMeteoWithFallback,
  mockSeed: Long = 42L,
  kafkaBootstrapServers: String = "localhost:9092",
  dryRun: Boolean = false,
  httpTimeoutSec: Int = 10
) {
  def validate: Either[String, WeatherCollectorConfig] = {
    if (regionId.trim.isEmpty) Left("regionId must be non-empty")
    else if (latitude < -90.0 || latitude > 90.0) Left(s"latitude out of bounds [-90, 90]: $latitude")
    else if (longitude < -180.0 || longitude > 180.0) Left(s"longitude out of bounds [-180, 180]: $longitude")
    else if (pollIntervalSec < 0) Left(s"pollIntervalSec must be >= 0, got $pollIntervalSec")
    else if (maxPolls.exists(_ <= 0)) Left(s"maxPolls must be > 0 when set, got $maxPolls")
    else if (httpTimeoutSec <= 0) Left(s"httpTimeoutSec must be > 0, got $httpTimeoutSec")
    else Right(this)
  }
}

object WeatherCollectorConfig {

  def parseArgs(args: Seq[String]): Either[String, WeatherCollectorConfig] = {
    @scala.annotation.tailrec
    def loop(remaining: List[String], acc: WeatherCollectorConfig): Either[String, WeatherCollectorConfig] =
      remaining match {
        case Nil =>
          acc.validate
        case "--dry-run" :: tail =>
          loop(tail, acc.copy(dryRun = true))
        case "--region-id" :: v :: tail =>
          loop(tail, acc.copy(regionId = v))
        case "--lat" :: v :: tail =>
          Try(v.toDouble).toEither.left.map(e => s"Invalid --lat '$v': ${e.getMessage}") match {
            case Right(parsed) => loop(tail, acc.copy(latitude = parsed))
            case Left(err)     => Left(err)
          }
        case "--lon" :: v :: tail =>
          Try(v.toDouble).toEither.left.map(e => s"Invalid --lon '$v': ${e.getMessage}") match {
            case Right(parsed) => loop(tail, acc.copy(longitude = parsed))
            case Left(err)     => Left(err)
          }
        case "--poll-interval-sec" :: v :: tail =>
          Try(v.toInt).toEither.left.map(e => s"Invalid --poll-interval-sec '$v': ${e.getMessage}") match {
            case Right(parsed) => loop(tail, acc.copy(pollIntervalSec = parsed))
            case Left(err)     => Left(err)
          }
        case "--max-polls" :: v :: tail =>
          Try(v.toInt).toEither.left.map(e => s"Invalid --max-polls '$v': ${e.getMessage}") match {
            case Right(parsed) => loop(tail, acc.copy(maxPolls = Some(parsed)))
            case Left(err)     => Left(err)
          }
        case "--source-id" :: v :: tail =>
          loop(tail, acc.copy(sourceId = v))
        case "--api-url" :: v :: tail =>
          loop(tail, acc.copy(apiBaseUrl = v))
        case "--mode" :: v :: tail =>
          WeatherSourceMode.fromCode(v) match {
            case Right(m)  => loop(tail, acc.copy(mode = m))
            case Left(err) => Left(err)
          }
        case "--mock-seed" :: v :: tail =>
          Try(v.toLong).toEither.left.map(e => s"Invalid --mock-seed '$v': ${e.getMessage}") match {
            case Right(parsed) => loop(tail, acc.copy(mockSeed = parsed))
            case Left(err)     => Left(err)
          }
        case "--bootstrap-servers" :: v :: tail =>
          loop(tail, acc.copy(kafkaBootstrapServers = v))
        case "--http-timeout-sec" :: v :: tail =>
          Try(v.toInt).toEither.left.map(e => s"Invalid --http-timeout-sec '$v': ${e.getMessage}") match {
            case Right(parsed) => loop(tail, acc.copy(httpTimeoutSec = parsed))
            case Left(err)     => Left(err)
          }
        case flag :: Nil =>
          Left(s"Missing value for CLI flag '$flag'")
        case unknown :: _ =>
          Left(s"Unknown CLI argument '$unknown'")
      }

    loop(args.toList, WeatherCollectorConfig())
  }
}
