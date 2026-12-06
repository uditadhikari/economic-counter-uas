package cuas.stream.config

import java.nio.file.{Path, Paths}
import scala.util.Try

/** Canonical Bronze and Silver Delta table names from the C-UAS medallion architecture. */
object DeltaTables {
  // Bronze (durable raw Kafka audit & replay log)
  val BronzeRadar: String     = "bronze_radar"
  val BronzeRf: String        = "bronze_rf"
  val BronzeAcoustic: String  = "bronze_acoustic"
  val BronzeEoIr: String      = "bronze_eoir"
  val BronzeResources: String = "bronze_resources"
  val BronzeWeather: String   = "bronze_weather"

  val allBronze: Vector[String] = Vector(
    BronzeRadar,
    BronzeRf,
    BronzeAcoustic,
    BronzeEoIr,
    BronzeResources,
    BronzeWeather
  )

  // Silver (validated, deduplicated, watermarked, normalized, weather-enriched)
  val SilverSensorObservations: String = "silver_sensor_observations"
  val SilverResources: String          = "silver_resources"
  val SilverWeather: String            = "silver_weather"
  val SilverDataQuality: String        = "silver_data_quality"
  val SilverQuarantine: String         = "silver_quarantine"

  val allSilver: Vector[String] = Vector(
    SilverWeather,
    SilverResources,
    SilverSensorObservations,
    SilverQuarantine,
    SilverDataQuality
  )

  // Gold (analytics-ready aggregations, stateful tracking, economic policy comparisons)
  val GoldEventStatistics: String     = "gold_event_statistics"
  val GoldSensorStatistics: String    = "gold_sensor_statistics"
  val GoldEconomicMetrics: String     = "gold_economic_metrics"
  val GoldPolicyComparison: String    = "gold_policy_comparison"
  val GoldPipelinePerformance: String = "gold_pipeline_performance"
  val GoldDataQuality: String         = "gold_data_quality"

  val allGold: Vector[String] = Vector(
    GoldEventStatistics,
    GoldSensorStatistics,
    GoldEconomicMetrics,
    GoldPolicyComparison,
    GoldPipelinePerformance,
    GoldDataQuality
  )

  // Single-pass Pattern 2 query checkpoint name
  val LiveBronzeSilverCheckpoint: String = "live_bronze_silver"
}

/** Structured Streaming trigger strategy. */
sealed trait StreamingTriggerMode extends Product with Serializable {
  def code: String
}

object StreamingTriggerMode {
  case object AvailableNow extends StreamingTriggerMode {
    val code: String = "available-now"
  }

  final case class ProcessingTime(interval: String, intervalMillis: Long) extends StreamingTriggerMode {
    val code: String = s"processing-time:$interval"
  }

  def parse(raw: String): Either[String, StreamingTriggerMode] =
    Option(raw).map(_.trim.toLowerCase) match {
      case Some("available-now") | Some("availablenow") | Some("once") =>
        Right(AvailableNow)
      case Some(s) if s.startsWith("processing-time:") =>
        val interval = s.stripPrefix("processing-time:").trim
        StreamingConfig.parseDurationMillis(interval).flatMap { ms =>
          if (ms > 0L) Right(ProcessingTime(interval, ms))
          else Left("ProcessingTime interval must be > 0 (e.g. 'processing-time:5s')")
        }
      case other =>
        Left(s"Unknown trigger mode '${other.getOrElse("")}'. Expected 'available-now' or 'processing-time:<duration>'")
    }
}

/** Strategy for aligning `silver_weather` records onto `silver_sensor_observations`.
  *
  * `AsOfWithLatestFallback` selects the latest weather observation at or before the sensor
  * `event_time`, falling back to the latest available weather record when simulated sensor
  * timestamps differ from live weather timestamps.
  */
sealed trait WeatherAlignmentMode extends Product with Serializable {
  def code: String
}

object WeatherAlignmentMode {
  case object AsOfWithLatestFallback extends WeatherAlignmentMode {
    val code: String = "as-of-or-latest"
  }

  case object LatestOnly extends WeatherAlignmentMode {
    val code: String = "latest-only"
  }

  def parse(raw: String): Either[String, WeatherAlignmentMode] =
    Option(raw).map(_.trim.toLowerCase) match {
      case Some("as-of-or-latest") | Some("as_of_or_latest") | Some("asof") =>
        Right(AsOfWithLatestFallback)
      case Some("latest-only") | Some("latest_only") | Some("latest") =>
        Right(LatestOnly)
      case other =>
        Left(s"Unknown weather alignment mode '${other.getOrElse("")}'. Expected 'as-of-or-latest' or 'latest-only'")
    }
}

/** Immutable configuration for the Pattern 2 single-pass Bronze & Silver streaming pipeline. */
final case class StreamingConfig(
  appName: String = "cuas-streaming",
  master: String = "local[*]",
  kafkaBootstrapServers: String = "localhost:9092",
  startingOffsets: String = "earliest",
  maxOffsetsPerTrigger: Option[Long] = None,
  deltaBasePath: Path = Paths.get("data/delta"),
  checkpointBasePath: Path = Paths.get("data/checkpoints"),
  watermarkDelay: String = "10 minutes",
  triggerMode: StreamingTriggerMode = StreamingTriggerMode.AvailableNow,
  weatherAlignmentMode: WeatherAlignmentMode = WeatherAlignmentMode.AsOfWithLatestFallback,
  shufflePartitions: Int = 4,
  enableSparkUi: Boolean = false
) {
  def deltaTablePath(tableName: String): String =
    deltaBasePath.resolve(tableName).toAbsolutePath.normalize().toString

  def checkpointPath(queryName: String): String =
    checkpointBasePath.resolve(queryName).toAbsolutePath.normalize().toString

  def watermarkDelayMillis: Long =
    StreamingConfig.parseDurationMillis(watermarkDelay).getOrElse(600000L)

  def validate: Either[String, StreamingConfig] = {
    if (appName.trim.isEmpty) Left("appName must be non-empty")
    else if (master.trim.isEmpty) Left("master must be non-empty")
    else if (kafkaBootstrapServers.trim.isEmpty) Left("kafkaBootstrapServers must be non-empty")
    else if (maxOffsetsPerTrigger.exists(_ <= 0L)) Left("maxOffsetsPerTrigger must be > 0")
    else if (shufflePartitions <= 0) Left(s"shufflePartitions must be > 0, got $shufflePartitions")
    else StreamingConfig.parseDurationMillis(watermarkDelay).map(_ => this)
  }
}

object StreamingConfig {

  private val DurationPattern = """^\s*(\d+)\s*(ms|millisecond|milliseconds|s|sec|secs|second|seconds|m|min|mins|minute|minutes|h|hr|hrs|hour|hours|d|day|days)\s*$""".r

  /** Pure parser converting human-readable Spark duration strings (e.g. "5 minutes") to milliseconds. */
  def parseDurationMillis(expr: String): Either[String, Long] =
    Option(expr).map(_.trim.toLowerCase) match {
      case Some(DurationPattern(amountStr, unit)) =>
        Try(amountStr.toLong).toEither
          .left
          .map(e => s"Invalid duration '$expr': ${e.getMessage}")
          .flatMap { amount =>
            val mult = unit match {
              case "ms" | "millisecond" | "milliseconds" => 1L
              case "s" | "sec" | "secs" | "second" | "seconds" => 1000L
              case "m" | "min" | "mins" | "minute" | "minutes" => 60L * 1000L
              case "h" | "hr" | "hrs" | "hour" | "hours"       => 3600L * 1000L
              case "d" | "day" | "days"                        => 86400L * 1000L
            }
            Right(amount * mult)
          }
      case _ =>
        Left(s"Invalid watermark duration '$expr'. Examples: '30 seconds', '5 minutes', '1 hour'")
    }

  def parseArgs(args: Seq[String]): Either[String, StreamingConfig] = {
    @scala.annotation.tailrec
    def loop(remaining: List[String], acc: StreamingConfig): Either[String, StreamingConfig] =
      remaining match {
        case Nil =>
          acc.validate
        case "--app-name" :: v :: tail =>
          loop(tail, acc.copy(appName = v))
        case "--master" :: v :: tail =>
          loop(tail, acc.copy(master = v))
        case "--bootstrap-servers" :: v :: tail =>
          loop(tail, acc.copy(kafkaBootstrapServers = v))
        case "--starting-offsets" :: v :: tail =>
          loop(tail, acc.copy(startingOffsets = v))
        case "--max-offsets-per-trigger" :: v :: tail =>
          Try(v.toLong).toEither.left.map(e => s"Invalid --max-offsets-per-trigger '$v': ${e.getMessage}") match {
            case Right(parsed) => loop(tail, acc.copy(maxOffsetsPerTrigger = Some(parsed)))
            case Left(err)     => Left(err)
          }
        case "--delta-dir" :: v :: tail =>
          loop(tail, acc.copy(deltaBasePath = Paths.get(v)))
        case "--checkpoint-dir" :: v :: tail =>
          loop(tail, acc.copy(checkpointBasePath = Paths.get(v)))
        case "--watermark-delay" :: v :: tail =>
          loop(tail, acc.copy(watermarkDelay = v))
        case "--trigger" :: v :: tail =>
          StreamingTriggerMode.parse(v) match {
            case Right(mode) => loop(tail, acc.copy(triggerMode = mode))
            case Left(err)   => Left(err)
          }
        case "--weather-alignment" :: v :: tail =>
          WeatherAlignmentMode.parse(v) match {
            case Right(mode) => loop(tail, acc.copy(weatherAlignmentMode = mode))
            case Left(err)   => Left(err)
          }
        case "--shuffle-partitions" :: v :: tail =>
          Try(v.toInt).toEither.left.map(e => s"Invalid --shuffle-partitions '$v': ${e.getMessage}") match {
            case Right(parsed) => loop(tail, acc.copy(shufflePartitions = parsed))
            case Left(err)     => Left(err)
          }
        case "--enable-ui" :: tail =>
          loop(tail, acc.copy(enableSparkUi = true))
        case flag :: Nil =>
          Left(s"Missing value for CLI flag '$flag'")
        case unknown :: _ =>
          Left(s"Unknown CLI argument '$unknown'")
      }

    loop(args.toList, StreamingConfig())
  }
}
