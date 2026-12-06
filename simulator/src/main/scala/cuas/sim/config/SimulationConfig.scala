package cuas.sim.config

import cuas.common.models.WeatherRegime

import java.nio.file.{Path, Paths}
import java.time.Instant
import scala.util.Try

/** Immutable configuration for reproducible C-UAS probabilistic simulation runs. */
final case class SimulationConfig(
  seed: Long = 42L,
  scenarioId: String = "scen-default",
  targetTracks: Int = 30,
  ticksPerTrack: Int = 25,
  tickIntervalSec: Double = 1.0,
  weatherRegime: WeatherRegime = WeatherRegime.Clear,
  startTime: Instant = Instant.parse("2026-04-15T12:00:00Z"),
  groundTruthDir: Path = Paths.get("data/ground_truth"),
  kafkaBootstrapServers: String = "localhost:9092",
  dryRun: Boolean = false,
  waveArrivalRatePerSec: Double = 0.25,
  swarmMeanSize: Double = 10.0,
  standoffMissileSpawnProb: Double = 0.75,
  resourcePublishIntervalSec: Int = 10
) {
  def validate: Either[String, SimulationConfig] = {
    if (scenarioId.trim.isEmpty) Left("scenarioId must be non-empty")
    else if (targetTracks <= 0) Left(s"targetTracks must be > 0, got $targetTracks")
    else if (ticksPerTrack <= 0) Left(s"ticksPerTrack must be > 0, got $ticksPerTrack")
    else if (tickIntervalSec <= 0.0) Left(s"tickIntervalSec must be > 0, got $tickIntervalSec")
    else if (waveArrivalRatePerSec <= 0.0) Left(s"waveArrivalRatePerSec must be > 0, got $waveArrivalRatePerSec")
    else if (swarmMeanSize < 5.0 || swarmMeanSize > 25.0)
      Left(s"swarmMeanSize must be in [5.0, 25.0], got $swarmMeanSize")
    else if (standoffMissileSpawnProb < 0.0 || standoffMissileSpawnProb > 1.0)
      Left(s"standoffMissileSpawnProb must be in [0.0, 1.0], got $standoffMissileSpawnProb")
    else if (resourcePublishIntervalSec <= 0)
      Left(s"resourcePublishIntervalSec must be > 0, got $resourcePublishIntervalSec")
    else Right(this)
  }

  def groundTruthFilePath: Path =
    groundTruthDir.resolve(s"ground_truth_${scenarioId}_seed$seed.jsonl")
}

object SimulationConfig {

  /** Preset suitable for full-scale 1M+ event / 2,500+ track benchmarking. */
  def largeScale(seed: Long = 42L, scenarioId: String = "scen-scale-1m"): SimulationConfig =
    SimulationConfig(
      seed = seed,
      scenarioId = scenarioId,
      targetTracks = 2500,
      ticksPerTrack = 110,
      tickIntervalSec = 1.0
    )

  /** Parse CLI arguments of the form `--flag value` (or `--dry-run`). */
  def parseArgs(args: Seq[String]): Either[String, SimulationConfig] = {
    @scala.annotation.tailrec
    def loop(remaining: List[String], acc: SimulationConfig): Either[String, SimulationConfig] =
      remaining match {
        case Nil =>
          acc.validate
        case "--dry-run" :: tail =>
          loop(tail, acc.copy(dryRun = true))
        case "--seed" :: v :: tail =>
          Try(v.toLong).toEither.left.map(e => s"Invalid --seed '$v': ${e.getMessage}") match {
            case Right(parsed) => loop(tail, acc.copy(seed = parsed))
            case Left(err)     => Left(err)
          }
        case "--scenario-id" :: v :: tail =>
          loop(tail, acc.copy(scenarioId = v))
        case "--tracks" :: v :: tail =>
          Try(v.toInt).toEither.left.map(e => s"Invalid --tracks '$v': ${e.getMessage}") match {
            case Right(parsed) => loop(tail, acc.copy(targetTracks = parsed))
            case Left(err)     => Left(err)
          }
        case "--ticks-per-track" :: v :: tail =>
          Try(v.toInt).toEither.left.map(e => s"Invalid --ticks-per-track '$v': ${e.getMessage}") match {
            case Right(parsed) => loop(tail, acc.copy(ticksPerTrack = parsed))
            case Left(err)     => Left(err)
          }
        case "--tick-interval-sec" :: v :: tail =>
          Try(v.toDouble).toEither.left.map(e => s"Invalid --tick-interval-sec '$v': ${e.getMessage}") match {
            case Right(parsed) => loop(tail, acc.copy(tickIntervalSec = parsed))
            case Left(err)     => Left(err)
          }
        case "--weather" :: v :: tail =>
          WeatherRegime.fromCode(v) match {
            case Right(regime) => loop(tail, acc.copy(weatherRegime = regime))
            case Left(err)     => Left(err)
          }
        case "--start-time" :: v :: tail =>
          Try(Instant.parse(v)).toEither.left.map(e => s"Invalid --start-time '$v': ${e.getMessage}") match {
            case Right(parsed) => loop(tail, acc.copy(startTime = parsed))
            case Left(err)     => Left(err)
          }
        case "--ground-truth-dir" :: v :: tail =>
          loop(tail, acc.copy(groundTruthDir = Paths.get(v)))
        case "--bootstrap-servers" :: v :: tail =>
          loop(tail, acc.copy(kafkaBootstrapServers = v))
        case "--wave-rate" :: v :: tail =>
          Try(v.toDouble).toEither.left.map(e => s"Invalid --wave-rate '$v': ${e.getMessage}") match {
            case Right(parsed) => loop(tail, acc.copy(waveArrivalRatePerSec = parsed))
            case Left(err)     => Left(err)
          }
        case "--swarm-mean-size" :: v :: tail =>
          Try(v.toDouble).toEither.left.map(e => s"Invalid --swarm-mean-size '$v': ${e.getMessage}") match {
            case Right(parsed) => loop(tail, acc.copy(swarmMeanSize = parsed))
            case Left(err)     => Left(err)
          }
        case "--missile-spawn-prob" :: v :: tail =>
          Try(v.toDouble).toEither.left.map(e => s"Invalid --missile-spawn-prob '$v': ${e.getMessage}") match {
            case Right(parsed) => loop(tail, acc.copy(standoffMissileSpawnProb = parsed))
            case Left(err)     => Left(err)
          }
        case "--resource-interval-sec" :: v :: tail =>
          Try(v.toInt).toEither.left.map(e => s"Invalid --resource-interval-sec '$v': ${e.getMessage}") match {
            case Right(parsed) => loop(tail, acc.copy(resourcePublishIntervalSec = parsed))
            case Left(err)     => Left(err)
          }
        case flag :: Nil =>
          Left(s"Missing value for CLI flag '$flag'")
        case unknown :: _ =>
          Left(s"Unknown CLI argument '$unknown'")
      }

    loop(args.toList, SimulationConfig())
  }
}
