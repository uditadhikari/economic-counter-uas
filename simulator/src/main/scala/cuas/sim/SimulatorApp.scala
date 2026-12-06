package cuas.sim

import cuas.sim.config.SimulationConfig
import cuas.sim.generators.{SimulationEngine, SimulationSummary}
import cuas.sim.kafka.{DryRunPublisher, EventPublisher, KafkaEventPublisher}
import cuas.sim.serialization.GroundTruthWriter

/** CLI entrypoint for the seeded C-UAS probabilistic simulation engine.
  *
  * Example (smoke test):
  *   `sbt "simulator/run --seed 42 --tracks 30 --ticks-per-track 20 --weather CLEAR"`
  *
  * Example (1M+ event scale):
  *   `sbt "simulator/run --seed 42 --tracks 2500 --ticks-per-track 110 --scenario-id scale-1m"`
  */
object SimulatorApp {

  def run(config: SimulationConfig): Either[String, SimulationSummary] = {
    val startNanos = System.nanoTime()
    GroundTruthWriter.open(config.groundTruthFilePath).flatMap { gtWriter =>
      val publisher: EventPublisher =
        if (config.dryRun) new DryRunPublisher()
        else new KafkaEventPublisher(config.kafkaBootstrapServers)

      try {
        val result = SimulationEngine.stream(config)(
          onEvent = evt => publisher.publish(evt),
          onGroundTruth = gt => gtWriter.write(gt)
        )
        gtWriter.flush()
        result.flatMap { summary =>
          publisher.flush().map { published =>
            val elapsedSec = math.max(1e-6, (System.nanoTime() - startNanos) / 1e9)
            val rate = published / elapsedSec
            println(
              s"""[cuas-simulator] Completed scenario='${summary.scenarioId}' seed=${summary.seed} weather=${config.weatherRegime.code}
                 |  tracks=${summary.totalTracks} (childMissiles=${summary.spawnedChildMissiles}, swarmTracks=${summary.swarmTracks})
                 |  events=${summary.totalEvents} published=$published mode=${if (config.dryRun) "dry-run" else s"kafka(${config.kafkaBootstrapServers})"}
                 |  throughput=${f"$rate%.1f"} events/sec elapsed=${f"$elapsedSec%.2f"}s
                 |  groundTruth=${config.groundTruthFilePath}
                 |  byTopic=${summary.countsByTopic.toSeq.sortBy(_._1).map { case (k, v) => s"$k=$v" }.mkString(", ")}""".stripMargin
            )
            summary
          }
        }
      } finally {
        gtWriter.close()
        publisher.close()
      }
    }
  }

  def main(args: Array[String]): Unit = {
    val outcome = SimulationConfig.parseArgs(args.toSeq).flatMap(run)
    outcome match {
      case Right(_) => ()
      case Left(err) =>
        System.err.println(s"[cuas-simulator] ERROR: $err")
        sys.exit(1)
    }
  }
}
