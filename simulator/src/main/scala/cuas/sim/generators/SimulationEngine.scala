package cuas.sim.generators

import cuas.common.models.{CuasEvent, GroundTruthRecord}
import cuas.sim.config.SimulationConfig
import cuas.sim.distributions.SeededRng

import java.time.Instant
import scala.collection.mutable

/** Summary counts produced by a completed simulation run. */
final case class SimulationSummary(
  seed: Long,
  scenarioId: String,
  totalTracks: Int,
  spawnedChildMissiles: Int,
  swarmTracks: Int,
  totalEvents: Long,
  countsByTopic: Map[String, Long]
)

/** In-memory simulation result for unit tests and small smoke inspections. */
final case class SimulationResult(
  events: Vector[CuasEvent],
  groundTruth: Vector[GroundTruthRecord],
  summary: SimulationSummary
)

/** Reproducible chronological C-UAS event stream generator.
  *
  * Streams events in monotonic `eventTime` order with `O(activeTracks)` memory so
  * benchmarks can scale to 1M+ events across 2,500+ tracks without excessive heap usage.
  */
object SimulationEngine {

  private def stepToInstant(startTime: Instant, step: Int, tickIntervalSec: Double): Instant =
    startTime.plusMillis(math.round(step * tickIntervalSec * 1000.0))

  /** Stream all simulated events and isolated ground-truth records through callbacks. */
  def stream(config: SimulationConfig)(
    onEvent: CuasEvent => Unit,
    onGroundTruth: GroundTruthRecord => Unit
  ): Either[String, SimulationSummary] = {
    config.validate.map { validConfig =>
      val rng = new SeededRng(validConfig.seed)
      val rootSchedules = TrackLifecycle.planRootTracks(validConfig, rng)

      val topicCounts = mutable.Map.empty[String, Long].withDefaultValue(0L)
      var totalEvents = 0L
      var totalTracks = 0
      var childMissileCount = 0
      var swarmTrackCount = 0
      var childSeq = 0

      def emitEvent(evt: CuasEvent): Unit = {
        onEvent(evt)
        topicCounts.update(evt.kafkaTopic, topicCounts(evt.kafkaTopic) + 1L)
        totalEvents += 1L
      }

      def emitGroundTruth(gt: GroundTruthRecord): Unit = {
        onGroundTruth(gt)
        totalTracks += 1
        if (gt.parentTrackId.isDefined) childMissileCount += 1
        if (gt.swarmGroupId.isDefined) swarmTrackCount += 1
      }

      var nextScheduleIdx = 0
      var active = Vector.empty[ActiveTrack]
      var step = 0
      var resourceSnapshotIdx = 0
      val resourceStepInterval =
        math.max(1, math.round(validConfig.resourcePublishIntervalSec / validConfig.tickIntervalSec).toInt)

      while (nextScheduleIdx < rootSchedules.length || active.nonEmpty) {
        val currentTime = stepToInstant(validConfig.startTime, step, validConfig.tickIntervalSec)

        // Activate root tracks scheduled for this step
        val newlyActivated = Vector.newBuilder[ActiveTrack]
        while (nextScheduleIdx < rootSchedules.length && rootSchedules(nextScheduleIdx).spawnStep <= step) {
          val sched = rootSchedules(nextScheduleIdx)
          emitGroundTruth(sched.toGroundTruth(validConfig.scenarioId, validConfig.seed))
          newlyActivated += TrackLifecycle.activate(sched)
          nextScheduleIdx += 1
        }
        val currentActive = active ++ newlyActivated.result()

        // Emit periodic defense resource inventory snapshots
        if (step % resourceStepInterval == 0) {
          val resourceEvents = ResourceGenerator.generateSnapshot(currentTime, resourceSnapshotIdx, rng)
          resourceEvents.foreach(emitEvent)
          resourceSnapshotIdx += 1
        }

        // Advance each active track and emit multi-sensor telemetry
        val nextActiveBuilder = Vector.newBuilder[ActiveTrack]
        val spawnedChildren = Vector.newBuilder[ActiveTrack]

        currentActive.foreach { trk =>
          val (tickState, advanced) = TrackLifecycle.stepTrack(trk, currentTime, validConfig.tickIntervalSec, rng)
          val sensorEvents = SensorObservationGenerator.generateAll(tickState, validConfig.weatherRegime, rng)
          sensorEvents.foreach(emitEvent)

          // Handle standoff strike carrier -> child missile radar track split
          trk.schedule.splitAtTick match {
            case Some(splitTick) if trk.tickIndex == splitTick && trk.schedule.numChildMissiles > 0 =>
              var c = 0
              while (c < trk.schedule.numChildMissiles) {
                childSeq += 1
                val childId = f"trk-msl-$childSeq%05d"
                val missileTicks = math.max(8, math.min(validConfig.ticksPerTrack, 18))
                val childSched = TrackLifecycle.spawnChildMissile(
                  childTrackId = childId,
                  parent = advanced,
                  spawnStep = step + 1,
                  spawnTime = stepToInstant(validConfig.startTime, step + 1, validConfig.tickIntervalSec),
                  missileTicks = missileTicks,
                  rng = rng
                )
                emitGroundTruth(childSched.toGroundTruth(validConfig.scenarioId, validConfig.seed))
                spawnedChildren += TrackLifecycle.activate(childSched)
                c += 1
              }
            case _ => ()
          }

          if (!advanced.isFinished) {
            nextActiveBuilder += advanced
          }
        }

        active = nextActiveBuilder.result() ++ spawnedChildren.result()
        step += 1
      }

      SimulationSummary(
        seed = validConfig.seed,
        scenarioId = validConfig.scenarioId,
        totalTracks = totalTracks,
        spawnedChildMissiles = childMissileCount,
        swarmTracks = swarmTrackCount,
        totalEvents = totalEvents,
        countsByTopic = topicCounts.toMap
      )
    }
  }

  /** Materialize a simulation run in memory (convenient for tests and small runs). */
  def generate(config: SimulationConfig): Either[String, SimulationResult] = {
    val eventsBuilder = Vector.newBuilder[CuasEvent]
    val gtBuilder = Vector.newBuilder[GroundTruthRecord]
    stream(config)(
      onEvent = evt => eventsBuilder += evt,
      onGroundTruth = gt => gtBuilder += gt
    ).map { summary =>
      SimulationResult(
        events = eventsBuilder.result(),
        groundTruth = gtBuilder.result(),
        summary = summary
      )
    }
  }
}
