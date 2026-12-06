package cuas.analytics.statistical

import cuas.common.models.FlightPhase
import cuas.common.statistics.{Monoid, WelfordStats}

/** Pure summary derived from a merged `WelfordStats` monoid accumulator. */
final case class MetricSummary(
  count: Long,
  mean: Option[Double],
  variance: Option[Double],
  sampleVariance: Option[Double],
  stdDev: Option[Double],
  min: Option[Double],
  max: Option[Double],
  precision: Option[Double]
)

/** Monoid-based distributed aggregation helpers over `cuas.common.statistics.WelfordStats`. */
object DistributedWelford {

  def mergePartitions(partitions: IterableOnce[WelfordStats]): WelfordStats =
    Monoid.combineAll(partitions)

  def summarize(stats: WelfordStats): MetricSummary = {
    val v = stats.variance
    val prec = v.filter(_ > 1e-12).map(1.0 / _)
    MetricSummary(
      count = stats.count,
      mean = stats.mean,
      variance = v,
      sampleVariance = stats.sampleVariance,
      stdDev = stats.stdDev,
      min = stats.min,
      max = stats.max,
      precision = prec
    )
  }

  def dropoutRate(totalObservations: Long, missingObservations: Long): Double =
    if (totalObservations <= 0L) 0.0
    else math.max(0.0, math.min(1.0, missingObservations.toDouble / totalObservations.toDouble))
}

/** Spatial-temporal snapshot of an active track used for swarm cluster detection. */
final case class TrackSpatialPoint(
  trackId: String,
  eventTimeEpochMs: Long,
  rangeMeters: Double,
  azimuthDeg: Double,
  altitudeMeters: Double
)

/** Swarm clustering summary for a window of active tracks. */
final case class SwarmClusterSummary(
  clusterSizeByTrack: Map[String, Int],
  swarmTrackCount: Int,
  swarmClusterCount: Int
)

/** Pure, deterministic flight-phase transition and spatial-temporal swarm clustering detector. */
object TrackPhaseDetector {

  /** Infer current `FlightPhase` from observed track kinematics and optional previous phase/altitude. */
  def detectPhase(
    parentTrackId: Option[String],
    speedMps: Option[Double],
    altitudeMeters: Option[Double],
    rangeMeters: Option[Double],
    radialVelocityMps: Option[Double],
    previousPhase: Option[FlightPhase],
    previousAltitudeMeters: Option[Double]
  ): FlightPhase = {
    val speed = speedMps.getOrElse(0.0)
    val alt = altitudeMeters.getOrElse(0.0)
    val range = rangeMeters.getOrElse(0.0)
    val radial = radialVelocityMps.getOrElse(0.0)
    val altDrop = previousAltitudeMeters.map(_ - alt).getOrElse(0.0)

    if (parentTrackId.isDefined || (speed >= 165.0 && radial <= -80.0)) {
      FlightPhase.InboundMissile
    } else if (alt >= 1800.0 && range >= 6000.0) {
      FlightPhase.StandoffOrbit
    } else if (
      (speed >= 55.0 && (radial <= -25.0 || altDrop >= 15.0)) ||
      (previousPhase.contains(FlightPhase.Loiter) && speed >= 52.0 && altDrop >= 8.0) ||
      (previousPhase.contains(FlightPhase.TerminalDive) && speed >= 45.0)
    ) {
      FlightPhase.TerminalDive
    } else if (
      speed >= 12.0 && speed <= 48.0 &&
      math.abs(radial) <= 12.0 &&
      alt >= 80.0 && alt <= 1200.0
    ) {
      FlightPhase.Loiter
    } else {
      previousPhase match {
        case Some(FlightPhase.InboundMissile) => FlightPhase.InboundMissile
        case Some(FlightPhase.StandoffOrbit) if alt >= 1500.0 => FlightPhase.StandoffOrbit
        case _ => FlightPhase.Transit
      }
    }
  }

  /** Detect spatial-temporal swarm clusters among concurrent tracks using spatial proximity
    * (connected components within range/azimuth/altitude thresholds).
    */
  def detectSwarms(
    points: Seq[TrackSpatialPoint],
    maxRangeDeltaMeters: Double = 350.0,
    maxAzimuthDeltaDeg: Double = 15.0,
    maxAltitudeDeltaMeters: Double = 120.0,
    maxTimeDeltaMs: Long = 15000L,
    minSwarmSize: Int = 4
  ): SwarmClusterSummary = {
    // Keep latest spatial snapshot per track within the window
    val latestByTrack: Vector[TrackSpatialPoint] = points
      .groupBy(_.trackId)
      .values
      .map(_.maxBy(_.eventTimeEpochMs))
      .toVector

    if (latestByTrack.isEmpty) {
      SwarmClusterSummary(Map.empty, 0, 0)
    } else {
      val n = latestByTrack.length
      val visited = Array.fill(n)(false)
      val clusterSizes = scala.collection.mutable.Map.empty[String, Int]
      var swarmClusters = 0
      var swarmTracks = 0

      def angularDiff(a: Double, b: Double): Double = {
        val raw = math.abs(a - b) % 360.0
        if (raw > 180.0) 360.0 - raw else raw
      }

      def isNeighbor(a: TrackSpatialPoint, b: TrackSpatialPoint): Boolean =
        math.abs(a.eventTimeEpochMs - b.eventTimeEpochMs) <= maxTimeDeltaMs &&
          math.abs(a.rangeMeters - b.rangeMeters) <= maxRangeDeltaMeters &&
          angularDiff(a.azimuthDeg, b.azimuthDeg) <= maxAzimuthDeltaDeg &&
          math.abs(a.altitudeMeters - b.altitudeMeters) <= maxAltitudeDeltaMeters

      var i = 0
      while (i < n) {
        if (!visited(i)) {
          val queue = scala.collection.mutable.Queue[Int](i)
          visited(i) = true
          val component = Vector.newBuilder[TrackSpatialPoint]
          while (queue.nonEmpty) {
            val curr = queue.dequeue()
            component += latestByTrack(curr)
            var j = 0
            while (j < n) {
              if (!visited(j) && isNeighbor(latestByTrack(curr), latestByTrack(j))) {
                visited(j) = true
                queue.enqueue(j)
              }
              j += 1
            }
          }
          val members = component.result()
          val size = members.size
          members.foreach(m => clusterSizes.update(m.trackId, size))
          if (size >= minSwarmSize) {
            swarmClusters += 1
            swarmTracks += size
          }
        }
        i += 1
      }

      SwarmClusterSummary(
        clusterSizeByTrack = clusterSizes.toMap,
        swarmTrackCount = swarmTracks,
        swarmClusterCount = swarmClusters
      )
    }
  }
}
