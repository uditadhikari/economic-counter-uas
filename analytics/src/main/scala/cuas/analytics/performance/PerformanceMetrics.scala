package cuas.analytics.performance

/** Latency percentile summary computed over micro-batch or end-to-end latency samples (ms). */
final case class LatencySummary(
  count: Long,
  meanMs: Double,
  minMs: Double,
  p50Ms: Double,
  p95Ms: Double,
  p99Ms: Double,
  maxMs: Double
)

/** Input slice representing a single Silver data-quality batch record for Gold rollup. */
final case class DataQualitySlice(
  streamName: String,
  totalRecords: Long,
  validRecords: Long,
  quarantinedRecords: Long,
  duplicateRecords: Long,
  missingObservationCount: Long,
  lateArrivalCount: Long,
  avgIngestionLagSec: Double
)

/** Rolled-up Gold data-quality summary. */
final case class DataQualityRollup(
  streamName: String,
  totalRecords: Long,
  validRecords: Long,
  quarantinedRecords: Long,
  duplicateRecords: Long,
  missingObservationCount: Long,
  lateArrivalCount: Long,
  validRate: Double,
  quarantineRate: Double,
  duplicateRate: Double,
  missingObservationRate: Double,
  lateArrivalRate: Double,
  avgIngestionLagSec: Double
)

/** Pure throughput, latency percentile, and data-quality aggregation utilities. */
object PerformanceMetrics {

  /** Compute throughput in events per second given event count and processing duration in milliseconds. */
  def throughputEventsPerSec(eventCount: Long, durationMs: Long): Double =
    if (eventCount <= 0L) 0.0
    else {
      val safeDurationSec = math.max(durationMs.toDouble, 1.0) / 1000.0
      eventCount.toDouble / safeDurationSec
    }

  /** Compute percentile `p` in `[0.0, 100.0]` using linear interpolation over sorted finite samples. */
  def percentile(samples: Seq[Double], p: Double): Option[Double] = {
    val finite = samples.filter(v => !v.isNaN && !v.isInfinite).sorted.toVector
    if (finite.isEmpty) None
    else {
      val clampedP = math.max(0.0, math.min(100.0, p))
      if (finite.size == 1) Some(finite.head)
      else {
        val rank = (clampedP / 100.0) * (finite.size - 1).toDouble
        val lowerIdx = math.floor(rank).toInt
        val upperIdx = math.ceil(rank).toInt
        if (lowerIdx == upperIdx) Some(finite(lowerIdx))
        else {
          val weight = rank - lowerIdx.toDouble
          Some(finite(lowerIdx) + weight * (finite(upperIdx) - finite(lowerIdx)))
        }
      }
    }
  }

  /** Summarize finite latency samples in milliseconds (mean, min, p50, p95, p99, max). */
  def summarizeLatencies(latenciesMs: Seq[Double]): LatencySummary = {
    val finite = latenciesMs.filter(v => !v.isNaN && !v.isInfinite).sorted.toVector
    if (finite.isEmpty) {
      LatencySummary(0L, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)
    } else {
      val mean = finite.sum / finite.size.toDouble
      LatencySummary(
        count = finite.size.toLong,
        meanMs = mean,
        minMs = finite.head,
        p50Ms = percentile(finite, 50.0).getOrElse(0.0),
        p95Ms = percentile(finite, 95.0).getOrElse(0.0),
        p99Ms = percentile(finite, 99.0).getOrElse(0.0),
        maxMs = finite.last
      )
    }
  }

  /** Roll up multiple `DataQualitySlice` entries (for a single stream or `"ALL"` streams). */
  def rollupQuality(streamName: String, slices: Seq[DataQualitySlice]): DataQualityRollup = {
    val total = slices.map(_.totalRecords).sum
    val valid = slices.map(_.validRecords).sum
    val quarantined = slices.map(_.quarantinedRecords).sum
    val dupes = slices.map(_.duplicateRecords).sum
    val missing = slices.map(_.missingObservationCount).sum
    val late = slices.map(_.lateArrivalCount).sum

    val weightedLag = slices.map(s => s.avgIngestionLagSec * s.validRecords.toDouble).sum
    val avgLag = if (valid > 0L) weightedLag / valid.toDouble else 0.0

    val safeTotal = if (total > 0L) total.toDouble else 1.0
    val safeValid = if (valid > 0L) valid.toDouble else 1.0

    DataQualityRollup(
      streamName = streamName,
      totalRecords = total,
      validRecords = valid,
      quarantinedRecords = quarantined,
      duplicateRecords = dupes,
      missingObservationCount = missing,
      lateArrivalCount = late,
      validRate = if (total > 0L) valid.toDouble / safeTotal else 0.0,
      quarantineRate = if (total > 0L) quarantined.toDouble / safeTotal else 0.0,
      duplicateRate = if (valid > 0L) dupes.toDouble / safeValid else 0.0,
      missingObservationRate = if (valid > 0L) missing.toDouble / safeValid else 0.0,
      lateArrivalRate = if (valid > 0L) late.toDouble / safeValid else 0.0,
      avgIngestionLagSec = avgLag
    )
  }
}
