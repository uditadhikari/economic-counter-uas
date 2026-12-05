package cuas.common.statistics

/** Numerically stable, mergeable sufficient-statistics accumulator using Welford's online
  * update and Chan's parallel combination algorithm.
  *
  * Suitable for distributed Spark aggregations without averaging partition averages.
  */
final case class WelfordStats(
  count: Long,
  runningMean: Double,
  m2: Double,
  min: Option[Double] = None,
  max: Option[Double] = None
) {

  def isEmpty: Boolean = count == 0L

  def nonEmpty: Boolean = count > 0L

  /** Arithmetic mean, or `None` when no observations have been accumulated. */
  def mean: Option[Double] =
    if (count > 0L) Some(runningMean) else None

  /** Population variance (`m2 / n`), or `None` when empty. */
  def variance: Option[Double] =
    if (count > 0L) Some(math.max(0.0, m2 / count.toDouble)) else None

  /** Unbiased sample variance (`m2 / (n - 1)`), or `None` when fewer than 2 observations exist. */
  def sampleVariance: Option[Double] =
    if (count > 1L) Some(math.max(0.0, m2 / (count - 1L).toDouble)) else None

  /** Population standard deviation (`sqrt(variance)`), or `None` when empty. */
  def stdDev: Option[Double] = variance.map(math.sqrt)

  /** Sample standard deviation (`sqrt(sampleVariance)`), or `None` when `count < 2`. */
  def sampleStdDev: Option[Double] = sampleVariance.map(math.sqrt)

  /** Incorporates a single finite observation using Welford's online update. */
  def add(value: Double): WelfordStats =
    if (count == 0L) {
      WelfordStats.singleton(value)
    } else {
      val newCount = count + 1L
      val delta = value - runningMean
      val newMean = runningMean + delta / newCount.toDouble
      val delta2 = value - newMean
      val newM2 = m2 + delta * delta2
      WelfordStats(
        count = newCount,
        runningMean = newMean,
        m2 = newM2,
        min = min.map(math.min(_, value)).orElse(Some(value)),
        max = max.map(math.max(_, value)).orElse(Some(value))
      )
    }

  /** Incorporates a single observation only if it is finite (not `NaN` or infinite). */
  def addValidated(value: Double): Either[String, WelfordStats] =
    if (value.isNaN || value.isInfinite) {
      Left(s"Cannot accumulate non-finite observation: $value")
    } else {
      Right(add(value))
    }

  /** Associative, commutative merge with another `WelfordStats` accumulator. */
  def combine(other: WelfordStats): WelfordStats =
    WelfordStats.combine(this, other)
}

object WelfordStats {

  val empty: WelfordStats = WelfordStats(
    count = 0L,
    runningMean = 0.0,
    m2 = 0.0,
    min = None,
    max = None
  )

  def singleton(value: Double): WelfordStats = WelfordStats(
    count = 1L,
    runningMean = value,
    m2 = 0.0,
    min = Some(value),
    max = Some(value)
  )

  /** Merges two `WelfordStats` accumulators via Chan's parallel variance algorithm. */
  def combine(a: WelfordStats, b: WelfordStats): WelfordStats =
    if (a.count == 0L) {
      b
    } else if (b.count == 0L) {
      a
    } else {
      val totalCount = a.count + b.count
      val n1 = a.count.toDouble
      val n2 = b.count.toDouble
      val n = totalCount.toDouble
      val delta = b.runningMean - a.runningMean
      val combinedMean = a.runningMean + delta * (n2 / n)
      val combinedM2 = a.m2 + b.m2 + delta * delta * (n1 * n2 / n)
      WelfordStats(
        count = totalCount,
        runningMean = combinedMean,
        m2 = combinedM2,
        min = combineOption(a.min, b.min)(math.min),
        max = combineOption(a.max, b.max)(math.max)
      )
    }

  def fromValues(values: IterableOnce[Double]): WelfordStats =
    values.iterator.foldLeft(empty)(_.add(_))

  def fromFiniteValues(values: IterableOnce[Double]): WelfordStats =
    values.iterator
      .filter(v => !v.isNaN && !v.isInfinite)
      .foldLeft(empty)(_.add(_))

  implicit val monoid: Monoid[WelfordStats] = new Monoid[WelfordStats] {
    override def empty: WelfordStats = WelfordStats.empty
    override def combine(x: WelfordStats, y: WelfordStats): WelfordStats =
      WelfordStats.combine(x, y)
  }

  private def combineOption(a: Option[Double], b: Option[Double])(
    f: (Double, Double) => Double
  ): Option[Double] =
    (a, b) match {
      case (Some(x), Some(y)) => Some(f(x, y))
      case (Some(x), None)    => Some(x)
      case (None, Some(y))    => Some(y)
      case (None, None)       => None
    }
}
