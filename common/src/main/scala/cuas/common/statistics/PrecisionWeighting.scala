package cuas.common.statistics

/** A scalar sensor observation paired with its measurement variance (`sigma^2 > 0`). */
final case class WeightedMeasurement(value: Double, variance: Double) {

  def isValid: Boolean =
    !value.isNaN && !value.isInfinite &&
      !variance.isNaN && !variance.isInfinite &&
      variance > 0.0

  /** Inverse-variance precision (`tau = 1 / sigma^2`). */
  def precision: Either[String, Double] =
    if (!isValid) {
      Left(s"Invalid weighted measurement: value=$value, variance=$variance")
    } else {
      val tau = 1.0 / variance
      if (tau.isInfinite || tau.isNaN || tau <= 0.0) {
        Left(s"Precision overflow/underflow for variance=$variance")
      } else {
        Right(tau)
      }
    }
}

object WeightedMeasurement {

  def create(value: Double, variance: Double): Either[String, WeightedMeasurement] = {
    val candidate = WeightedMeasurement(value, variance)
    candidate.precision.map(_ => candidate)
  }

  def fromStdDev(value: Double, stdDev: Double): Either[String, WeightedMeasurement] =
    if (stdDev.isNaN || stdDev.isInfinite || stdDev <= 0.0) {
      Left(s"Standard deviation must be finite and positive, got: $stdDev")
    } else {
      create(value, stdDev * stdDev)
    }
}

/** Combined scalar estimate produced by inverse-variance precision weighting. */
final case class PrecisionWeightedEstimate(
  mean: Double,
  variance: Double,
  stdDev: Double,
  totalPrecision: Double,
  sampleCount: Int
)

/** Mergeable monoid accumulator for distributed inverse-variance precision weighting. */
final case class PrecisionAccumulator(
  weightedSum: Double,
  totalPrecision: Double,
  count: Int
) {

  def isEmpty: Boolean = count == 0

  def combine(other: PrecisionAccumulator): PrecisionAccumulator =
    PrecisionAccumulator.combine(this, other)

  def toEstimate: Option[PrecisionWeightedEstimate] =
    if (count <= 0 || totalPrecision <= 0.0 || totalPrecision.isNaN || totalPrecision.isInfinite) {
      None
    } else {
      val combinedMean = weightedSum / totalPrecision
      val combinedVariance = 1.0 / totalPrecision
      if (combinedMean.isNaN || combinedMean.isInfinite || combinedVariance.isNaN || combinedVariance.isInfinite) {
        None
      } else {
        Some(
          PrecisionWeightedEstimate(
            mean = combinedMean,
            variance = combinedVariance,
            stdDev = math.sqrt(combinedVariance),
            totalPrecision = totalPrecision,
            sampleCount = count
          )
        )
      }
    }
}

object PrecisionAccumulator {

  val empty: PrecisionAccumulator = PrecisionAccumulator(0.0, 0.0, 0)

  def fromMeasurement(m: WeightedMeasurement): Either[String, PrecisionAccumulator] =
    m.precision.map(tau => PrecisionAccumulator(tau * m.value, tau, 1))

  def combine(a: PrecisionAccumulator, b: PrecisionAccumulator): PrecisionAccumulator =
    if (a.count == 0) {
      b
    } else if (b.count == 0) {
      a
    } else {
      PrecisionAccumulator(
        weightedSum = a.weightedSum + b.weightedSum,
        totalPrecision = a.totalPrecision + b.totalPrecision,
        count = a.count + b.count
      )
    }

  implicit val monoid: Monoid[PrecisionAccumulator] = new Monoid[PrecisionAccumulator] {
    override def empty: PrecisionAccumulator = PrecisionAccumulator.empty
    override def combine(x: PrecisionAccumulator, y: PrecisionAccumulator): PrecisionAccumulator =
      PrecisionAccumulator.combine(x, y)
  }
}

/** Pure inverse-variance precision-weighting functions for multi-sensor fusion of shared scalars.
  *
  * Given independent unbiased measurements `x_i` with variances `sigma_i^2`:
  *   - `tau_i = 1 / sigma_i^2`
  *   - `tau_combined = sum(tau_i)`
  *   - `mu_combined = sum(tau_i * x_i) / tau_combined`
  *   - `sigma_combined^2 = 1 / tau_combined`
  */
object PrecisionWeighting {

  /** Strictly fuses all measurements, failing with `Left` if empty or any observation is invalid. */
  def fuse(measurements: Seq[WeightedMeasurement]): Either[String, PrecisionWeightedEstimate] =
    if (measurements.isEmpty) {
      Left("Cannot fuse an empty sequence of weighted measurements")
    } else {
      val accumulated: Either[String, PrecisionAccumulator] =
        measurements.foldLeft[Either[String, PrecisionAccumulator]](Right(PrecisionAccumulator.empty)) {
          (accEither, measurement) =>
            for {
              acc <- accEither
              single <- PrecisionAccumulator.fromMeasurement(measurement)
            } yield acc.combine(single)
        }

      accumulated.flatMap(
        _.toEstimate.toRight("Precision-weighted fusion produced a non-finite estimate")
      )
    }

  /** Filters out invalid measurements and fuses remaining valid observations, or `None` if none exist. */
  def fuseValid(measurements: Seq[WeightedMeasurement]): Option[PrecisionWeightedEstimate] = {
    val validAccumulators = measurements.flatMap(m => PrecisionAccumulator.fromMeasurement(m).toOption)
    if (validAccumulators.isEmpty) {
      None
    } else {
      Monoid.combineAll(validAccumulators).toEstimate
    }
  }

  /** Safely fuses optional sensor observations, ignoring missing (`None`) or invalid measurements. */
  def fuseOptional(measurements: Seq[Option[WeightedMeasurement]]): Option[PrecisionWeightedEstimate] =
    fuseValid(measurements.flatten)

  /** Scales a baseline sensor variance by a weather degradation factor (`>= 1.0`). */
  def weatherAdjustedVariance(
    baseVariance: Double,
    weatherPenaltyFactor: Double
  ): Either[String, Double] =
    if (baseVariance.isNaN || baseVariance.isInfinite || baseVariance <= 0.0) {
      Left(s"Base variance must be finite and positive, got: $baseVariance")
    } else if (weatherPenaltyFactor.isNaN || weatherPenaltyFactor.isInfinite || weatherPenaltyFactor < 1.0) {
      Left(s"Weather penalty factor must be finite and >= 1.0, got: $weatherPenaltyFactor")
    } else {
      val adjusted = baseVariance * weatherPenaltyFactor
      if (adjusted.isInfinite || adjusted.isNaN) {
        Left(s"Adjusted variance overflowed for base=$baseVariance, factor=$weatherPenaltyFactor")
      } else {
        Right(adjusted)
      }
    }
}
