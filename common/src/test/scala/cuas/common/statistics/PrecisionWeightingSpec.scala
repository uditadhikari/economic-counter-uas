package cuas.common.statistics

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class PrecisionWeightingSpec extends AnyFlatSpec with Matchers {

  private val eps = 1e-9

  "PrecisionWeighting.fuse" should "reduce to arithmetic mean and variance/n for equal-variance sensors" in {
    val measurements = Seq(
      WeightedMeasurement(100.0, 4.0),
      WeightedMeasurement(106.0, 4.0),
      WeightedMeasurement(103.0, 4.0),
      WeightedMeasurement(107.0, 4.0)
    )

    val result = PrecisionWeighting.fuse(measurements)
    result.isRight shouldBe true
    val est = result.toOption.get

    est.mean shouldBe 104.0 +- eps
    est.variance shouldBe 1.0 +- eps
    est.stdDev shouldBe 1.0 +- eps
    est.totalPrecision shouldBe 1.0 +- eps
    est.sampleCount shouldBe 4
  }

  it should "weight higher-precision sensors more heavily and strictly reduce variance" in {
    // High-precision radar (var = 1.0, tau = 1.0) vs noisy acoustic (var = 25.0, tau = 0.04)
    val radar = WeightedMeasurement(50.0, 1.0)
    val acoustic = WeightedMeasurement(76.0, 25.0)

    val result = PrecisionWeighting.fuse(Seq(radar, acoustic))
    result.isRight shouldBe true
    val est = result.toOption.get

    val expectedTau = 1.0 + 0.04
    val expectedMean = (1.0 * 50.0 + 0.04 * 76.0) / expectedTau
    val expectedVar = 1.0 / expectedTau

    est.totalPrecision shouldBe expectedTau +- eps
    est.mean shouldBe expectedMean +- eps
    est.variance shouldBe expectedVar +- eps
    est.stdDev shouldBe math.sqrt(expectedVar) +- eps
    est.sampleCount shouldBe 2

    // Combined estimate must be much closer to radar and strictly tighter than the best single sensor
    math.abs(est.mean - radar.value) should be < math.abs(est.mean - acoustic.value)
    est.variance should be < math.min(radar.variance, acoustic.variance)
  }

  it should "return the measurement itself for a single valid observation" in {
    val m = WeightedMeasurement.fromStdDev(123.4, 2.5).toOption.get
    val est = PrecisionWeighting.fuse(Seq(m)).toOption.get

    est.mean shouldBe 123.4 +- eps
    est.variance shouldBe 6.25 +- eps
    est.stdDev shouldBe 2.5 +- eps
    est.sampleCount shouldBe 1
  }

  it should "reject empty sequences and non-positive or non-finite values/variances" in {
    PrecisionWeighting.fuse(Seq.empty).isLeft shouldBe true
    PrecisionWeighting.fuse(Seq(WeightedMeasurement(10.0, 0.0))).isLeft shouldBe true
    PrecisionWeighting.fuse(Seq(WeightedMeasurement(10.0, -4.0))).isLeft shouldBe true
    PrecisionWeighting.fuse(Seq(WeightedMeasurement(Double.NaN, 1.0))).isLeft shouldBe true
    PrecisionWeighting.fuse(Seq(WeightedMeasurement(10.0, Double.PositiveInfinity))).isLeft shouldBe true
    PrecisionWeighting.fuse(Seq(WeightedMeasurement(Double.PositiveInfinity, 1.0))).isLeft shouldBe true

    WeightedMeasurement.create(10.0, -1.0).isLeft shouldBe true
    WeightedMeasurement.fromStdDev(10.0, 0.0).isLeft shouldBe true
    WeightedMeasurement.fromStdDev(10.0, -2.0).isLeft shouldBe true
  }

  "PrecisionWeighting.fuseValid and fuseOptional" should "skip missing or invalid readings cleanly" in {
    val valid1 = WeightedMeasurement(20.0, 2.0)
    val invalid = WeightedMeasurement(999.0, -5.0)
    val valid2 = WeightedMeasurement(26.0, 2.0)

    val est = PrecisionWeighting.fuseValid(Seq(valid1, invalid, valid2)).get
    est.mean shouldBe 23.0 +- eps
    est.variance shouldBe 1.0 +- eps
    est.sampleCount shouldBe 2

    PrecisionWeighting.fuseValid(Seq(invalid, WeightedMeasurement(1.0, 0.0))) shouldBe None

    val optionalEst = PrecisionWeighting.fuseOptional(Seq(Some(valid1), None, Some(valid2), None)).get
    optionalEst.mean shouldBe 23.0 +- eps
    optionalEst.sampleCount shouldBe 2

    PrecisionWeighting.fuseOptional(Seq(None, None)) shouldBe None
  }

  "PrecisionAccumulator" should "satisfy monoid laws and match direct PrecisionWeighting.fuse" in {
    val m = Monoid[PrecisionAccumulator]
    val a = PrecisionAccumulator.fromMeasurement(WeightedMeasurement(30.0, 2.0)).toOption.get
    val b = PrecisionAccumulator.fromMeasurement(WeightedMeasurement(35.0, 4.0)).toOption.get
    val c = PrecisionAccumulator.fromMeasurement(WeightedMeasurement(28.0, 8.0)).toOption.get

    // Identity
    m.combine(m.empty, a) shouldBe a
    m.combine(a, m.empty) shouldBe a
    m.empty.toEstimate shouldBe None

    // Associativity & commutativity
    val left = m.combine(m.combine(a, b), c).toEstimate.get
    val right = m.combine(a, m.combine(b, c)).toEstimate.get
    val swapped = m.combine(c, m.combine(b, a)).toEstimate.get

    left.mean shouldBe right.mean +- eps
    left.variance shouldBe right.variance +- eps
    left.mean shouldBe swapped.mean +- eps
    left.variance shouldBe swapped.variance +- eps

    // Matches direct fuse
    val direct = PrecisionWeighting.fuse(
      Seq(
        WeightedMeasurement(30.0, 2.0),
        WeightedMeasurement(35.0, 4.0),
        WeightedMeasurement(28.0, 8.0)
      )
    ).toOption.get

    left.mean shouldBe direct.mean +- eps
    left.variance shouldBe direct.variance +- eps
    left.totalPrecision shouldBe direct.totalPrecision +- eps
    left.sampleCount shouldBe direct.sampleCount
  }

  "PrecisionWeighting.weatherAdjustedVariance" should "scale positive variance by factors >= 1.0" in {
    PrecisionWeighting.weatherAdjustedVariance(4.0, 1.0) shouldBe Right(4.0)
    PrecisionWeighting.weatherAdjustedVariance(4.0, 2.5) shouldBe Right(10.0)
    PrecisionWeighting.weatherAdjustedVariance(0.0, 2.0).isLeft shouldBe true
    PrecisionWeighting.weatherAdjustedVariance(-1.0, 2.0).isLeft shouldBe true
    PrecisionWeighting.weatherAdjustedVariance(4.0, 0.5).isLeft shouldBe true
    PrecisionWeighting.weatherAdjustedVariance(4.0, Double.NaN).isLeft shouldBe true
  }
}
