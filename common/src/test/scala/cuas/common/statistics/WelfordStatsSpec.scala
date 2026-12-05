package cuas.common.statistics

import org.apache.commons.math3.stat.descriptive.DescriptiveStatistics
import org.scalatest.OptionValues
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class WelfordStatsSpec extends AnyFlatSpec with Matchers with OptionValues {

  private val eps = 1e-9

  private def assertApproxEqual(actual: WelfordStats, expected: WelfordStats, tol: Double): Unit = {
    actual.count shouldBe expected.count
    actual.runningMean shouldBe expected.runningMean +- tol
    actual.m2 shouldBe expected.m2 +- tol
    actual.min shouldBe expected.min
    actual.max shouldBe expected.max
  }

  "WelfordStats" should "return None for mean, variance, and stdDev when empty" in {
    val empty = WelfordStats.empty
    empty.isEmpty shouldBe true
    empty.nonEmpty shouldBe false
    empty.count shouldBe 0L
    empty.mean shouldBe None
    empty.variance shouldBe None
    empty.sampleVariance shouldBe None
    empty.stdDev shouldBe None
    empty.sampleStdDev shouldBe None
    empty.min shouldBe None
    empty.max shouldBe None
  }

  it should "compute exact statistics for a single observation" in {
    val single = WelfordStats.singleton(42.5)
    single.isEmpty shouldBe false
    single.count shouldBe 1L
    single.mean shouldBe Some(42.5)
    single.variance shouldBe Some(0.0)
    single.stdDev shouldBe Some(0.0)
    single.sampleVariance shouldBe None
    single.sampleStdDev shouldBe None
    single.min shouldBe Some(42.5)
    single.max shouldBe Some(42.5)
  }

  it should "satisfy monoid identity, associativity, and commutativity laws" in {
    val m = Monoid[WelfordStats]
    val a = WelfordStats.fromValues(Seq(12.5, 18.0, 22.3, 19.8))
    val b = WelfordStats.fromValues(Seq(45.2, 51.7))
    val c = WelfordStats.fromValues(Seq(105.0, 99.4, 112.6, 88.1, 101.2))

    // Left & right identity (exact)
    m.combine(m.empty, a) shouldBe a
    m.combine(a, m.empty) shouldBe a
    m.combine(m.empty, m.empty) shouldBe m.empty

    // Associativity: (a + b) + c == a + (b + c)
    val leftAssoc = m.combine(m.combine(a, b), c)
    val rightAssoc = m.combine(a, m.combine(b, c))
    assertApproxEqual(leftAssoc, rightAssoc, tol = 1e-8)

    // Commutativity: a + b == b + a
    assertApproxEqual(m.combine(a, b), m.combine(b, a), tol = 1e-8)
    assertApproxEqual(m.combine(b, c), m.combine(c, b), tol = 1e-8)

    // Combining partitions matches computing over the concatenated dataset
    val combinedAll = Monoid.combineAll(Seq(a, b, c))
    val singlePass = WelfordStats.fromValues(
      Seq(12.5, 18.0, 22.3, 19.8, 45.2, 51.7, 105.0, 99.4, 112.6, 88.1, 101.2)
    )
    assertApproxEqual(combinedAll, singlePass, tol = 1e-8)
  }

  it should "match Apache Commons Math DescriptiveStatistics on unequal distributed partitions" in {
    val partition1 = Seq(15.2, 18.7, 21.4)
    val partition2 = Seq(55.0, 62.3, 58.9, 70.1, 64.5, 61.2, 59.8)
    val partition3 = Seq(240.5, 255.0)
    val allData = partition1 ++ partition2 ++ partition3

    val commons = new DescriptiveStatistics()
    allData.foreach(commons.addValue)

    val distributed = Monoid.combineAll(
      Seq(
        WelfordStats.fromValues(partition1),
        WelfordStats.fromValues(partition2),
        WelfordStats.fromValues(partition3)
      )
    )

    distributed.count shouldBe allData.size.toLong
    distributed.mean.value shouldBe commons.getMean +- 1e-9
    distributed.variance.value shouldBe commons.getPopulationVariance +- 1e-9
    distributed.sampleVariance.value shouldBe commons.getVariance +- 1e-9
    distributed.stdDev.value shouldBe math.sqrt(commons.getPopulationVariance) +- 1e-9
    distributed.sampleStdDev.value shouldBe commons.getStandardDeviation +- 1e-9
    distributed.min shouldBe Some(commons.getMin)
    distributed.max shouldBe Some(commons.getMax)

    // Explicitly verify we did NOT average partition averages
    val naiveAvgOfAvgs = Seq(partition1, partition2, partition3)
      .map(p => p.sum / p.size)
      .sum / 3.0
    math.abs(distributed.mean.value - naiveAvgOfAvgs) should be > 10.0
  }

  it should "preserve numerical accuracy under large constant offsets where naive formulas fail" in {
    val offset = 1.0e9
    val values = Seq(offset + 4.0, offset + 7.0, offset + 13.0, offset + 16.0)
    val left = WelfordStats.fromValues(values.take(2))
    val right = WelfordStats.fromValues(values.drop(2))
    val merged = left.combine(right)

    // True mean = 1e9 + 10.0, population variance = 22.5, sample variance = 30.0
    merged.mean.value shouldBe (offset + 10.0) +- 1e-6
    merged.variance.value shouldBe 22.5 +- 1e-6
    merged.sampleVariance.value shouldBe 30.0 +- 1e-6
    merged.stdDev.value shouldBe math.sqrt(22.5) +- 1e-6
    merged.sampleStdDev.value shouldBe math.sqrt(30.0) +- 1e-6
  }

  it should "validate and filter non-finite observations safely" in {
    val base = WelfordStats.singleton(10.0)
    base.addValidated(Double.NaN).isLeft shouldBe true
    base.addValidated(Double.PositiveInfinity).isLeft shouldBe true
    base.addValidated(Double.NegativeInfinity).isLeft shouldBe true
    base.addValidated(20.0).map(_.mean) shouldBe Right(Some(15.0))

    val cleaned = WelfordStats.fromFiniteValues(
      Seq(10.0, Double.NaN, 20.0, Double.PositiveInfinity, 30.0, Double.NegativeInfinity)
    )
    cleaned.count shouldBe 3L
    cleaned.mean.value shouldBe 20.0 +- eps
  }
}
