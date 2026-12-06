package cuas.sim.distributions

import org.apache.commons.math3.distribution.{BetaDistribution, PoissonDistribution}
import org.apache.commons.math3.random.MersenneTwister

/** Deterministic seeded random number generator backed by Apache Commons Math `MersenneTwister`.
  *
  * All statistical sampling and identifier generation flows through this wrapper so identical
  * seeds yield bit-for-bit reproducible simulation runs.
  */
final class SeededRng(val seed: Long) {
  private val mt: MersenneTwister = new MersenneTwister(seed)
  private var eventSeqCounter: Long = 0L

  def nextDouble(): Double = mt.nextDouble()

  def nextInt(bound: Int): Int = {
    require(bound > 0, s"bound must be positive, got $bound")
    mt.nextInt(bound)
  }

  def nextUniform(min: Double, max: Double): Double = {
    require(min <= max, s"min ($min) must be <= max ($max)")
    if (min == max) min else min + nextDouble() * (max - min)
  }

  def nextGaussian(mean: Double, stdDev: Double): Double = {
    require(stdDev >= 0.0, s"stdDev must be >= 0, got $stdDev")
    if (stdDev == 0.0) mean else mean + mt.nextGaussian() * stdDev
  }

  /** Truncated Gaussian via bounded rejection sampling with safe clamp fallback. */
  def nextTruncatedGaussian(mean: Double, stdDev: Double, min: Double, max: Double): Double = {
    require(min <= max, s"min ($min) must be <= max ($max)")
    require(stdDev >= 0.0, s"stdDev must be >= 0, got $stdDev")
    if (min == max) min
    else if (stdDev == 0.0) math.max(min, math.min(max, mean))
    else {
      var attempt = 0
      var sample = mean
      var accepted = false
      while (!accepted && attempt < 32) {
        sample = nextGaussian(mean, stdDev)
        if (sample >= min && sample <= max) accepted = true
        attempt += 1
      }
      if (accepted) sample else math.max(min, math.min(max, sample))
    }
  }

  /** Log-Normal draw `exp(muLog + sigmaLog * Z)` where `Z ~ N(0, 1)`. */
  def nextLogNormal(muLog: Double, sigmaLog: Double): Double = {
    require(sigmaLog >= 0.0, s"sigmaLog must be >= 0, got $sigmaLog")
    math.exp(nextGaussian(muLog, sigmaLog))
  }

  /** Bernoulli draw returning `true` with probability `p` clamped to `[0, 1]`. */
  def nextBernoulli(p: Double): Boolean = {
    val clamped = math.max(0.0, math.min(1.0, p))
    if (clamped <= 0.0) false
    else if (clamped >= 1.0) true
    else nextDouble() < clamped
  }

  /** Poisson draw with mean `lambda > 0`. */
  def nextPoisson(lambda: Double): Int = {
    require(lambda > 0.0, s"lambda must be > 0, got $lambda")
    val dist = new PoissonDistribution(
      mt,
      lambda,
      PoissonDistribution.DEFAULT_EPSILON,
      PoissonDistribution.DEFAULT_MAX_ITERATIONS
    )
    dist.sample()
  }

  /** Poisson draw truncated/clamped to `[minVal, maxVal]` (e.g., swarm sizes 5..25). */
  def nextBoundedPoisson(lambda: Double, minVal: Int, maxVal: Int): Int = {
    require(minVal <= maxVal, s"minVal ($minVal) must be <= maxVal ($maxVal)")
    var attempt = 0
    var sample = minVal
    var accepted = false
    while (!accepted && attempt < 24) {
      sample = nextPoisson(lambda)
      if (sample >= minVal && sample <= maxVal) accepted = true
      attempt += 1
    }
    if (accepted) sample else math.max(minVal, math.min(maxVal, sample))
  }

  /** Exponential inter-arrival time with rate `lambda > 0`. */
  def nextExponential(rate: Double): Double = {
    require(rate > 0.0, s"rate must be > 0, got $rate")
    val u = math.max(1e-12, 1.0 - nextDouble())
    -math.log(u) / rate
  }

  /** Beta draw in `[0.0, 1.0]` with positive shape parameters `alpha`, `beta`. */
  def nextBeta(alpha: Double, beta: Double): Double = {
    require(alpha > 0.0 && beta > 0.0, s"alpha ($alpha) and beta ($beta) must be > 0")
    val dist = new BetaDistribution(mt, alpha, beta, BetaDistribution.DEFAULT_INVERSE_ABSOLUTE_ACCURACY)
    math.max(0.0, math.min(1.0, dist.sample()))
  }

  /** Categorical draw from a non-empty vector of `(value, weight)` pairs. */
  def nextCategorical[A](weighted: Vector[(A, Double)]): A = {
    require(weighted.nonEmpty, "weighted choices must be non-empty")
    val totalWeight = weighted.map(_._2).sum
    require(totalWeight > 0.0, s"total categorical weight must be > 0, got $totalWeight")
    val threshold = nextDouble() * totalWeight
    var cumulative = 0.0
    var idx = 0
    while (idx < weighted.length - 1) {
      cumulative += weighted(idx)._2
      if (threshold < cumulative) return weighted(idx)._1
      idx += 1
    }
    weighted.last._1
  }

  /** Deterministic event identifier derived from seed and monotonic counter. */
  def nextEventId(prefix: String): String = {
    eventSeqCounter += 1L
    f"$prefix-s$seed-$eventSeqCounter%09d"
  }
}
