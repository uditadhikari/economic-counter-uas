package cuas.common.statistics

/** Algebraic monoid typeclass for associative distributed aggregations.
  *
  * Implementations must satisfy:
  *   - Left identity:  `combine(empty, x) == x`
  *   - Right identity: `combine(x, empty) == x`
  *   - Associativity:  `combine(combine(x, y), z) == combine(x, combine(y, z))`
  */
trait Monoid[A] {
  def empty: A
  def combine(x: A, y: A): A
}

object Monoid {
  def apply[A](implicit instance: Monoid[A]): Monoid[A] = instance

  def combineAll[A](xs: IterableOnce[A])(implicit m: Monoid[A]): A =
    xs.iterator.foldLeft(m.empty)(m.combine)
}
