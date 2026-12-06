package cuas.analytics.economics

import cuas.common.models.Countermeasure

/** Immutable per-policy running simulation state tracked inside Gold without Kafka feedback loops. */
final case class PolicyRunState(
  policy: EngagementPolicy,
  effectors: Vector[EffectorState],
  totalEngagements: Long = 0L,
  engagedCount: Long = 0L,
  unengagedCount: Long = 0L,
  cumulativeShotCostUsd: Double = 0.0,
  cumulativeResidualRiskUsd: Double = 0.0,
  cumulativeExpectedLossUsd: Double = 0.0,
  pKillSum: Double = 0.0,
  effectorCounts: Map[Countermeasure, Long] = Map.empty
) {
  def step(ctx: ThreatEngagementContext): (EngagementDecision, PolicyRunState) = {
    val (decision, nextEffectors) = ExpectedLossOptimizer.evaluate(policy, ctx, effectors)
    val nextCounts = decision.chosenCountermeasure match {
      case Some(cm) => effectorCounts.updated(cm, effectorCounts.getOrElse(cm, 0L) + 1L)
      case None     => effectorCounts
    }
    val nextState = copy(
      effectors = nextEffectors,
      totalEngagements = totalEngagements + 1L,
      engagedCount = engagedCount + (if (decision.noEligibleEffector) 0L else 1L),
      unengagedCount = unengagedCount + (if (decision.noEligibleEffector) 1L else 0L),
      cumulativeShotCostUsd = cumulativeShotCostUsd + decision.shotCostUsd,
      cumulativeResidualRiskUsd = cumulativeResidualRiskUsd + decision.residualRiskUsd,
      cumulativeExpectedLossUsd = cumulativeExpectedLossUsd + decision.expectedLossUsd,
      pKillSum = pKillSum + decision.pKill,
      effectorCounts = nextCounts
    )
    (decision, nextState)
  }

  def toSummary: PolicySummary = {
    val avgShot = if (engagedCount > 0L) cumulativeShotCostUsd / engagedCount.toDouble else 0.0
    val avgPK = if (totalEngagements > 0L) pKillSum / totalEngagements.toDouble else 0.0
    PolicySummary(
      policy = policy,
      totalEngagements = totalEngagements,
      engagedCount = engagedCount,
      unengagedCount = unengagedCount,
      cumulativeShotCostUsd = cumulativeShotCostUsd,
      cumulativeResidualRiskUsd = cumulativeResidualRiskUsd,
      cumulativeExpectedLossUsd = cumulativeExpectedLossUsd,
      avgShotCostUsd = avgShot,
      avgPKill = avgPK,
      effectorCounts = effectorCounts
    )
  }
}

/** Side-by-side policy comparison result across `cost_aware`, `always_highest_pkill`, and `fixed_priority`. */
final case class PolicyComparisonResult(
  decisionsByPolicy: Map[EngagementPolicy, Vector[EngagementDecision]],
  summariesByPolicy: Map[EngagementPolicy, PolicySummary],
  statesByPolicy: Map[EngagementPolicy, PolicyRunState]
) {
  def costSavingsVs(policy: EngagementPolicy, baseline: EngagementPolicy): Double = {
    val p = summariesByPolicy.get(policy).map(_.cumulativeShotCostUsd).getOrElse(0.0)
    val b = summariesByPolicy.get(baseline).map(_.cumulativeShotCostUsd).getOrElse(0.0)
    b - p
  }

  def expectedLossSavingsVs(policy: EngagementPolicy, baseline: EngagementPolicy): Double = {
    val p = summariesByPolicy.get(policy).map(_.cumulativeExpectedLossUsd).getOrElse(0.0)
    val b = summariesByPolicy.get(baseline).map(_.cumulativeExpectedLossUsd).getOrElse(0.0)
    b - p
  }
}

/** Pure functional engine comparing all 3 engagement policies on identical threat sequences
  * with independent per-policy effector inventory and cooldown tracking.
  */
object PolicyComparisonEngine {

  def initialStates(
    initialEffectors: Vector[EffectorState] = DefaultEffectorCatalog.defaultEffectors,
    policies: Vector[EngagementPolicy] = EngagementPolicy.all
  ): Map[EngagementPolicy, PolicyRunState] =
    policies.map(p => p -> PolicyRunState(policy = p, effectors = initialEffectors)).toMap

  /** Evaluate an ordered batch of threat contexts across all policies starting from `states`. */
  def evaluateBatch(
    contexts: Seq[ThreatEngagementContext],
    states: Map[EngagementPolicy, PolicyRunState]
  ): PolicyComparisonResult = {
    val orderedContexts = contexts.sortBy(c => (c.eventTimeEpochMs, c.trackId))

    val resultsPerPolicy = states.map { case (policy, initState) =>
      val decisionsBuilder = Vector.newBuilder[EngagementDecision]
      val finalState = orderedContexts.foldLeft(initState) { (accState, ctx) =>
        val (dec, nextState) = accState.step(ctx)
        decisionsBuilder += dec
        nextState
      }
      policy -> (decisionsBuilder.result(), finalState)
    }

    PolicyComparisonResult(
      decisionsByPolicy = resultsPerPolicy.map { case (p, (decs, _)) => p -> decs },
      summariesByPolicy = resultsPerPolicy.map { case (p, (_, st)) => p -> st.toSummary },
      statesByPolicy = resultsPerPolicy.map { case (p, (_, st)) => p -> st }
    )
  }

  /** Convenience single-shot comparison starting from fresh effector catalogs. */
  def compareAll(
    contexts: Seq[ThreatEngagementContext],
    initialEffectors: Vector[EffectorState] = DefaultEffectorCatalog.defaultEffectors
  ): PolicyComparisonResult =
    evaluateBatch(contexts, initialStates(initialEffectors))
}
