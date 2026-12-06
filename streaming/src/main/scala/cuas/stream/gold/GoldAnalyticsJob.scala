package cuas.stream.gold

import cuas.analytics.economics._
import cuas.analytics.performance.{DataQualitySlice, PerformanceMetrics}
import cuas.analytics.statistical.DistributedWelford
import cuas.common.models.{Countermeasure, FlightPhase}
import cuas.common.statistics.WelfordStats
import cuas.stream.config.{DeltaTables, SparkSessionFactory, StreamingConfig, StreamingTriggerMode}
import cuas.stream.silver.{SilverDataQualityRow, SilverSchemas, SilverSensorObservationRow}
import io.delta.tables.DeltaTable
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.{Dataset, Row, SparkSession}

import java.sql.Timestamp
import java.time.Instant

/** Distributed partition-level monoid accumulator for `gold_sensor_statistics`. */
final case class SensorWindowPartitionAcc(
  totalObservations: Long,
  validDetections: Long,
  missingObservations: Long,
  speedStats: WelfordStats,
  speedPrecisionStats: WelfordStats,
  altitudeStats: WelfordStats,
  altitudePrecisionStats: WelfordStats,
  rangeStats: WelfordStats,
  rcsStats: WelfordStats,
  splStats: WelfordStats,
  thermalStats: WelfordStats
) {
  def combine(other: SensorWindowPartitionAcc): SensorWindowPartitionAcc =
    SensorWindowPartitionAcc(
      totalObservations = totalObservations + other.totalObservations,
      validDetections = validDetections + other.validDetections,
      missingObservations = missingObservations + other.missingObservations,
      speedStats = WelfordStats.combine(speedStats, other.speedStats),
      speedPrecisionStats = WelfordStats.combine(speedPrecisionStats, other.speedPrecisionStats),
      altitudeStats = WelfordStats.combine(altitudeStats, other.altitudeStats),
      altitudePrecisionStats = WelfordStats.combine(altitudePrecisionStats, other.altitudePrecisionStats),
      rangeStats = WelfordStats.combine(rangeStats, other.rangeStats),
      rcsStats = WelfordStats.combine(rcsStats, other.rcsStats),
      splStats = WelfordStats.combine(splStats, other.splStats),
      thermalStats = WelfordStats.combine(thermalStats, other.thermalStats)
    )
}

object SensorWindowPartitionAcc {
  val empty: SensorWindowPartitionAcc = SensorWindowPartitionAcc(
    totalObservations = 0L,
    validDetections = 0L,
    missingObservations = 0L,
    speedStats = WelfordStats.empty,
    speedPrecisionStats = WelfordStats.empty,
    altitudeStats = WelfordStats.empty,
    altitudePrecisionStats = WelfordStats.empty,
    rangeStats = WelfordStats.empty,
    rcsStats = WelfordStats.empty,
    splStats = WelfordStats.empty,
    thermalStats = WelfordStats.empty
  )

  def addObs(acc: SensorWindowPartitionAcc, obs: SilverSensorObservationRow): SensorWindowPartitionAcc = {
    def addOpt(w: WelfordStats, opt: Option[Double]): WelfordStats =
      opt.filter(v => !v.isNaN && !v.isInfinite).fold(w)(w.add)

    def addPrecision(w: WelfordStats, stdOpt: Option[Double]): WelfordStats =
      stdOpt.filter(s => !s.isNaN && !s.isInfinite && s > 0.0).fold(w)(s => w.add(1.0 / (s * s)))

    acc.copy(
      totalObservations = acc.totalObservations + 1L,
      validDetections = acc.validDetections + (if (obs.detection_available) 1L else 0L),
      missingObservations = acc.missingObservations + (if (obs.is_missing_observation) 1L else 0L),
      speedStats = addOpt(acc.speedStats, obs.speed_mps),
      speedPrecisionStats = addPrecision(acc.speedPrecisionStats, obs.speed_std_dev_mps),
      altitudeStats = addOpt(acc.altitudeStats, obs.altitude_meters),
      altitudePrecisionStats = addPrecision(acc.altitudePrecisionStats, obs.altitude_std_dev_meters),
      rangeStats = addOpt(acc.rangeStats, obs.range_meters),
      rcsStats = addOpt(acc.rcsStats, obs.rcs_sqm),
      splStats = addOpt(acc.splStats, obs.sound_pressure_level_db),
      thermalStats = addOpt(acc.thermalStats, obs.thermal_signature_kelvin)
    )
  }
}

/** Gold layer Spark Structured Streaming analytics jobs reading from Silver Delta tables
  * across 6 independent streaming queries, each with its own dedicated checkpoint directory:
  *
  *   1. `gold_event_statistics`
  *   2. `gold_sensor_statistics`
  *   3. `gold_economic_metrics`
  *   4. `gold_policy_comparison`
  *   5. `gold_pipeline_performance`
  *   6. `gold_data_quality`
  *
  * Resource depletion and cooldowns are tracked purely inside Gold state per policy
  * (no Kafka feedback loop).
  */
object GoldAnalyticsJob {

  val WindowDurationMs: Long = 30L * 1000L // 30-second tumbling event-time window

  private def buildTrigger(mode: StreamingTriggerMode): Trigger = mode match {
    case StreamingTriggerMode.AvailableNow              => Trigger.AvailableNow()
    case StreamingTriggerMode.ProcessingTime(_, millis) => Trigger.ProcessingTime(millis)
  }

  private def windowBucketStart(epochMs: Long): Long =
    (epochMs / WindowDurationMs) * WindowDurationMs

  private def ensureDeltaTableInitialized(
    spark: SparkSession,
    tablePath: String,
    schema: StructType
  ): Unit =
    if (!DeltaTable.isDeltaTable(spark, tablePath)) {
      val emptyDf = spark.createDataFrame(spark.sparkContext.emptyRDD[Row], schema)
      emptyDf.write.format("delta").mode("ignore").save(tablePath)
    }

  private def readSilverSensorStream(
    spark: SparkSession,
    config: StreamingConfig
  ): Dataset[SilverSensorObservationRow] = {
    import spark.implicits._
    val silverPath = config.deltaTablePath(DeltaTables.SilverSensorObservations)
    ensureDeltaTableInitialized(spark, silverPath, SilverSchemas.sensorObservationSchema)
    spark.readStream.format("delta").load(silverPath).as[SilverSensorObservationRow]
  }

  private def readSilverDataQualityStream(
    spark: SparkSession,
    config: StreamingConfig
  ): Dataset[SilverDataQualityRow] = {
    import spark.implicits._
    val silverPath = config.deltaTablePath(DeltaTables.SilverDataQuality)
    ensureDeltaTableInitialized(spark, silverPath, SilverSchemas.dataQualitySchema)
    spark.readStream.format("delta").load(silverPath).as[SilverDataQualityRow]
  }

  /** Seed initial effector inventory & envelopes from `silver_resources` (earliest state per
    * `resource_id`, falling back to `DefaultEffectorCatalog.defaultEffectors` if absent).
    */
  def loadInitialEffectorCatalog(
    spark: SparkSession,
    config: StreamingConfig
  ): Vector[EffectorState] = {
    import spark.implicits._
    val resPath = config.deltaTablePath(DeltaTables.SilverResources)
    if (!DeltaTable.isDeltaTable(spark, resPath)) {
      DefaultEffectorCatalog.defaultEffectors
    } else {
      val rows = spark.read
        .format("delta")
        .load(resPath)
        .select(
          col("resource_id"),
          col("countermeasure"),
          col("cost_per_shot_usd"),
          col("max_inventory"),
          col("min_range_meters"),
          col("max_range_meters"),
          col("min_altitude_meters"),
          col("max_altitude_meters"),
          col("operational"),
          col("charge_level_pct"),
          col("event_time")
        )
        .as[(String, String, Double, Int, Double, Double, Double, Double, Boolean, Option[Double], Timestamp)]
        .collect()

      if (rows.isEmpty) {
        DefaultEffectorCatalog.defaultEffectors
      } else {
        val defaultCooldowns = DefaultEffectorCatalog.defaultEffectors
          .map(e => e.countermeasure -> e.cooldownDurationSec)
          .toMap

        val byResource = rows
          .groupBy(_._1)
          .values
          .flatMap { entries =>
            val earliest = entries.minBy(_._11.getTime)
            Countermeasure.fromCode(earliest._2).toOption.map { cm =>
              EffectorState(
                resourceId = earliest._1,
                countermeasure = cm,
                costPerShotUsd = earliest._3,
                remainingInventory = earliest._4,
                maxInventory = earliest._4,
                cooldownDurationSec = defaultCooldowns.getOrElse(cm, 2.0),
                cooldownAvailableAtEpochMs = 0L,
                minRangeMeters = earliest._5,
                maxRangeMeters = earliest._6,
                minAltitudeMeters = earliest._7,
                maxAltitudeMeters = earliest._8,
                operational = earliest._9,
                chargeLevelPct = earliest._10
              )
            }
          }
          .toVector
          .sortBy(_.resourceId)

        if (byResource.nonEmpty) byResource else DefaultEffectorCatalog.defaultEffectors
      }
    }
  }

  // ---------------------------------------------------------------------------
  // 1. Gold Event Statistics Query (Independent Checkpoint: gold_event_statistics)
  // ---------------------------------------------------------------------------

  def startGoldEventStatistics(spark: SparkSession, config: StreamingConfig): StreamingQuery = {
    val outputPath = config.deltaTablePath(DeltaTables.GoldEventStatistics)
    val checkpoint = config.checkpointPath(DeltaTables.GoldEventStatistics)
    ensureDeltaTableInitialized(spark, outputPath, GoldSchemas.eventStatisticsSchema)

    var trackStates: Map[String, TrackAccumulatorState] = Map.empty

    readSilverSensorStream(spark, config).writeStream
      .outputMode("append")
      .queryName(DeltaTables.GoldEventStatistics)
      .option("checkpointLocation", checkpoint)
      .trigger(buildTrigger(config.triggerMode))
      .foreachBatch { (batchDs: Dataset[SilverSensorObservationRow], batchId: Long) =>
        val observations = batchDs.collect()
        if (observations.nonEmpty) {
          val batchSpark = batchDs.sparkSession
          import batchSpark.implicits._

          val computedAt = Timestamp.from(Instant.now())
          val byWindow = observations.groupBy(o => windowBucketStart(o.event_time.getTime))

          val rows = byWindow.toVector.sortBy(_._1).map { case (winStartMs, winObs) =>
            val (_, nextTracks, swarmSummary) =
              TrackEngagementExtractor.processBatch(winObs.toIndexedSeq, trackStates)
            trackStates = nextTracks

            val activeIds = winObs.map(_.track_id).distinct.toVector
            val activeStates = activeIds.flatMap(trackStates.get)

            val splitCount = activeStates.count(_.parentTrackId.isDefined).toLong
            val transitCount = activeStates.count(_.currentPhase == FlightPhase.Transit).toLong
            val loiterCount = activeStates.count(_.currentPhase == FlightPhase.Loiter).toLong
            val diveCount = activeStates.count(_.currentPhase == FlightPhase.TerminalDive).toLong
            val standoffCount = activeStates.count(_.currentPhase == FlightPhase.StandoffOrbit).toLong
            val missileCount = activeStates.count(_.currentPhase == FlightPhase.InboundMissile).toLong

            val fusedFeatures = activeStates.map { st =>
              st.toFusedFeatures(swarmSummary.clusterSizeByTrack.getOrElse(st.trackId, 1))
            }
            val speeds = fusedFeatures.flatMap(_.speedEstimate.map(_.mean))
            val alts = fusedFeatures.flatMap(_.altitudeEstimate.map(_.mean))

            val avgSpeed = if (speeds.nonEmpty) Some(speeds.sum / speeds.size.toDouble) else None
            val avgAlt = if (alts.nonEmpty) Some(alts.sum / alts.size.toDouble) else None

            val dominantWeather = winObs
              .flatMap(_.weather_regime)
              .groupBy(identity)
              .maxByOption(_._2.length)
              .map(_._1)
              .getOrElse("UNKNOWN")

            GoldEventStatisticsRow(
              batch_id = batchId,
              window_start = new Timestamp(winStartMs),
              window_end = new Timestamp(winStartMs + WindowDurationMs),
              active_track_count = activeIds.size.toLong,
              total_observations = winObs.length.toLong,
              track_split_count = splitCount,
              swarm_track_count = swarmSummary.swarmTrackCount.toLong,
              swarm_cluster_count = swarmSummary.swarmClusterCount.toLong,
              transit_tracks = transitCount,
              loiter_tracks = loiterCount,
              terminal_dive_tracks = diveCount,
              standoff_orbit_tracks = standoffCount,
              inbound_missile_tracks = missileCount,
              avg_fused_speed_mps = avgSpeed,
              avg_fused_altitude_meters = avgAlt,
              dominant_weather_regime = dominantWeather,
              computed_at = computedAt
            )
          }

          rows.toDS().write.format("delta").mode("append").save(outputPath)
          val totalSplits = rows.map(_.track_split_count).sum
          val totalSwarms = rows.map(_.swarm_cluster_count).sum
          println(
            s"[cuas-gold][event_stats] batch=$batchId windows=${rows.size} " +
              s"obs=${observations.length} splits=$totalSplits swarm_clusters=$totalSwarms"
          )
        }
      }
      .start()
  }

  // ---------------------------------------------------------------------------
  // 2. Gold Sensor Statistics Query (Independent Checkpoint: gold_sensor_statistics)
  //    Uses distributed partition-level WelfordStats monoid combine (Chan's algorithm)
  // ---------------------------------------------------------------------------

  def startGoldSensorStatistics(spark: SparkSession, config: StreamingConfig): StreamingQuery = {
    val outputPath = config.deltaTablePath(DeltaTables.GoldSensorStatistics)
    val checkpoint = config.checkpointPath(DeltaTables.GoldSensorStatistics)
    ensureDeltaTableInitialized(spark, outputPath, GoldSchemas.sensorStatisticsSchema)

    readSilverSensorStream(spark, config).writeStream
      .outputMode("append")
      .queryName(DeltaTables.GoldSensorStatistics)
      .option("checkpointLocation", checkpoint)
      .trigger(buildTrigger(config.triggerMode))
      .foreachBatch { (batchDs: Dataset[SilverSensorObservationRow], batchId: Long) =>
        if (!batchDs.isEmpty) {
          val batchSpark = batchDs.sparkSession
          import batchSpark.implicits._

          val winMs = WindowDurationMs
          // Partition-local WelfordStats monoid reduction across Spark partitions
          val partialSummaries: Array[((Long, String, String), SensorWindowPartitionAcc)] =
            batchDs.rdd
              .mapPartitions { iter =>
                val accMap = scala.collection.mutable.Map.empty[(Long, String, String), SensorWindowPartitionAcc]
                iter.foreach { obs =>
                  val key = (
                    (obs.event_time.getTime / winMs) * winMs,
                    obs.sensor_type,
                    obs.weather_regime.getOrElse("UNKNOWN")
                  )
                  val curr = accMap.getOrElse(key, SensorWindowPartitionAcc.empty)
                  accMap.update(key, SensorWindowPartitionAcc.addObs(curr, obs))
                }
                accMap.iterator
              }
              .reduceByKey(_.combine(_))
              .collect()

          val computedAt = Timestamp.from(Instant.now())
          val rows = partialSummaries.toVector
            .sortBy(_._1)
            .map { case ((winStartMs, sensorType, weatherRegime), acc) =>
              val speedSum = DistributedWelford.summarize(acc.speedStats)
              val altSum = DistributedWelford.summarize(acc.altitudeStats)
              GoldSensorStatisticsRow(
                batch_id = batchId,
                window_start = new Timestamp(winStartMs),
                window_end = new Timestamp(winStartMs + winMs),
                sensor_type = sensorType,
                weather_regime = weatherRegime,
                total_observations = acc.totalObservations,
                valid_detections = acc.validDetections,
                missing_observations = acc.missingObservations,
                dropout_rate = DistributedWelford.dropoutRate(acc.totalObservations, acc.missingObservations),
                speed_count = speedSum.count,
                speed_mean_mps = speedSum.mean,
                speed_variance = speedSum.variance,
                speed_std_dev_mps = speedSum.stdDev,
                avg_speed_precision = acc.speedPrecisionStats.mean,
                altitude_count = altSum.count,
                altitude_mean_meters = altSum.mean,
                altitude_variance = altSum.variance,
                avg_altitude_precision = acc.altitudePrecisionStats.mean,
                range_mean_meters = acc.rangeStats.mean,
                rcs_mean_sqm = acc.rcsStats.mean,
                acoustic_spl_mean_db = acc.splStats.mean,
                thermal_mean_kelvin = acc.thermalStats.mean,
                computed_at = computedAt
              )
            }

          if (rows.nonEmpty) {
            rows.toDS().write.format("delta").mode("append").save(outputPath)
            val totalObs = rows.map(_.total_observations).sum
            println(
              s"[cuas-gold][sensor_stats] batch=$batchId buckets=${rows.size} total_obs=$totalObs"
            )
          }
        }
      }
      .start()
  }

  // ---------------------------------------------------------------------------
  // 3. Gold Economic Metrics Query (Independent Checkpoint: gold_economic_metrics)
  // ---------------------------------------------------------------------------

  def startGoldEconomicMetrics(spark: SparkSession, config: StreamingConfig): StreamingQuery = {
    val outputPath = config.deltaTablePath(DeltaTables.GoldEconomicMetrics)
    val checkpoint = config.checkpointPath(DeltaTables.GoldEconomicMetrics)
    ensureDeltaTableInitialized(spark, outputPath, GoldSchemas.economicMetricsSchema)

    var trackStates: Map[String, TrackAccumulatorState] = Map.empty
    var policyStates: Option[Map[EngagementPolicy, PolicyRunState]] = None

    readSilverSensorStream(spark, config).writeStream
      .outputMode("append")
      .queryName(DeltaTables.GoldEconomicMetrics)
      .option("checkpointLocation", checkpoint)
      .trigger(buildTrigger(config.triggerMode))
      .foreachBatch { (batchDs: Dataset[SilverSensorObservationRow], batchId: Long) =>
        val observations = batchDs.collect()
        if (observations.nonEmpty) {
          val batchSpark = batchDs.sparkSession
          import batchSpark.implicits._

          val currentPolicyStates = policyStates.getOrElse {
            val initialCatalog = loadInitialEffectorCatalog(batchSpark, config)
            PolicyComparisonEngine.initialStates(initialCatalog)
          }

          val (contexts, nextTracks, _) =
            TrackEngagementExtractor.processBatch(observations.toIndexedSeq, trackStates)
          trackStates = nextTracks

          if (contexts.nonEmpty) {
            val computedAt = Timestamp.from(Instant.now())
            val rowsBuilder = Vector.newBuilder[GoldEconomicMetricsRow]
            var updatedPolicyStates = currentPolicyStates

            EngagementPolicy.all.foreach { policy =>
              var st = updatedPolicyStates(policy)
              contexts.sortBy(c => (c.eventTimeEpochMs, c.trackId)).foreach { ctx =>
                val (dec, nextSt) = st.step(ctx)
                st = nextSt
                rowsBuilder += GoldEconomicMetricsRow(
                  batch_id = batchId,
                  policy_name = policy.code,
                  track_id = dec.trackId,
                  parent_track_id = dec.parentTrackId,
                  event_time = new Timestamp(dec.eventTimeEpochMs),
                  predicted_class = dec.predictedClass.code,
                  prediction_confidence = dec.predictionConfidence,
                  flight_phase = dec.flightPhase.code,
                  weather_regime = dec.weatherRegime.code,
                  swarm_cluster_size = dec.swarmClusterSize,
                  chosen_countermeasure = dec.chosenCountermeasure.map(_.code),
                  chosen_resource_id = dec.chosenResourceId,
                  no_eligible_effector = dec.noEligibleEffector,
                  shot_cost_usd = dec.shotCostUsd,
                  p_kill = dec.pKill,
                  collateral_usd = dec.collateralUsd,
                  residual_risk_usd = dec.residualRiskUsd,
                  expected_loss_usd = dec.expectedLossUsd,
                  inferred_uas_value_usd = dec.inferredUasValueUsd,
                  inferred_asset_risk_usd = dec.inferredAssetRiskUsd,
                  cumulative_shot_cost_usd = st.cumulativeShotCostUsd,
                  cumulative_residual_risk_usd = st.cumulativeResidualRiskUsd,
                  cumulative_expected_loss_usd = st.cumulativeExpectedLossUsd,
                  remaining_inventory_after_shot = dec.remainingInventoryAfterShot,
                  computed_at = computedAt
                )
              }
              updatedPolicyStates = updatedPolicyStates.updated(policy, st)
            }

            policyStates = Some(updatedPolicyStates)
            val econRows = rowsBuilder.result()
            econRows.toDS().write.format("delta").mode("append").save(outputPath)
            println(
              s"[cuas-gold][economic_metrics] batch=$batchId engagements=${contexts.size} rows=${econRows.size}"
            )
          }
        }
      }
      .start()
  }

  // ---------------------------------------------------------------------------
  // 4. Gold Policy Comparison Query (Independent Checkpoint: gold_policy_comparison)
  // ---------------------------------------------------------------------------

  def startGoldPolicyComparison(spark: SparkSession, config: StreamingConfig): StreamingQuery = {
    val outputPath = config.deltaTablePath(DeltaTables.GoldPolicyComparison)
    val checkpoint = config.checkpointPath(DeltaTables.GoldPolicyComparison)
    ensureDeltaTableInitialized(spark, outputPath, GoldSchemas.policyComparisonSchema)

    var trackStates: Map[String, TrackAccumulatorState] = Map.empty
    var policyStates: Option[Map[EngagementPolicy, PolicyRunState]] = None

    readSilverSensorStream(spark, config).writeStream
      .outputMode("append")
      .queryName(DeltaTables.GoldPolicyComparison)
      .option("checkpointLocation", checkpoint)
      .trigger(buildTrigger(config.triggerMode))
      .foreachBatch { (batchDs: Dataset[SilverSensorObservationRow], batchId: Long) =>
        val observations = batchDs.collect()
        if (observations.nonEmpty) {
          val batchSpark = batchDs.sparkSession
          import batchSpark.implicits._

          val currentPolicyStates = policyStates.getOrElse {
            val initialCatalog = loadInitialEffectorCatalog(batchSpark, config)
            PolicyComparisonEngine.initialStates(initialCatalog)
          }

          val (contexts, nextTracks, _) =
            TrackEngagementExtractor.processBatch(observations.toIndexedSeq, trackStates)
          trackStates = nextTracks

          if (contexts.nonEmpty) {
            val comparison = PolicyComparisonEngine.evaluateBatch(contexts, currentPolicyStates)
            policyStates = Some(comparison.statesByPolicy)

            val computedAt = Timestamp.from(Instant.now())
            val rows = EngagementPolicy.all.map { policy =>
              val summary = comparison.summariesByPolicy(policy)
              GoldPolicyComparisonRow(
                batch_id = batchId,
                policy_name = policy.code,
                total_engagements = summary.totalEngagements,
                engaged_count = summary.engagedCount,
                unengaged_count = summary.unengagedCount,
                cumulative_shot_cost_usd = summary.cumulativeShotCostUsd,
                cumulative_residual_risk_usd = summary.cumulativeResidualRiskUsd,
                cumulative_expected_loss_usd = summary.cumulativeExpectedLossUsd,
                avg_shot_cost_usd = summary.avgShotCostUsd,
                avg_p_kill = summary.avgPKill,
                cost_savings_vs_highest_pkill_usd =
                  comparison.costSavingsVs(policy, EngagementPolicy.AlwaysHighestPKill),
                expected_loss_savings_vs_highest_pkill_usd =
                  comparison.expectedLossSavingsVs(policy, EngagementPolicy.AlwaysHighestPKill),
                cost_savings_vs_fixed_priority_usd =
                  comparison.costSavingsVs(policy, EngagementPolicy.FixedPriority),
                expected_loss_savings_vs_fixed_priority_usd =
                  comparison.expectedLossSavingsVs(policy, EngagementPolicy.FixedPriority),
                signal_jamming_shots = summary.effectorCounts.getOrElse(Countermeasure.SignalJamming, 0L),
                gps_jamming_shots = summary.effectorCounts.getOrElse(Countermeasure.GpsJamming, 0L),
                laser_guns_shots = summary.effectorCounts.getOrElse(Countermeasure.LaserGuns, 0L),
                microwave_attack_shots = summary.effectorCounts.getOrElse(Countermeasure.MicrowaveAttack, 0L),
                burst_shell_shots = summary.effectorCounts.getOrElse(Countermeasure.BurstShell, 0L),
                missiles_shots = summary.effectorCounts.getOrElse(Countermeasure.Missiles, 0L),
                computed_at = computedAt
              )
            }

            rows.toDS().write.format("delta").mode("append").save(outputPath)
            val ca = comparison.summariesByPolicy(EngagementPolicy.CostAware)
            val hp = comparison.summariesByPolicy(EngagementPolicy.AlwaysHighestPKill)
            val costSav = comparison.costSavingsVs(EngagementPolicy.CostAware, EngagementPolicy.AlwaysHighestPKill)
            val elSav = comparison.expectedLossSavingsVs(EngagementPolicy.CostAware, EngagementPolicy.AlwaysHighestPKill)
            println(
              f"[cuas-gold][policy_comparison] batch=$batchId engagements=${ca.totalEngagements} | " +
                f"cost_aware=$$${ca.cumulativeShotCostUsd}%.0f vs highest_pkill=$$${hp.cumulativeShotCostUsd}%.0f " +
                f"(cost_savings=$$$costSav%.0f, el_savings=$$$elSav%.0f)"
            )
          }
        }
      }
      .start()
  }

  // ---------------------------------------------------------------------------
  // 5. Gold Pipeline Performance Query (Independent Checkpoint: gold_pipeline_performance)
  // ---------------------------------------------------------------------------

  def startGoldPipelinePerformance(spark: SparkSession, config: StreamingConfig): StreamingQuery = {
    val outputPath = config.deltaTablePath(DeltaTables.GoldPipelinePerformance)
    val checkpoint = config.checkpointPath(DeltaTables.GoldPipelinePerformance)
    ensureDeltaTableInitialized(spark, outputPath, GoldSchemas.pipelinePerformanceSchema)

    readSilverSensorStream(spark, config).writeStream
      .outputMode("append")
      .queryName(DeltaTables.GoldPipelinePerformance)
      .option("checkpointLocation", checkpoint)
      .trigger(buildTrigger(config.triggerMode))
      .foreachBatch { (batchDs: Dataset[SilverSensorObservationRow], batchId: Long) =>
        val batchStartNanos = System.nanoTime()
        val observations = batchDs.collect()
        if (observations.nonEmpty) {
          val batchSpark = batchDs.sparkSession
          import batchSpark.implicits._

          val elapsedMs = math.max(1L, (System.nanoTime() - batchStartNanos) / 1000000L)
          val computedAt = Timestamp.from(Instant.now())
          val byWindow = observations.groupBy(o => windowBucketStart(o.event_time.getTime))

          val rows = byWindow.toVector.sortBy(_._1).map { case (winStartMs, winObs) =>
            val latenciesMs = winObs.map { o =>
              math.max(0.0, (o.processed_time.getTime - o.ingestion_time.getTime).toDouble)
            }.toIndexedSeq
            val latSum = PerformanceMetrics.summarizeLatencies(latenciesMs)
            val throughput = PerformanceMetrics.throughputEventsPerSec(winObs.length.toLong, elapsedMs)

            GoldPipelinePerformanceRow(
              batch_id = batchId,
              window_start = new Timestamp(winStartMs),
              window_end = new Timestamp(winStartMs + WindowDurationMs),
              event_count = winObs.length.toLong,
              batch_processing_ms = elapsedMs,
              throughput_events_per_sec = throughput,
              avg_processing_latency_ms = latSum.meanMs,
              min_processing_latency_ms = latSum.minMs,
              p50_processing_latency_ms = latSum.p50Ms,
              p95_processing_latency_ms = latSum.p95Ms,
              p99_processing_latency_ms = latSum.p99Ms,
              max_processing_latency_ms = latSum.maxMs,
              computed_at = computedAt
            )
          }

          rows.toDS().write.format("delta").mode("append").save(outputPath)
          val totalEvents = rows.map(_.event_count).sum
          val maxThroughput = rows.map(_.throughput_events_per_sec).max
          val maxP95 = rows.map(_.p95_processing_latency_ms).max
          println(
            f"[cuas-gold][pipeline_perf] batch=$batchId events=$totalEvents " +
              f"peak_throughput=$maxThroughput%.0f ev/s p95_lat=$maxP95%.1fms"
          )
        }
      }
      .start()
  }

  // ---------------------------------------------------------------------------
  // 6. Gold Data Quality Query (Independent Checkpoint: gold_data_quality)
  // ---------------------------------------------------------------------------

  def startGoldDataQuality(spark: SparkSession, config: StreamingConfig): StreamingQuery = {
    val outputPath = config.deltaTablePath(DeltaTables.GoldDataQuality)
    val checkpoint = config.checkpointPath(DeltaTables.GoldDataQuality)
    ensureDeltaTableInitialized(spark, outputPath, GoldSchemas.dataQualitySchema)

    val quarantinePath = config.deltaTablePath(DeltaTables.SilverQuarantine)

    readSilverDataQualityStream(spark, config).writeStream
      .outputMode("append")
      .queryName(DeltaTables.GoldDataQuality)
      .option("checkpointLocation", checkpoint)
      .trigger(buildTrigger(config.triggerMode))
      .foreachBatch { (batchDs: Dataset[SilverDataQualityRow], batchId: Long) =>
        val dqRows = batchDs.collect()
        if (dqRows.nonEmpty) {
          val batchSpark = batchDs.sparkSession
          import batchSpark.implicits._

          val topReasonByStream: Map[String, String] =
            if (!DeltaTable.isDeltaTable(batchSpark, quarantinePath)) Map.empty
            else {
              batchSpark.read
                .format("delta")
                .load(quarantinePath)
                .select(col("stream_name"), col("quarantine_reason"))
                .as[(String, String)]
                .collect()
                .groupBy(_._1)
                .flatMap { case (stream, pairs) =>
                  pairs
                    .groupBy(_._2)
                    .maxByOption(_._2.length)
                    .map { case (reason, _) => stream -> reason }
                }
            }

          val topReasonAll: Option[String] =
            if (!DeltaTable.isDeltaTable(batchSpark, quarantinePath)) None
            else {
              batchSpark.read
                .format("delta")
                .load(quarantinePath)
                .select(col("quarantine_reason"))
                .as[String]
                .collect()
                .groupBy(identity)
                .maxByOption(_._2.length)
                .map(_._1)
            }

          val slices = dqRows.map { r =>
            DataQualitySlice(
              streamName = r.stream_name,
              totalRecords = r.total_records,
              validRecords = r.valid_records,
              quarantinedRecords = r.quarantined_records,
              duplicateRecords = r.duplicate_records,
              missingObservationCount = r.missing_observation_count,
              lateArrivalCount = r.late_arrival_count,
              avgIngestionLagSec = r.avg_ingestion_lag_sec
            )
          }.toVector

          val computedAt = Timestamp.from(Instant.now())

          val perStreamRows = slices
            .groupBy(_.streamName)
            .toVector
            .sortBy(_._1)
            .map { case (stream, streamSlices) =>
              val rollup = PerformanceMetrics.rollupQuality(stream, streamSlices)
              GoldDataQualityRow(
                batch_id = batchId,
                stream_name = rollup.streamName,
                total_records = rollup.totalRecords,
                valid_records = rollup.validRecords,
                quarantined_records = rollup.quarantinedRecords,
                duplicate_records = rollup.duplicateRecords,
                missing_observation_count = rollup.missingObservationCount,
                late_arrival_count = rollup.lateArrivalCount,
                valid_rate = rollup.validRate,
                quarantine_rate = rollup.quarantineRate,
                duplicate_rate = rollup.duplicateRate,
                missing_observation_rate = rollup.missingObservationRate,
                late_arrival_rate = rollup.lateArrivalRate,
                avg_ingestion_lag_sec = rollup.avgIngestionLagSec,
                top_quarantine_reason = topReasonByStream.get(stream),
                computed_at = computedAt
              )
            }

          val allRollup = PerformanceMetrics.rollupQuality("ALL", slices)
          val allRow = GoldDataQualityRow(
            batch_id = batchId,
            stream_name = "ALL",
            total_records = allRollup.totalRecords,
            valid_records = allRollup.validRecords,
            quarantined_records = allRollup.quarantinedRecords,
            duplicate_records = allRollup.duplicateRecords,
            missing_observation_count = allRollup.missingObservationCount,
            late_arrival_count = allRollup.lateArrivalCount,
            valid_rate = allRollup.validRate,
            quarantine_rate = allRollup.quarantineRate,
            duplicate_rate = allRollup.duplicateRate,
            missing_observation_rate = allRollup.missingObservationRate,
            late_arrival_rate = allRollup.lateArrivalRate,
            avg_ingestion_lag_sec = allRollup.avgIngestionLagSec,
            top_quarantine_reason = topReasonAll,
            computed_at = computedAt
          )

          (perStreamRows :+ allRow).toDS().write.format("delta").mode("append").save(outputPath)
          println(
            f"[cuas-gold][data_quality] batch=$batchId total=${allRow.total_records} valid=${allRow.valid_records} " +
              f"quarantined=${allRow.quarantined_records} dupes=${allRow.duplicate_records} " +
              f"missing_rate=${allRow.missing_observation_rate * 100.0}%.1f%%"
          )
        }
      }
      .start()
  }

  // ---------------------------------------------------------------------------
  // Orchestration
  // ---------------------------------------------------------------------------

  /** Execute all 6 independent Gold streaming queries. */
  def runAllAndAwait(spark: SparkSession, config: StreamingConfig): Unit =
    config.triggerMode match {
      case StreamingTriggerMode.AvailableNow =>
        startGoldEventStatistics(spark, config).awaitTermination()
        startGoldSensorStatistics(spark, config).awaitTermination()
        startGoldEconomicMetrics(spark, config).awaitTermination()
        startGoldPolicyComparison(spark, config).awaitTermination()
        startGoldPipelinePerformance(spark, config).awaitTermination()
        startGoldDataQuality(spark, config).awaitTermination()

      case StreamingTriggerMode.ProcessingTime(_, _) =>
        val queries = Vector(
          startGoldEventStatistics(spark, config),
          startGoldSensorStatistics(spark, config),
          startGoldEconomicMetrics(spark, config),
          startGoldPolicyComparison(spark, config),
          startGoldPipelinePerformance(spark, config),
          startGoldDataQuality(spark, config)
        )
        queries.foreach(_.awaitTermination())
    }
}

/** CLI entrypoint for running all 6 Gold streaming analytics queries. */
object GoldApp {
  def main(args: Array[String]): Unit = {
    StreamingConfig.parseArgs(args.toSeq) match {
      case Left(err) =>
        System.err.println(s"[cuas-gold] Configuration error: $err")
        sys.exit(1)
      case Right(config) =>
        val spark = SparkSessionFactory.create(config.copy(appName = s"${config.appName}-gold"))
        try {
          println(
            s"[cuas-gold] Starting 6 independent Gold streaming queries delta=${config.deltaBasePath} " +
              s"checkpoints=${config.checkpointBasePath} trigger=${config.triggerMode.code}"
          )
          GoldAnalyticsJob.runAllAndAwait(spark, config)
          println("[cuas-gold] Completed Gold streaming queries.")
        } finally {
          spark.stop()
        }
    }
  }
}

/** Smoke runner executing all 6 Gold streaming queries (`Trigger.AvailableNow`) against Silver Delta
  * tables and printing row counts + sample rows across all 6 Gold tables.
  */
object GoldSmokeApp {
  def main(args: Array[String]): Unit = {
    StreamingConfig.parseArgs(args.toSeq) match {
      case Left(err) =>
        System.err.println(s"[cuas-gold-smoke] Configuration error: $err")
        sys.exit(1)
      case Right(parsedConfig) =>
        val config = parsedConfig.copy(
          appName = s"${parsedConfig.appName}-gold-smoke",
          triggerMode = StreamingTriggerMode.AvailableNow
        )
        val spark = SparkSessionFactory.create(config)
        try {
          println(
            s"[cuas-gold-smoke] Running all 6 Gold streaming queries (Trigger.AvailableNow) from Silver Delta tables"
          )
          println(
            s"[cuas-gold-smoke] delta=${config.deltaBasePath} checkpoints=${config.checkpointBasePath}"
          )

          GoldAnalyticsJob.runAllAndAwait(spark, config)

          println("\n=== GOLD DELTA TABLE COUNTS ===")
          DeltaTables.allGold.foreach { table =>
            val path = config.deltaTablePath(table)
            val count = spark.read.format("delta").load(path).count()
            println(f"  $table%-28s : $count%d rows  ($path)")
          }

          println("\n=== SAMPLE: gold_policy_comparison ===")
          spark.read
            .format("delta")
            .load(config.deltaTablePath(DeltaTables.GoldPolicyComparison))
            .select(
              "batch_id", "policy_name", "total_engagements", "engaged_count", "unengaged_count",
              "cumulative_shot_cost_usd", "cumulative_residual_risk_usd", "cumulative_expected_loss_usd",
              "avg_p_kill", "cost_savings_vs_highest_pkill_usd", "expected_loss_savings_vs_highest_pkill_usd",
              "signal_jamming_shots", "gps_jamming_shots", "laser_guns_shots",
              "microwave_attack_shots", "burst_shell_shots", "missiles_shots"
            )
            .orderBy("batch_id", "policy_name")
            .show(20, truncate = false)

          println("=== SAMPLE: gold_economic_metrics (cost_aware, top 10) ===")
          spark.read
            .format("delta")
            .load(config.deltaTablePath(DeltaTables.GoldEconomicMetrics))
            .filter(col("policy_name") === "cost_aware")
            .select(
              "track_id", "parent_track_id", "predicted_class", "flight_phase", "weather_regime",
              "swarm_cluster_size", "chosen_countermeasure", "shot_cost_usd", "p_kill",
              "expected_loss_usd", "remaining_inventory_after_shot"
            )
            .orderBy("event_time", "track_id")
            .show(10, truncate = false)

          println("=== SAMPLE: gold_event_statistics ===")
          spark.read
            .format("delta")
            .load(config.deltaTablePath(DeltaTables.GoldEventStatistics))
            .select(
              "window_start", "window_end", "active_track_count", "total_observations",
              "track_split_count", "swarm_track_count", "swarm_cluster_count",
              "transit_tracks", "loiter_tracks", "terminal_dive_tracks",
              "standoff_orbit_tracks", "inbound_missile_tracks", "dominant_weather_regime"
            )
            .orderBy("window_start")
            .show(15, truncate = false)

          println("=== SAMPLE: gold_sensor_statistics (top 10) ===")
          spark.read
            .format("delta")
            .load(config.deltaTablePath(DeltaTables.GoldSensorStatistics))
            .select(
              "window_start", "sensor_type", "weather_regime", "total_observations",
              "missing_observations", "dropout_rate", "speed_mean_mps", "speed_variance",
              "avg_speed_precision", "altitude_mean_meters", "rcs_mean_sqm"
            )
            .orderBy("window_start", "sensor_type")
            .show(10, truncate = false)

          println("=== SAMPLE: gold_pipeline_performance ===")
          spark.read
            .format("delta")
            .load(config.deltaTablePath(DeltaTables.GoldPipelinePerformance))
            .select(
              "batch_id", "window_start", "event_count", "batch_processing_ms",
              "throughput_events_per_sec", "avg_processing_latency_ms",
              "p50_processing_latency_ms", "p95_processing_latency_ms", "p99_processing_latency_ms"
            )
            .orderBy("batch_id", "window_start")
            .show(15, truncate = false)

          println("=== SAMPLE: gold_data_quality ===")
          spark.read
            .format("delta")
            .load(config.deltaTablePath(DeltaTables.GoldDataQuality))
            .select(
              "batch_id", "stream_name", "total_records", "valid_records",
              "quarantined_records", "duplicate_records", "missing_observation_count",
              "late_arrival_count", "valid_rate", "duplicate_rate", "missing_observation_rate"
            )
            .orderBy("batch_id", "stream_name")
            .show(20, truncate = false)
        } finally {
          spark.stop()
        }
    }
  }
}
