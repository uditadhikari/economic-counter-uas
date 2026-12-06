package cuas.stream.gold

import cuas.analytics.economics.ThreatEngagementContext
import cuas.analytics.statistical._
import cuas.common.models.{FlightPhase, WeatherRegime}
import cuas.stream.silver.SilverSensorObservationRow
import org.apache.spark.sql.Encoders
import org.apache.spark.sql.types.StructType

import java.sql.Timestamp

// -----------------------------------------------------------------------------
// Gold Delta Table Row Models (Section 4 of System Architecture)
// -----------------------------------------------------------------------------

/** Windowed active tracks, flight phase counts, track splits, and swarm cluster summaries (`gold_event_statistics`). */
final case class GoldEventStatisticsRow(
  batch_id: Long,
  window_start: Timestamp,
  window_end: Timestamp,
  active_track_count: Long,
  total_observations: Long,
  track_split_count: Long,
  swarm_track_count: Long,
  swarm_cluster_count: Long,
  transit_tracks: Long,
  loiter_tracks: Long,
  terminal_dive_tracks: Long,
  standoff_orbit_tracks: Long,
  inbound_missile_tracks: Long,
  avg_fused_speed_mps: Option[Double],
  avg_fused_altitude_meters: Option[Double],
  dominant_weather_regime: String,
  computed_at: Timestamp
)

/** Distributed Welford monoid statistics per `(window, sensor_type, weather_regime)` (`gold_sensor_statistics`). */
final case class GoldSensorStatisticsRow(
  batch_id: Long,
  window_start: Timestamp,
  window_end: Timestamp,
  sensor_type: String,
  weather_regime: String,
  total_observations: Long,
  valid_detections: Long,
  missing_observations: Long,
  dropout_rate: Double,
  speed_count: Long,
  speed_mean_mps: Option[Double],
  speed_variance: Option[Double],
  speed_std_dev_mps: Option[Double],
  avg_speed_precision: Option[Double],
  altitude_count: Long,
  altitude_mean_meters: Option[Double],
  altitude_variance: Option[Double],
  avg_altitude_precision: Option[Double],
  range_mean_meters: Option[Double],
  rcs_mean_sqm: Option[Double],
  acoustic_spl_mean_db: Option[Double],
  thermal_mean_kelvin: Option[Double],
  computed_at: Timestamp
)

/** Per-engagement simulated defense spend and residual risk across all 3 policies (`gold_economic_metrics`). */
final case class GoldEconomicMetricsRow(
  batch_id: Long,
  policy_name: String,
  track_id: String,
  parent_track_id: Option[String],
  event_time: Timestamp,
  predicted_class: String,
  prediction_confidence: Double,
  flight_phase: String,
  weather_regime: String,
  swarm_cluster_size: Int,
  chosen_countermeasure: Option[String],
  chosen_resource_id: Option[String],
  no_eligible_effector: Boolean,
  shot_cost_usd: Double,
  p_kill: Double,
  collateral_usd: Double,
  residual_risk_usd: Double,
  expected_loss_usd: Double,
  inferred_uas_value_usd: Double,
  inferred_asset_risk_usd: Double,
  cumulative_shot_cost_usd: Double,
  cumulative_residual_risk_usd: Double,
  cumulative_expected_loss_usd: Double,
  remaining_inventory_after_shot: Option[Int],
  computed_at: Timestamp
)

/** Side-by-side economic comparison of `cost_aware` vs. naive baselines (`gold_policy_comparison`). */
final case class GoldPolicyComparisonRow(
  batch_id: Long,
  policy_name: String,
  total_engagements: Long,
  engaged_count: Long,
  unengaged_count: Long,
  cumulative_shot_cost_usd: Double,
  cumulative_residual_risk_usd: Double,
  cumulative_expected_loss_usd: Double,
  avg_shot_cost_usd: Double,
  avg_p_kill: Double,
  cost_savings_vs_highest_pkill_usd: Double,
  expected_loss_savings_vs_highest_pkill_usd: Double,
  cost_savings_vs_fixed_priority_usd: Double,
  expected_loss_savings_vs_fixed_priority_usd: Double,
  signal_jamming_shots: Long,
  gps_jamming_shots: Long,
  laser_guns_shots: Long,
  microwave_attack_shots: Long,
  burst_shell_shots: Long,
  missiles_shots: Long,
  computed_at: Timestamp
)

/** Windowed throughput (events/sec) and processing latency percentiles (`gold_pipeline_performance`). */
final case class GoldPipelinePerformanceRow(
  batch_id: Long,
  window_start: Timestamp,
  window_end: Timestamp,
  event_count: Long,
  batch_processing_ms: Long,
  throughput_events_per_sec: Double,
  avg_processing_latency_ms: Double,
  min_processing_latency_ms: Double,
  p50_processing_latency_ms: Double,
  p95_processing_latency_ms: Double,
  p99_processing_latency_ms: Double,
  max_processing_latency_ms: Double,
  computed_at: Timestamp
)

/** Rolled-up Gold data quality statistics across Silver streams (`gold_data_quality`). */
final case class GoldDataQualityRow(
  batch_id: Long,
  stream_name: String,
  total_records: Long,
  valid_records: Long,
  quarantined_records: Long,
  duplicate_records: Long,
  missing_observation_count: Long,
  late_arrival_count: Long,
  valid_rate: Double,
  quarantine_rate: Double,
  duplicate_rate: Double,
  missing_observation_rate: Double,
  late_arrival_rate: Double,
  avg_ingestion_lag_sec: Double,
  top_quarantine_reason: Option[String],
  computed_at: Timestamp
)

object GoldSchemas {
  val eventStatisticsSchema: StructType     = Encoders.product[GoldEventStatisticsRow].schema
  val sensorStatisticsSchema: StructType    = Encoders.product[GoldSensorStatisticsRow].schema
  val economicMetricsSchema: StructType     = Encoders.product[GoldEconomicMetricsRow].schema
  val policyComparisonSchema: StructType    = Encoders.product[GoldPolicyComparisonRow].schema
  val pipelinePerformanceSchema: StructType = Encoders.product[GoldPipelinePerformanceRow].schema
  val dataQualitySchema: StructType         = Encoders.product[GoldDataQualityRow].schema
}

// -----------------------------------------------------------------------------
// Stateful Per-Track Multi-Sensor Fusion Accumulator (Pure & Deterministic)
// -----------------------------------------------------------------------------

/** Immutable per-`track_id` state fusing asynchronous radar, RF, acoustic, and EO/IR arrivals. */
final case class TrackAccumulatorState(
  trackId: String,
  parentTrackId: Option[String] = None,
  lastEventTimeMs: Long = 0L,
  weatherRegime: WeatherRegime = WeatherRegime.Clear,
  // Radar latest
  radarRangeMeters: Option[Double] = None,
  radarAzimuthDeg: Option[Double] = None,
  radarAltitudeMeters: Option[Double] = None,
  radarAltitudeStdMeters: Option[Double] = None,
  radarSpeedMps: Option[Double] = None,
  radarSpeedStdMps: Option[Double] = None,
  radarRadialVelMps: Option[Double] = None,
  radarAngularRate: Option[Double] = None,
  radarRcsSqm: Option[Double] = None,
  // RF latest
  rfActive: Option[Boolean] = None,
  rfCenterFreqMhz: Option[Double] = None,
  rfGnssReliance: Option[Double] = None,
  rfElintDetected: Option[Boolean] = None,
  // Acoustic latest
  acousticSplDb: Option[Double] = None,
  acousticFreqHz: Option[Double] = None,
  acousticHarmonicIdx: Option[Double] = None,
  acousticRangeMeters: Option[Double] = None,
  acousticRangeStdMeters: Option[Double] = None,
  // EO/IR latest
  eoirLosClear: Option[Boolean] = None,
  eoirThermalK: Option[Double] = None,
  eoirOpticalConf: Option[Double] = None,
  eoirSpeedMps: Option[Double] = None,
  eoirSpeedStdMps: Option[Double] = None,
  eoirAltitudeMeters: Option[Double] = None,
  eoirAltitudeStdMeters: Option[Double] = None,
  eoirAngularSizeMrad: Option[Double] = None,
  eoirGroupCount: Option[Int] = None,
  // Phase tracking
  currentPhase: FlightPhase = FlightPhase.Transit,
  previousAltitudeMeters: Option[Double] = None,
  engagedPhases: Set[FlightPhase] = Set.empty,
  observationCount: Long = 0L
) {
  def update(obs: SilverSensorObservationRow): TrackAccumulatorState = {
    val parsedWeather = obs.weather_regime
      .flatMap(raw => WeatherRegime.fromCode(raw).toOption)
      .getOrElse(weatherRegime)

    val mergedParent = obs.parent_track_id.orElse(parentTrackId)
    val nextTime = math.max(lastEventTimeMs, obs.event_time.getTime)

    val withModality = obs.sensor_type match {
      case "radar" =>
        copy(
          parentTrackId = mergedParent,
          lastEventTimeMs = nextTime,
          weatherRegime = parsedWeather,
          radarRangeMeters = obs.range_meters.orElse(radarRangeMeters),
          radarAzimuthDeg = obs.azimuth_deg.orElse(radarAzimuthDeg),
          radarAltitudeMeters = obs.altitude_meters.orElse(radarAltitudeMeters),
          radarAltitudeStdMeters = obs.altitude_std_dev_meters.orElse(radarAltitudeStdMeters),
          radarSpeedMps = obs.speed_mps.orElse(radarSpeedMps),
          radarSpeedStdMps = obs.speed_std_dev_mps.orElse(radarSpeedStdMps),
          radarRadialVelMps = obs.radial_velocity_mps.orElse(radarRadialVelMps),
          radarAngularRate = obs.angular_rate_deg_per_sec.orElse(radarAngularRate),
          radarRcsSqm = obs.rcs_sqm.orElse(radarRcsSqm),
          observationCount = observationCount + 1L
        )

      case "rf" =>
        copy(
          parentTrackId = mergedParent,
          lastEventTimeMs = nextTime,
          weatherRegime = parsedWeather,
          rfActive = obs.rf_active.orElse(rfActive),
          rfCenterFreqMhz = obs.center_frequency_mhz.orElse(rfCenterFreqMhz),
          rfGnssReliance = obs.gnss_reliance_score.orElse(rfGnssReliance),
          rfElintDetected = obs.elint_emitter_detected.orElse(rfElintDetected),
          observationCount = observationCount + 1L
        )

      case "acoustic" =>
        copy(
          parentTrackId = mergedParent,
          lastEventTimeMs = nextTime,
          weatherRegime = parsedWeather,
          acousticSplDb = obs.sound_pressure_level_db.orElse(acousticSplDb),
          acousticFreqHz = obs.fundamental_freq_hz.orElse(acousticFreqHz),
          acousticHarmonicIdx = obs.harmonic_index.orElse(acousticHarmonicIdx),
          acousticRangeMeters = obs.range_meters.orElse(acousticRangeMeters),
          acousticRangeStdMeters = obs.range_std_dev_meters.orElse(acousticRangeStdMeters),
          observationCount = observationCount + 1L
        )

      case "eoir" =>
        copy(
          parentTrackId = mergedParent,
          lastEventTimeMs = nextTime,
          weatherRegime = parsedWeather,
          eoirLosClear = obs.line_of_sight_clear.orElse(eoirLosClear),
          eoirThermalK = obs.thermal_signature_kelvin.orElse(eoirThermalK),
          eoirOpticalConf = obs.optical_confidence.orElse(eoirOpticalConf),
          eoirSpeedMps = obs.speed_mps.orElse(eoirSpeedMps),
          eoirSpeedStdMps = obs.speed_std_dev_mps.orElse(eoirSpeedStdMps),
          eoirAltitudeMeters = obs.altitude_meters.orElse(eoirAltitudeMeters),
          eoirAltitudeStdMeters = obs.altitude_std_dev_meters.orElse(eoirAltitudeStdMeters),
          eoirAngularSizeMrad = obs.apparent_angular_size_mrad.orElse(eoirAngularSizeMrad),
          eoirGroupCount = obs.estimated_group_count.orElse(eoirGroupCount),
          observationCount = observationCount + 1L
        )

      case _ =>
        copy(
          parentTrackId = mergedParent,
          lastEventTimeMs = nextTime,
          weatherRegime = parsedWeather,
          observationCount = observationCount + 1L
        )
    }

    val fusedSpeed = SensorFusion.fuseSpeed(
      withModality.radarSpeedMps,
      withModality.radarSpeedStdMps,
      withModality.eoirSpeedMps,
      withModality.eoirSpeedStdMps,
      withModality.weatherRegime
    )
    val fusedAlt = SensorFusion.fuseAltitude(
      withModality.radarAltitudeMeters,
      withModality.radarAltitudeStdMeters,
      withModality.eoirAltitudeMeters,
      withModality.eoirAltitudeStdMeters,
      withModality.weatherRegime
    )
    val fusedRange = SensorFusion.fuseRange(
      withModality.radarRangeMeters,
      withModality.acousticRangeMeters,
      withModality.acousticRangeStdMeters,
      withModality.weatherRegime
    )

    val nextPhase = TrackPhaseDetector.detectPhase(
      parentTrackId = withModality.parentTrackId,
      speedMps = fusedSpeed.map(_.mean),
      altitudeMeters = fusedAlt.map(_.mean),
      rangeMeters = fusedRange.map(_.mean),
      radialVelocityMps = withModality.radarRadialVelMps,
      previousPhase = if (observationCount > 0L) Some(currentPhase) else None,
      previousAltitudeMeters = previousAltitudeMeters
    )

    withModality.copy(
      currentPhase = nextPhase,
      previousAltitudeMeters = fusedAlt.map(_.mean).orElse(previousAltitudeMeters)
    )
  }

  def toFusedFeatures(swarmClusterSize: Int): FusedTrackFeatures = {
    val speedEst = SensorFusion.fuseSpeed(
      radarSpeedMps, radarSpeedStdMps, eoirSpeedMps, eoirSpeedStdMps, weatherRegime
    )
    val altEst = SensorFusion.fuseAltitude(
      radarAltitudeMeters, radarAltitudeStdMeters, eoirAltitudeMeters, eoirAltitudeStdMeters, weatherRegime
    )
    val rangeEst = SensorFusion.fuseRange(
      radarRangeMeters, acousticRangeMeters, acousticRangeStdMeters, weatherRegime
    )

    FusedTrackFeatures(
      trackId = trackId,
      parentTrackId = parentTrackId,
      weatherRegime = weatherRegime,
      speedEstimate = speedEst,
      altitudeEstimate = altEst,
      rangeEstimate = rangeEst,
      azimuthDeg = radarAzimuthDeg,
      radialVelocityMps = radarRadialVelMps,
      angularRateDegPerSec = radarAngularRate,
      rcsSqm = radarRcsSqm,
      rfActive = rfActive,
      centerFrequencyMhz = rfCenterFreqMhz,
      gnssRelianceScore = rfGnssReliance,
      elintEmitterDetected = rfElintDetected,
      soundPressureLevelDb = acousticSplDb,
      fundamentalFreqHz = acousticFreqHz,
      harmonicIndex = acousticHarmonicIdx,
      lineOfSightClear = eoirLosClear,
      thermalSignatureKelvin = eoirThermalK,
      opticalConfidence = eoirOpticalConf,
      apparentAngularSizeMrad = eoirAngularSizeMrad,
      estimatedGroupCount = eoirGroupCount,
      swarmClusterSize = swarmClusterSize
    )
  }

  def toSpatialPoint: Option[TrackSpatialPoint] = {
    val rangeOpt = SensorFusion
      .fuseRange(radarRangeMeters, acousticRangeMeters, acousticRangeStdMeters, weatherRegime)
      .map(_.mean)
    val altOpt = SensorFusion
      .fuseAltitude(radarAltitudeMeters, radarAltitudeStdMeters, eoirAltitudeMeters, eoirAltitudeStdMeters, weatherRegime)
      .map(_.mean)
    for {
      r  <- rangeOpt
      az <- radarAzimuthDeg
      al <- altOpt
    } yield TrackSpatialPoint(trackId, lastEventTimeMs, r, az, al)
  }

  def toEngagementContext(swarmClusterSize: Int): Option[ThreatEngagementContext] = {
    val features = toFusedFeatures(swarmClusterSize)
    for {
      r <- features.rangeEstimate.map(_.mean)
      a <- features.altitudeEstimate.map(_.mean)
      s <- features.speedEstimate.map(_.mean)
    } yield {
      val inference = BayesianThreatClassifier.classify(features)
      ThreatEngagementContext(
        trackId = trackId,
        parentTrackId = parentTrackId,
        eventTimeEpochMs = lastEventTimeMs,
        rangeMeters = r,
        altitudeMeters = a,
        speedMps = s,
        flightPhase = currentPhase,
        weatherRegime = weatherRegime,
        lineOfSightClear = eoirLosClear,
        rfActive = rfActive,
        gnssRelianceScore = rfGnssReliance,
        swarmClusterSize = features.effectiveGroupSize,
        inference = inference
      )
    }
  }
}

/** Pure helper fusing a batch of Silver observations into updated track states and engagement triggers. */
object TrackEngagementExtractor {

  /** Fuse incoming observations into `priorTracks`, detect swarms, and emit engagement contexts
    * when a track achieves initial multi-sensor kinematic lock or transitions into a new flight phase.
    */
  def processBatch(
    observations: Seq[SilverSensorObservationRow],
    priorTracks: Map[String, TrackAccumulatorState],
    minObservationsForInitialLock: Int = 4
  ): (Vector[ThreatEngagementContext], Map[String, TrackAccumulatorState], SwarmClusterSummary) = {
    val ordered = observations.sortBy(o => (o.event_time.getTime, o.event_id))

    // Precompute spatial-temporal swarm clusters across active tracks in this batch
    val previewTracks = ordered.foldLeft(priorTracks) { (acc, obs) =>
      val prev = acc.getOrElse(obs.track_id, TrackAccumulatorState(trackId = obs.track_id))
      acc.updated(obs.track_id, prev.update(obs))
    }
    val activeTrackIds = ordered.map(_.track_id).toSet
    val spatialPoints = activeTrackIds.toVector.flatMap(id => previewTracks.get(id).flatMap(_.toSpatialPoint))
    val swarmSummary = TrackPhaseDetector.detectSwarms(spatialPoints)

    // Replay chronologically so intra-batch phase transitions (e.g. LOITER -> TERMINAL_DIVE) also emit adaptations
    val contextsBuilder = Vector.newBuilder[ThreatEngagementContext]
    var tracks = priorTracks

    ordered.foreach { obs =>
      val prev = tracks.getOrElse(obs.track_id, TrackAccumulatorState(trackId = obs.track_id))
      val updated = prev.update(obs)
      val hasEnoughEvidence =
        updated.observationCount >= minObservationsForInitialLock.toLong || updated.parentTrackId.isDefined
      val isNewPhase = !updated.engagedPhases.contains(updated.currentPhase)

      if (hasEnoughEvidence && isNewPhase) {
        val clusterSize = swarmSummary.clusterSizeByTrack.getOrElse(obs.track_id, 1)
        updated.toEngagementContext(clusterSize) match {
          case Some(ctx) =>
            contextsBuilder += ctx
            tracks = tracks.updated(
              obs.track_id,
              updated.copy(engagedPhases = updated.engagedPhases + updated.currentPhase)
            )
          case None =>
            tracks = tracks.updated(obs.track_id, updated)
        }
      } else {
        tracks = tracks.updated(obs.track_id, updated)
      }
    }

    (contextsBuilder.result(), tracks, swarmSummary)
  }
}
