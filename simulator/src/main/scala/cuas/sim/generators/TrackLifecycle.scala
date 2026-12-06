package cuas.sim.generators

import cuas.common.models.{FlightPhase, GroundTruthRecord, ThreatArchetype}
import cuas.sim.config.SimulationConfig
import cuas.sim.distributions.{ArchetypeProfile, ArchetypeProfiles, SeededRng}

import java.time.Instant

/** Immutable kinematic state of an active aerial track at a single simulation tick. */
final case class TrackTickState(
  trackId: String,
  parentTrackId: Option[String],
  archetype: ThreatArchetype,
  phase: FlightPhase,
  tickIndex: Int,
  totalTicks: Int,
  eventTime: Instant,
  rangeMeters: Double,
  azimuthDeg: Double,
  altitudeMeters: Double,
  speedMps: Double,
  radialVelocityMps: Double,
  headingDeg: Double,
  angularRateDegPerSec: Double,
  trueRcsSqm: Double,
  swarmSizeHint: Option[Int]
) {
  def slantRangeMeters: Double =
    math.hypot(rangeMeters, altitudeMeters)

  def elevationDeg: Double =
    math.toDegrees(math.atan2(altitudeMeters, math.max(1.0, rangeMeters)))
}

/** Mutable-free track specification scheduled to enter the airspace at `spawnStep`. */
final case class TrackSchedule(
  trackId: String,
  parentTrackId: Option[String],
  archetype: ThreatArchetype,
  spawnStep: Int,
  spawnTime: Instant,
  totalTicks: Int,
  initialRangeMeters: Double,
  initialAzimuthDeg: Double,
  initialAltitudeMeters: Double,
  cruiseSpeedMps: Double,
  diveSpeedMps: Option[Double],
  trueRcsSqm: Double,
  trueCostUsd: Double,
  trueAssetRiskUsd: Double,
  swarmGroupId: Option[String],
  swarmSizeHint: Option[Int],
  splitAtTick: Option[Int],
  numChildMissiles: Int
) {
  def toGroundTruth(scenarioId: String, seed: Long): GroundTruthRecord =
    GroundTruthRecord(
      trackId = trackId,
      parentTrackId = parentTrackId,
      scenarioId = scenarioId,
      trueDroneClass = archetype,
      trueCostUsd = trueCostUsd,
      trueAssetRiskUsd = trueAssetRiskUsd,
      initialPhase = ArchetypeProfiles.forArchetype(archetype).initialPhase,
      spawnTime = spawnTime,
      swarmGroupId = swarmGroupId,
      seed = seed
    )
}

/** Live per-track state advanced one tick at a time inside the streaming simulation loop. */
final case class ActiveTrack(
  schedule: TrackSchedule,
  tickIndex: Int,
  rangeMeters: Double,
  azimuthDeg: Double,
  altitudeMeters: Double,
  speedMps: Double,
  headingDeg: Double,
  phase: FlightPhase
) {
  def isFinished: Boolean = tickIndex >= schedule.totalTicks
}

object TrackLifecycle {

  private def normalizeAngle(deg: Double): Double = {
    val mod = deg % 360.0
    if (mod < 0.0) mod + 360.0 else mod
  }

  private def stepToInstant(startTime: Instant, step: Int, tickIntervalSec: Double): Instant =
    startTime.plusMillis(math.round(step * tickIntervalSec * 1000.0))

  /** Build the initial scheduled waves of root tracks (single threats + Poisson swarm bursts). */
  def planRootTracks(config: SimulationConfig, rng: SeededRng): Vector[TrackSchedule] = {
    val builder = Vector.newBuilder[TrackSchedule]
    var trackCounter = 0
    var swarmCounter = 0
    var currentTimeSec = 0.0

    while (trackCounter < config.targetTracks) {
      val archetype = rng.nextCategorical(ArchetypeProfiles.rootSpawnWeights)
      val spawnStep = math.max(0, math.floor(currentTimeSec / config.tickIntervalSec).toInt)
      val spawnTime = stepToInstant(config.startTime, spawnStep, config.tickIntervalSec)

      archetype match {
        case ThreatArchetype.CoordinatedSwarm =>
          val remainingBudget = config.targetTracks - trackCounter
          val desiredSwarmSize = rng.nextBoundedPoisson(config.swarmMeanSize, 5, 25)
          val swarmSize =
            if (remainingBudget >= 5) math.min(desiredSwarmSize, remainingBudget)
            else desiredSwarmSize
          swarmCounter += 1
          val swarmId = f"swarm-$swarmCounter%04d"
          val profile = ArchetypeProfiles.forArchetype(ThreatArchetype.CoordinatedSwarm)
          val centroidRange = rng.nextUniform(profile.initialRangeMinMeters, profile.initialRangeMaxMeters)
          val centroidAz = rng.nextUniform(0.0, 360.0)
          val centroidAlt = profile.altitudeMeters.sample(rng)
          val centroidSpeed = profile.baseSpeedMps.sample(rng)

          var member = 0
          while (member < swarmSize) {
            trackCounter += 1
            val trackId = f"trk-$trackCounter%06d"
            val r = math.max(400.0, centroidRange + rng.nextGaussian(0.0, 45.0))
            val az = normalizeAngle(centroidAz + rng.nextGaussian(0.0, 2.5))
            val alt = math.max(
              profile.altitudeMeters.min,
              math.min(profile.altitudeMeters.max, centroidAlt + rng.nextGaussian(0.0, 15.0))
            )
            val spd = math.max(
              profile.baseSpeedMps.min,
              math.min(profile.baseSpeedMps.max, centroidSpeed + rng.nextGaussian(0.0, 2.0))
            )
            builder += TrackSchedule(
              trackId = trackId,
              parentTrackId = None,
              archetype = ThreatArchetype.CoordinatedSwarm,
              spawnStep = spawnStep,
              spawnTime = spawnTime,
              totalTicks = config.ticksPerTrack,
              initialRangeMeters = r,
              initialAzimuthDeg = az,
              initialAltitudeMeters = alt,
              cruiseSpeedMps = spd,
              diveSpeedMps = profile.diveSpeedMps.map(_.sample(rng)),
              trueRcsSqm = profile.rcsLogNormal.sample(rng),
              trueCostUsd = profile.costUsd.sample(rng),
              trueAssetRiskUsd = profile.assetRiskUsd,
              swarmGroupId = Some(swarmId),
              swarmSizeHint = Some(swarmSize),
              splitAtTick = None,
              numChildMissiles = 0
            )
            member += 1
          }

        case other =>
          trackCounter += 1
          val trackId = f"trk-$trackCounter%06d"
          builder += createSingleSchedule(
            trackId = trackId,
            parentTrackId = None,
            archetype = other,
            spawnStep = spawnStep,
            spawnTime = spawnTime,
            totalTicks = config.ticksPerTrack,
            standoffMissileSpawnProb = config.standoffMissileSpawnProb,
            rng = rng
          )
      }

      val interArrivalSec = rng.nextExponential(config.waveArrivalRatePerSec)
      currentTimeSec += interArrivalSec
    }

    builder.result().sortBy(s => (s.spawnStep, s.trackId))
  }

  /** Construct a single-track schedule for any specific archetype (useful in tests too). */
  def createSingleSchedule(
    trackId: String,
    parentTrackId: Option[String],
    archetype: ThreatArchetype,
    spawnStep: Int,
    spawnTime: Instant,
    totalTicks: Int,
    standoffMissileSpawnProb: Double,
    rng: SeededRng
  ): TrackSchedule = {
    val profile: ArchetypeProfile = ArchetypeProfiles.forArchetype(archetype)
    val initialRange = rng.nextUniform(profile.initialRangeMinMeters, profile.initialRangeMaxMeters)
    val initialAz = rng.nextUniform(0.0, 360.0)
    val initialAlt = profile.altitudeMeters.sample(rng)
    val cruiseSpeed = profile.baseSpeedMps.sample(rng)

    val (splitTickOpt, childCount) = archetype match {
      case ThreatArchetype.StandoffStrikeUav
          if totalTicks >= 6 && rng.nextBernoulli(standoffMissileSpawnProb) =>
        val minTick = math.max(2, (totalTicks * 0.40).toInt)
        val maxTick = math.max(minTick, math.min(totalTicks - 3, (totalTicks * 0.65).toInt))
        val tick = if (maxTick <= minTick) minTick else minTick + rng.nextInt(maxTick - minTick + 1)
        val count = if (rng.nextBernoulli(0.25)) 2 else 1
        (Some(tick), count)
      case _ =>
        (None, 0)
    }

    TrackSchedule(
      trackId = trackId,
      parentTrackId = parentTrackId,
      archetype = archetype,
      spawnStep = spawnStep,
      spawnTime = spawnTime,
      totalTicks = totalTicks,
      initialRangeMeters = initialRange,
      initialAzimuthDeg = initialAz,
      initialAltitudeMeters = initialAlt,
      cruiseSpeedMps = cruiseSpeed,
      diveSpeedMps = profile.diveSpeedMps.map(_.sample(rng)),
      trueRcsSqm = profile.rcsLogNormal.sample(rng),
      trueCostUsd = profile.costUsd.sample(rng),
      trueAssetRiskUsd = profile.assetRiskUsd,
      swarmGroupId = None,
      swarmSizeHint = None,
      splitAtTick = splitTickOpt,
      numChildMissiles = childCount
    )
  }

  /** Create a child `SpawnedStandoffMissile` schedule from a parent `StandoffStrikeUav` track state. */
  def spawnChildMissile(
    childTrackId: String,
    parent: ActiveTrack,
    spawnStep: Int,
    spawnTime: Instant,
    missileTicks: Int,
    rng: SeededRng
  ): TrackSchedule = {
    val profile = ArchetypeProfiles.forArchetype(ThreatArchetype.SpawnedStandoffMissile)
    val initialAlt = math.max(
      profile.altitudeMeters.min,
      math.min(profile.altitudeMeters.max, parent.altitudeMeters * 0.85)
    )
    TrackSchedule(
      trackId = childTrackId,
      parentTrackId = Some(parent.schedule.trackId),
      archetype = ThreatArchetype.SpawnedStandoffMissile,
      spawnStep = spawnStep,
      spawnTime = spawnTime,
      totalTicks = math.max(5, missileTicks),
      initialRangeMeters = math.max(1500.0, parent.rangeMeters),
      initialAzimuthDeg = normalizeAngle(parent.azimuthDeg + rng.nextGaussian(0.0, 0.4)),
      initialAltitudeMeters = initialAlt,
      cruiseSpeedMps = profile.baseSpeedMps.sample(rng),
      diveSpeedMps = None,
      trueRcsSqm = profile.rcsLogNormal.sample(rng),
      trueCostUsd = profile.costUsd.sample(rng),
      trueAssetRiskUsd = profile.assetRiskUsd,
      swarmGroupId = None,
      swarmSizeHint = None,
      splitAtTick = None,
      numChildMissiles = 0
    )
  }

  def activate(schedule: TrackSchedule): ActiveTrack =
    ActiveTrack(
      schedule = schedule,
      tickIndex = 0,
      rangeMeters = schedule.initialRangeMeters,
      azimuthDeg = schedule.initialAzimuthDeg,
      altitudeMeters = schedule.initialAltitudeMeters,
      speedMps = schedule.cruiseSpeedMps,
      headingDeg = normalizeAngle(schedule.initialAzimuthDeg + 180.0),
      phase = ArchetypeProfiles.forArchetype(schedule.archetype).initialPhase
    )

  /** Determine flight phase from archetype and normalized progress `[0, 1]`. */
  def phaseForProgress(archetype: ThreatArchetype, progress: Double): FlightPhase =
    archetype match {
      case ThreatArchetype.CommercialQuadcopter =>
        FlightPhase.Transit
      case ThreatArchetype.LowRcsRfSilentScout =>
        if (progress < 0.45) FlightPhase.Transit else FlightPhase.Loiter
      case ThreatArchetype.LowAltitudeFastFpv =>
        if (progress < 0.65) FlightPhase.Transit else FlightPhase.TerminalDive
      case ThreatArchetype.LoiteringMunition =>
        if (progress < 0.30) FlightPhase.Transit
        else if (progress < 0.70) FlightPhase.Loiter
        else FlightPhase.TerminalDive
      case ThreatArchetype.CoordinatedSwarm =>
        if (progress < 0.75) FlightPhase.Transit else FlightPhase.TerminalDive
      case ThreatArchetype.StandoffStrikeUav =>
        if (progress < 0.25) FlightPhase.Transit else FlightPhase.StandoffOrbit
      case ThreatArchetype.SpawnedStandoffMissile =>
        FlightPhase.InboundMissile
    }

  /** Advance an active track by one simulation tick and return `(tickSnapshot, nextActiveTrack)`. */
  def stepTrack(
    track: ActiveTrack,
    eventTime: Instant,
    dtSec: Double,
    rng: SeededRng
  ): (TrackTickState, ActiveTrack) = {
    val sched = track.schedule
    val profile = ArchetypeProfiles.forArchetype(sched.archetype)
    val progress =
      if (sched.totalTicks <= 1) 1.0
      else track.tickIndex.toDouble / (sched.totalTicks - 1).toDouble

    val nextPhase = phaseForProgress(sched.archetype, progress)

    val (targetSpeed, radialVel, azRateDegPerSec, altRateMps) = nextPhase match {
      case FlightPhase.Transit =>
        val spd = sched.cruiseSpeedMps + rng.nextGaussian(0.0, 0.8)
        val clamped = math.max(profile.baseSpeedMps.min, math.min(profile.baseSpeedMps.max, spd))
        val closing = -clamped * 0.85
        val azRate = rng.nextGaussian(0.0, 0.4)
        val altRate = rng.nextGaussian(0.0, 0.6)
        (clamped, closing, azRate, altRate)

      case FlightPhase.Loiter =>
        val spd = sched.cruiseSpeedMps * 0.94 + rng.nextGaussian(0.0, 0.8)
        val clamped = math.max(profile.baseSpeedMps.min, math.min(profile.baseSpeedMps.max, spd))
        val closing = rng.nextGaussian(0.0, 2.0)
        val azRate = 1.8 + rng.nextGaussian(0.0, 0.3)
        val altRate = rng.nextGaussian(0.0, 1.0)
        (clamped, closing, azRate, altRate)

      case FlightPhase.TerminalDive =>
        val diveTarget = sched.diveSpeedMps.getOrElse(sched.cruiseSpeedMps * 1.4)
        val minSpd = profile.diveSpeedMps.map(_.min).getOrElse(profile.baseSpeedMps.min)
        val maxSpd = profile.diveSpeedMps.map(_.max).getOrElse(profile.baseSpeedMps.max)
        val spd = math.max(minSpd, math.min(maxSpd, diveTarget + rng.nextGaussian(0.0, 1.5)))
        val closing = -spd * 0.95
        val azRate = rng.nextGaussian(0.0, 0.6)
        val altRate = -math.max(4.0, (track.altitudeMeters - profile.altitudeMeters.min) * 0.14)
        (spd, closing, azRate, altRate)

      case FlightPhase.StandoffOrbit =>
        val spd = math.max(
          profile.baseSpeedMps.min,
          math.min(profile.baseSpeedMps.max, sched.cruiseSpeedMps + rng.nextGaussian(0.0, 1.0))
        )
        val closing = rng.nextGaussian(0.0, 3.0)
        val azRate = 0.65 + rng.nextGaussian(0.0, 0.12)
        val altRate = rng.nextGaussian(0.0, 2.0)
        (spd, closing, azRate, altRate)

      case FlightPhase.InboundMissile =>
        val spd = math.max(
          profile.baseSpeedMps.min,
          math.min(profile.baseSpeedMps.max, sched.cruiseSpeedMps + rng.nextGaussian(0.0, 3.0))
        )
        val closing = -spd * 0.98
        val azRate = rng.nextGaussian(0.0, 0.25)
        val remainingTicks = math.max(1, sched.totalTicks - track.tickIndex)
        val altRate = -math.max(5.0, (track.altitudeMeters - 80.0) / remainingTicks.toDouble)
        (spd, closing, azRate, altRate)
    }

    val nextRange = math.max(80.0, track.rangeMeters + radialVel * dtSec)
    val nextAz = normalizeAngle(track.azimuthDeg + azRateDegPerSec * dtSec)
    val nextAlt = math.max(
      profile.altitudeMeters.min,
      math.min(profile.altitudeMeters.max, track.altitudeMeters + altRateMps * dtSec)
    )
    val nextHeading = nextPhase match {
      case FlightPhase.Loiter | FlightPhase.StandoffOrbit =>
        normalizeAngle(nextAz + 90.0)
      case _ =>
        normalizeAngle(nextAz + 180.0)
    }

    val angularRateMag = math.abs(azRateDegPerSec) +
      (if (sched.archetype == ThreatArchetype.LowAltitudeFastFpv) math.abs(targetSpeed / math.max(200.0, nextRange)) * 57.3
       else 0.0)

    val snapshot = TrackTickState(
      trackId = sched.trackId,
      parentTrackId = sched.parentTrackId,
      archetype = sched.archetype,
      phase = nextPhase,
      tickIndex = track.tickIndex,
      totalTicks = sched.totalTicks,
      eventTime = eventTime,
      rangeMeters = nextRange,
      azimuthDeg = nextAz,
      altitudeMeters = nextAlt,
      speedMps = targetSpeed,
      radialVelocityMps = radialVel,
      headingDeg = nextHeading,
      angularRateDegPerSec = angularRateMag,
      trueRcsSqm = sched.trueRcsSqm,
      swarmSizeHint = sched.swarmSizeHint
    )

    val advanced = track.copy(
      tickIndex = track.tickIndex + 1,
      rangeMeters = nextRange,
      azimuthDeg = nextAz,
      altitudeMeters = nextAlt,
      speedMps = targetSpeed,
      headingDeg = nextHeading,
      phase = nextPhase
    )

    (snapshot, advanced)
  }
}
