package cuas.sim

import cuas.common.models._
import cuas.sim.config.SimulationConfig
import cuas.sim.distributions.{ArchetypeProfiles, SeededRng}
import cuas.sim.generators.{SensorObservationGenerator, SimulationEngine, TrackLifecycle}
import cuas.sim.serialization.{GroundTruthWriter, JsonSerializer}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.time.Instant

class SimulationEngineSpec extends AnyFlatSpec with Matchers {

  private val baseTime: Instant = Instant.parse("2026-04-15T12:00:00Z")

  "SimulationEngine" should "be bit-for-bit reproducible for identical seeds and diverge for different seeds" in {
    val cfgA = SimulationConfig(
      seed = 1337L,
      scenarioId = "repro-test",
      targetTracks = 20,
      ticksPerTrack = 12,
      weatherRegime = WeatherRegime.Clear,
      startTime = baseTime
    )

    val run1 = SimulationEngine.generate(cfgA).fold(fail(_), identity)
    val run2 = SimulationEngine.generate(cfgA).fold(fail(_), identity)
    val runDifferentSeed = SimulationEngine.generate(cfgA.copy(seed = 9999L)).fold(fail(_), identity)

    run1.events should not be empty
    run1.events shouldBe run2.events
    run1.groundTruth shouldBe run2.groundTruth
    run1.summary shouldBe run2.summary

    run1.events.map(JsonSerializer.toJson) shouldBe run2.events.map(JsonSerializer.toJson)
    run1.events should not be runDifferentSeed.events
  }

  it should "emit events in monotonic event-time order across all 5 simulator Kafka topics" in {
    val cfg = SimulationConfig(
      seed = 42L,
      targetTracks = 30,
      ticksPerTrack = 15,
      startTime = baseTime
    )

    val result = SimulationEngine.generate(cfg).fold(fail(_), identity)
    val timestamps = result.events.map(_.eventTime)
    timestamps.sliding(2).foreach {
      case Vector(a, b) => a.isAfter(b) shouldBe false
      case _            => ()
    }

    val expectedTopics = Set(
      KafkaTopics.RadarEvents,
      KafkaTopics.RfEvents,
      KafkaTopics.AcousticEvents,
      KafkaTopics.EoIrEvents,
      KafkaTopics.ResourceEvents
    )
    result.summary.countsByTopic.keySet shouldBe expectedTopics
    expectedTopics.foreach { topic =>
      result.summary.countsByTopic(topic) should be > 0L
    }

    // All 6 countermeasures should appear in resource-events
    val resourceCms = result.events.collect { case r: ResourceEvent => r.countermeasure }.toSet
    resourceCms shouldBe Countermeasure.values.toSet
  }

  "Archetype distributions" should "match Section 6 RCS log-normal tiers, kinematic ranges, and RF profiles" in {
    val rng = new SeededRng(2026L)
    val samples = 1500

    def sampleMedianRcs(a: ThreatArchetype): Double = {
      val draws = Vector.fill(samples)(ArchetypeProfiles.forArchetype(a).rcsLogNormal.sample(rng)).sorted
      draws(samples / 2)
    }

    val fpvRcs     = sampleMedianRcs(ThreatArchetype.LowAltitudeFastFpv)
    val scoutRcs   = sampleMedianRcs(ThreatArchetype.LowRcsRfSilentScout)
    val missileRcs = sampleMedianRcs(ThreatArchetype.SpawnedStandoffMissile)
    val cotsRcs    = sampleMedianRcs(ThreatArchetype.CommercialQuadcopter)
    val loiterRcs  = sampleMedianRcs(ThreatArchetype.LoiteringMunition)
    val carrierRcs = sampleMedianRcs(ThreatArchetype.StandoffStrikeUav)

    fpvRcs should be < scoutRcs
    scoutRcs should be < missileRcs
    missileRcs should be < cotsRcs
    cotsRcs should be < loiterRcs
    loiterRcs should be < carrierRcs

    // Loitering munition phase progression: TRANSIT -> LOITER -> TERMINAL_DIVE with dive acceleration
    val lmSchedule = TrackLifecycle.createSingleSchedule(
      trackId = "trk-lm-test",
      parentTrackId = None,
      archetype = ThreatArchetype.LoiteringMunition,
      spawnStep = 0,
      spawnTime = baseTime,
      totalTicks = 30,
      standoffMissileSpawnProb = 0.0,
      rng = new SeededRng(7L)
    )
    var active = TrackLifecycle.activate(lmSchedule)
    val ticks = (0 until 30).map { i =>
      val (snap, next) = TrackLifecycle.stepTrack(active, baseTime.plusSeconds(i.toLong), 1.0, new SeededRng(100L + i))
      active = next
      snap
    }
    ticks.map(_.phase).distinct shouldBe Vector(FlightPhase.Transit, FlightPhase.Loiter, FlightPhase.TerminalDive)
    val loiterMeanSpd = ticks.filter(_.phase == FlightPhase.Loiter).map(_.speedMps).sum /
      ticks.count(_.phase == FlightPhase.Loiter)
    val diveMeanSpd = ticks.filter(_.phase == FlightPhase.TerminalDive).map(_.speedMps).sum /
      ticks.count(_.phase == FlightPhase.TerminalDive)
    loiterMeanSpd should (be >= 25.0 and be <= 45.0)
    diveMeanSpd should (be >= 60.0 and be <= 110.0)

    // RF-silent scout should emit far fewer active RF observations than commercial quadcopter
    val scoutState = ticks.head.copy(archetype = ThreatArchetype.LowRcsRfSilentScout, rangeMeters = 1500.0, altitudeMeters = 100.0)
    val cotsState  = ticks.head.copy(archetype = ThreatArchetype.CommercialQuadcopter, rangeMeters = 1500.0, altitudeMeters = 100.0)
    val rfRng1 = new SeededRng(55L)
    val rfRng2 = new SeededRng(55L)
    val scoutRfRate = (1 to 400).count { _ =>
      SensorObservationGenerator.generateAll(scoutState, WeatherRegime.Clear, rfRng1).collectFirst { case r: RfEvent => r.rfActive }.get
    }.toDouble / 400.0
    val cotsRfRate = (1 to 400).count { _ =>
      SensorObservationGenerator.generateAll(cotsState, WeatherRegime.Clear, rfRng2).collectFirst { case r: RfEvent => r.rfActive }.get
    }.toDouble / 400.0

    scoutRfRate should be < 0.10
    cotsRfRate should be > 0.85
  }

  "Weather regimes" should "produce measurable noise variance and dropout shifts across sensors" in {
    val cfgBase = SimulationConfig(
      seed = 77L,
      targetTracks = 60,
      ticksPerTrack = 18,
      startTime = baseTime
    )

    val clearRes = SimulationEngine.generate(cfgBase.copy(weatherRegime = WeatherRegime.Clear)).fold(fail(_), identity)
    val fogRes   = SimulationEngine.generate(cfgBase.copy(weatherRegime = WeatherRegime.Fog)).fold(fail(_), identity)
    val windRes  = SimulationEngine.generate(cfgBase.copy(weatherRegime = WeatherRegime.HighWind)).fold(fail(_), identity)
    val stormRes = SimulationEngine.generate(cfgBase.copy(weatherRegime = WeatherRegime.Storm)).fold(fail(_), identity)

    def eoirLosRate(events: Vector[CuasEvent]): Double = {
      val eoir = events.collect { case e: EoIrEvent => e }
      eoir.count(_.lineOfSightClear).toDouble / eoir.size
    }

    def meanRadarSpeedStd(events: Vector[CuasEvent]): Double = {
      val stds = events.collect { case r: RadarEvent if r.speedStdDevMps.isDefined => r.speedStdDevMps.get }
      stds.sum / stds.size
    }

    def meanAmbientDb(events: Vector[CuasEvent]): Double = {
      val dbs = events.collect { case evt: AcousticEvent if evt.ambientNoiseDb.isDefined => evt.ambientNoiseDb.get }
      dbs.sum / dbs.size
    }

    def acousticDetRate(events: Vector[CuasEvent]): Double = {
      val ac = events.collect { case evt: AcousticEvent => evt }
      ac.count(_.detectionAvailable).toDouble / ac.size
    }

    def radarDetRate(events: Vector[CuasEvent]): Double = {
      val rd = events.collect { case r: RadarEvent => r }
      rd.count(_.detectionAvailable).toDouble / rd.size
    }

    // Fog and Storm sharply degrade EO/IR LOS clarity
    eoirLosRate(fogRes.events) should be < (eoirLosRate(clearRes.events) * 0.45)
    eoirLosRate(stormRes.events) should be < (eoirLosRate(clearRes.events) * 0.40)

    // Storm increases radar speed noise stdDev and lowers radar detection rate
    meanRadarSpeedStd(stormRes.events) should be > (meanRadarSpeedStd(clearRes.events) * 1.50)
    radarDetRate(stormRes.events) should be < radarDetRate(clearRes.events)

    // HighWind and Storm raise ambient acoustic noise and reduce acoustic detection rate
    meanAmbientDb(windRes.events) should be > (meanAmbientDb(clearRes.events) + 12.0)
    meanAmbientDb(stormRes.events) should be > (meanAmbientDb(clearRes.events) + 18.0)
    acousticDetRate(stormRes.events) should be < acousticDetRate(clearRes.events)
  }

  "Radar track splits and swarms" should "link child missiles via parentTrackId and group swarm tracks" in {
    val cfg = SimulationConfig(
      seed = 101L,
      targetTracks = 80,
      ticksPerTrack = 20,
      standoffMissileSpawnProb = 1.0,
      startTime = baseTime
    )

    val result = SimulationEngine.generate(cfg).fold(fail(_), identity)

    val carriers = result.groundTruth.filter(_.trueDroneClass == ThreatArchetype.StandoffStrikeUav)
    val missiles = result.groundTruth.filter(_.trueDroneClass == ThreatArchetype.SpawnedStandoffMissile)
    carriers should not be empty
    missiles should not be empty

    val carrierIds = carriers.map(_.trackId).toSet
    missiles.foreach { child =>
      child.parentTrackId shouldBe defined
      carrierIds should contain(child.parentTrackId.get)
      child.initialPhase shouldBe FlightPhase.InboundMissile
    }

    val missileIds = missiles.map(_.trackId).toSet
    val childRadarEvents = result.events.collect { case r: RadarEvent if missileIds.contains(r.trackId) => r }
    childRadarEvents should not be empty
    childRadarEvents.foreach { r =>
      r.parentTrackId shouldBe defined
      carrierIds should contain(r.parentTrackId.get)
    }

    val detectedChildSpeeds = childRadarEvents.flatMap(_.speedMps)
    detectedChildSpeeds should not be empty
    val avgMissileSpeed = detectedChildSpeeds.sum / detectedChildSpeeds.size
    avgMissileSpeed should (be >= 190.0 and be <= 360.0)

    // Verify swarm bursts occurred with >= 5 members per swarm group
    val swarmGroups = result.groundTruth.filter(_.swarmGroupId.isDefined).groupBy(_.swarmGroupId.get)
    swarmGroups should not be empty
    swarmGroups.values.foreach { members =>
      members.size should be >= 5
      members.forall(_.trueDroneClass == ThreatArchetype.CoordinatedSwarm) shouldBe true
    }
  }

  "Ground-truth isolation" should "prevent any ground-truth fields from appearing in serialized Kafka events" in {
    val cfg = SimulationConfig(
      seed = 42L,
      scenarioId = "isolation-check",
      targetTracks = 25,
      ticksPerTrack = 10,
      startTime = baseTime
    )
    val result = SimulationEngine.generate(cfg).fold(fail(_), identity)

    val forbiddenTokens = Seq(
      "true_drone_class",
      "true_cost_usd",
      "true_asset_risk_usd",
      "scenario_id",
      "swarm_group_id",
      "initial_phase",
      "commercial_quadcopter",
      "standoff_strike_uav",
      "spawned_standoff_missile",
      "loitering_munition"
    )

    result.events.foreach { evt =>
      val json = JsonSerializer.toJson(evt)
      forbiddenTokens.foreach { token =>
        withClue(s"Kafka JSON for ${evt.kafkaTopic} leaked token '$token': $json") {
          json should not include token
        }
      }
      json should include(s""""event_id":"${evt.eventId}"""")
      json should include(s""""schema_version":"${CuasEvent.CurrentSchemaVersion}"""")
    }

    // Verify local GroundTruthWriter persists valid JSONL containing ground truth fields
    val tempDir = Files.createTempDirectory("cuas-gt-test")
    val gtFile = tempDir.resolve("gt_test.jsonl")
    val writer = GroundTruthWriter.open(gtFile).fold(fail(_), identity)
    try {
      result.groundTruth.foreach(writer.write)
      writer.flush()
    } finally {
      writer.close()
    }

    val lines = Files.readAllLines(gtFile, StandardCharsets.UTF_8)
    lines.size() shouldBe result.groundTruth.size
    lines.get(0) should include(""""true_drone_class":""")
    lines.get(0) should include(""""true_cost_usd":""")
    lines.get(0) should include(""""scenario_id":"isolation-check"""")
    Files.deleteIfExists(gtFile)
    Files.deleteIfExists(tempDir)
  }

  "SimulationConfig.parseArgs" should "parse valid CLI arguments and reject invalid inputs" in {
    val parsed = SimulationConfig.parseArgs(
      Seq(
        "--seed", "99",
        "--tracks", "50",
        "--ticks-per-track", "30",
        "--weather", "STORM",
        "--scenario-id", "smoke-01",
        "--dry-run"
      )
    )
    parsed shouldBe Right(
      SimulationConfig(
        seed = 99L,
        targetTracks = 50,
        ticksPerTrack = 30,
        weatherRegime = WeatherRegime.Storm,
        scenarioId = "smoke-01",
        dryRun = true
      )
    )

    SimulationConfig.parseArgs(Seq("--tracks", "-5")).isLeft shouldBe true
    SimulationConfig.parseArgs(Seq("--weather", "HURRICANE")).isLeft shouldBe true
    SimulationConfig.parseArgs(Seq("--unknown-flag", "1")).isLeft shouldBe true
  }
}
