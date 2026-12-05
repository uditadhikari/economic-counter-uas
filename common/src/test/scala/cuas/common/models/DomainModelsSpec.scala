package cuas.common.models

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant

class DomainModelsSpec extends AnyFlatSpec with Matchers {

  private val sampleTime: Instant = Instant.parse("2026-04-15T12:00:00Z")

  "SensorType" should "define all four sensor modalities with unique round-trip codes" in {
    SensorType.values should contain theSameElementsAs Seq(
      SensorType.Radar,
      SensorType.RfElint,
      SensorType.Acoustic,
      SensorType.EoIr
    )
    SensorType.values.map(_.code).distinct should have size 4

    SensorType.values.foreach { sensor =>
      SensorType.fromCode(sensor.code) shouldBe Right(sensor)
      SensorType.fromCode(s"  ${sensor.code.toUpperCase}  ") shouldBe Right(sensor)
    }
    SensorType.fromCode("lidar").isLeft shouldBe true
    SensorType.fromCode("").isLeft shouldBe true
  }

  "ThreatArchetype" should "define all seven archetypes from Section 6 with unique round-trip codes" in {
    ThreatArchetype.values should have size 7
    ThreatArchetype.values should contain theSameElementsAs Seq(
      ThreatArchetype.CommercialQuadcopter,
      ThreatArchetype.LowRcsRfSilentScout,
      ThreatArchetype.LowAltitudeFastFpv,
      ThreatArchetype.LoiteringMunition,
      ThreatArchetype.CoordinatedSwarm,
      ThreatArchetype.StandoffStrikeUav,
      ThreatArchetype.SpawnedStandoffMissile
    )
    ThreatArchetype.values.map(_.code).distinct should have size 7

    ThreatArchetype.values.foreach { archetype =>
      archetype.displayName should not be empty
      ThreatArchetype.fromCode(archetype.code) shouldBe Right(archetype)
      ThreatArchetype.fromCode(archetype.code.toUpperCase) shouldBe Right(archetype)
    }
    ThreatArchetype.fromCode("unknown_uav").isLeft shouldBe true
  }

  "FlightPhase" should "define all five canonical flight phases with round-trip parsing" in {
    FlightPhase.values should contain theSameElementsAs Seq(
      FlightPhase.Transit,
      FlightPhase.Loiter,
      FlightPhase.TerminalDive,
      FlightPhase.StandoffOrbit,
      FlightPhase.InboundMissile
    )
    FlightPhase.values.map(_.code).distinct should have size 5

    FlightPhase.values.foreach { phase =>
      FlightPhase.fromCode(phase.code) shouldBe Right(phase)
      FlightPhase.fromCode(phase.code.toLowerCase) shouldBe Right(phase)
    }
    FlightPhase.fromCode("LANDING").isLeft shouldBe true
  }

  "Countermeasure" should "define all six required countermeasures with exact canonical codes" in {
    Countermeasure.values should have size 6
    Countermeasure.values.map(_.code) should contain theSameElementsAs Seq(
      "microwave_attack",
      "burst_shell",
      "missiles",
      "laser_guns",
      "gps_jamming",
      "signal_jamming"
    )

    Countermeasure.values.foreach { cm =>
      cm.displayName should not be empty
      Countermeasure.fromCode(cm.code) shouldBe Right(cm)
      Countermeasure.fromCode(cm.code.toUpperCase) shouldBe Right(cm)
    }
    Countermeasure.fromCode("net_gun").isLeft shouldBe true
  }

  "WeatherRegime" should "define all discrete regimes with round-trip parsing" in {
    WeatherRegime.values.map(_.code).distinct should have size WeatherRegime.values.size
    WeatherRegime.values.foreach { regime =>
      WeatherRegime.fromCode(regime.code) shouldBe Right(regime)
      WeatherRegime.fromCode(regime.code.toLowerCase) shouldBe Right(regime)
    }
    WeatherRegime.fromCode("TORNADO").isLeft shouldBe true
  }

  "Kafka event models" should "cover all six streams with envelope fields, keys, and nullable Options" in {
    val radar = RadarEvent(
      eventId = "evt-radar-1",
      eventTime = sampleTime,
      sourceId = "radar-north-1",
      trackId = "trk-1002",
      parentTrackId = Some("trk-1001"),
      rangeMeters = Some(4200.0),
      altitudeMeters = Some(1200.0),
      speedMps = Some(265.0),
      rcsSqm = Some(0.03),
      speedStdDevMps = Some(2.5)
    )
    val rf = RfEvent(
      eventId = "evt-rf-1",
      eventTime = sampleTime,
      sourceId = "rf-array-1",
      trackId = "trk-1001",
      rfActive = true,
      centerFrequencyMhz = Some(2450.0),
      gnssRelianceScore = Some(0.85)
    )
    val acoustic = AcousticEvent(
      eventId = "evt-ac-1",
      eventTime = sampleTime,
      sourceId = "acoustic-pad-3",
      trackId = "trk-2001",
      detectionAvailable = false
    )
    val eoir = EoIrEvent(
      eventId = "evt-eoir-1",
      eventTime = sampleTime,
      sourceId = "eoir-turret-1",
      trackId = "trk-2001",
      lineOfSightClear = true,
      thermalSignatureKelvin = Some(335.0),
      opticalConfidence = Some(0.92),
      estimatedSpeedMps = Some(22.4),
      speedStdDevMps = Some(1.2)
    )
    val resource = ResourceEvent(
      eventId = "evt-res-1",
      eventTime = sampleTime,
      sourceId = "effector-ctrl-1",
      resourceId = "laser-battery-1",
      countermeasure = Countermeasure.LaserGuns,
      costPerShotUsd = 25.0,
      remainingInventory = 48,
      maxInventory = 50,
      cooldownRemainingSec = 0.0,
      minRangeMeters = 100.0,
      maxRangeMeters = 3000.0,
      minAltitudeMeters = 10.0,
      maxAltitudeMeters = 1500.0,
      chargeLevelPct = Some(96.0)
    )
    val weather = WeatherEvent(
      eventId = "evt-wx-1",
      eventTime = sampleTime,
      sourceId = "open-meteo-poller",
      regionId = "sector-alpha",
      weatherRegime = WeatherRegime.Clear,
      provider = "open-meteo",
      temperatureC = Some(18.5),
      windSpeedMps = Some(4.2),
      visibilityMeters = Some(15000.0)
    )

    val allEvents: Seq[CuasEvent] = Seq(radar, rf, acoustic, eoir, resource, weather)

    allEvents.map(_.kafkaTopic) should contain theSameElementsAs KafkaTopics.all
    allEvents.foreach { evt =>
      evt.eventId should not be empty
      evt.eventTime shouldBe sampleTime
      evt.sourceId should not be empty
      evt.schemaVersion shouldBe CuasEvent.CurrentSchemaVersion
    }

    radar.parentTrackId shouldBe Some("trk-1001")
    radar.azimuthDeg shouldBe None
    radar.partitionKey shouldBe "trk-1002"
    radar.sensorType shouldBe SensorType.Radar

    rf.partitionKey shouldBe "trk-1001"
    rf.sensorType shouldBe SensorType.RfElint

    acoustic.detectionAvailable shouldBe false
    acoustic.soundPressureLevelDb shouldBe None
    acoustic.partitionKey shouldBe "trk-2001"

    eoir.sensorType shouldBe SensorType.EoIr
    eoir.estimatedGroupCount shouldBe None

    resource.partitionKey shouldBe "laser-battery-1"
    weather.partitionKey shouldBe "sector-alpha"
    weather.precipitationMmPerHr shouldBe None
  }

  "Observed telemetry events" should "never contain ground-truth fields or types" in {
    val observedClasses: Seq[Class[_]] = Seq(
      classOf[RadarEvent],
      classOf[RfEvent],
      classOf[AcousticEvent],
      classOf[EoIrEvent],
      classOf[ResourceEvent],
      classOf[WeatherEvent]
    )

    val forbiddenSubstrings = Seq("true", "groundtruth", "ground_truth", "archetype", "scenario")

    observedClasses.foreach { clazz =>
      val fields = clazz.getDeclaredFields
      fields.foreach { field =>
        val lowerName = field.getName.toLowerCase
        forbiddenSubstrings.foreach { forbidden =>
          withClue(s"${clazz.getSimpleName}.${field.getName} leaked ground-truth token '$forbidden': ") {
            lowerName should not include forbidden
          }
        }
        withClue(s"${clazz.getSimpleName}.${field.getName} must not expose ThreatArchetype: ") {
          field.getType should not be classOf[ThreatArchetype]
        }
      }
    }
  }

  "GroundTruthRecord" should "remain strictly isolated from CuasEvent while storing offline validation metadata" in {
    classOf[CuasEvent].isAssignableFrom(classOf[GroundTruthRecord]) shouldBe false

    val gt = GroundTruthRecord(
      trackId = "trk-1002",
      parentTrackId = Some("trk-1001"),
      scenarioId = "scen-standoff-01",
      trueDroneClass = ThreatArchetype.SpawnedStandoffMissile,
      trueCostUsd = 350000.0,
      trueAssetRiskUsd = 2000000.0,
      initialPhase = FlightPhase.InboundMissile,
      spawnTime = sampleTime,
      swarmGroupId = None,
      seed = 42L
    )

    gt.trackId shouldBe "trk-1002"
    gt.parentTrackId shouldBe Some("trk-1001")
    gt.trueDroneClass shouldBe ThreatArchetype.SpawnedStandoffMissile
    gt.initialPhase shouldBe FlightPhase.InboundMissile
    gt.seed shouldBe 42L
  }
}
