package cuas.sim.generators

import cuas.common.models.{Countermeasure, ResourceEvent}
import cuas.sim.distributions.SeededRng

import java.time.Instant

/** Specification for a simulated C-UAS defense effector matching `docs/statistical_assumptions.md`. */
final case class EffectorSpec(
  resourceId: String,
  countermeasure: Countermeasure,
  costPerShotUsd: Double,
  maxInventory: Int,
  baseCooldownSec: Double,
  minRangeMeters: Double,
  maxRangeMeters: Double,
  minAltitudeMeters: Double,
  maxAltitudeMeters: Double,
  usesChargeLevel: Boolean
)

/** Generates periodic `ResourceEvent` snapshots across all six countermeasures. */
object ResourceGenerator {

  private val SourceId = "effector-inventory-ctrl-01"

  val defaultEffectors: Vector[EffectorSpec] = Vector(
    EffectorSpec(
      resourceId = "rf-jammer-01",
      countermeasure = Countermeasure.SignalJamming,
      costPerShotUsd = 12.0,
      maxInventory = 500,
      baseCooldownSec = 1.5,
      minRangeMeters = 50.0,
      maxRangeMeters = 4000.0,
      minAltitudeMeters = 5.0,
      maxAltitudeMeters = 1500.0,
      usesChargeLevel = true
    ),
    EffectorSpec(
      resourceId = "gps-jammer-01",
      countermeasure = Countermeasure.GpsJamming,
      costPerShotUsd = 15.0,
      maxInventory = 500,
      baseCooldownSec = 1.5,
      minRangeMeters = 100.0,
      maxRangeMeters = 6000.0,
      minAltitudeMeters = 10.0,
      maxAltitudeMeters = 3000.0,
      usesChargeLevel = true
    ),
    EffectorSpec(
      resourceId = "hel-laser-01",
      countermeasure = Countermeasure.LaserGuns,
      costPerShotUsd = 30.0,
      maxInventory = 120,
      baseCooldownSec = 3.0,
      minRangeMeters = 100.0,
      maxRangeMeters = 3000.0,
      minAltitudeMeters = 10.0,
      maxAltitudeMeters = 1500.0,
      usesChargeLevel = true
    ),
    EffectorSpec(
      resourceId = "hpm-microwave-01",
      countermeasure = Countermeasure.MicrowaveAttack,
      costPerShotUsd = 120.0,
      maxInventory = 80,
      baseCooldownSec = 4.0,
      minRangeMeters = 50.0,
      maxRangeMeters = 1800.0,
      minAltitudeMeters = 5.0,
      maxAltitudeMeters = 600.0,
      usesChargeLevel = true
    ),
    EffectorSpec(
      resourceId = "airburst-gun-01",
      countermeasure = Countermeasure.BurstShell,
      costPerShotUsd = 1800.0,
      maxInventory = 240,
      baseCooldownSec = 2.0,
      minRangeMeters = 150.0,
      maxRangeMeters = 3500.0,
      minAltitudeMeters = 5.0,
      maxAltitudeMeters = 1800.0,
      usesChargeLevel = false
    ),
    EffectorSpec(
      resourceId = "sam-battery-01",
      countermeasure = Countermeasure.Missiles,
      costPerShotUsd = 250000.0,
      maxInventory = 16,
      baseCooldownSec = 8.0,
      minRangeMeters = 1000.0,
      maxRangeMeters = 20000.0,
      minAltitudeMeters = 50.0,
      maxAltitudeMeters = 12000.0,
      usesChargeLevel = false
    )
  )

  /** Emit a snapshot of all six effectors at `eventTime`. */
  def generateSnapshot(
    eventTime: Instant,
    snapshotIndex: Int,
    rng: SeededRng
  ): Vector[ResourceEvent] = {
    defaultEffectors.map { spec =>
      val drawdown = math.min(spec.maxInventory / 4, (snapshotIndex / 5) + rng.nextInt(3))
      val remaining = math.max(1, spec.maxInventory - drawdown)
      val onCooldown = rng.nextBernoulli(0.08)
      val cooldownSec = if (onCooldown) rng.nextUniform(0.2, spec.baseCooldownSec) else 0.0
      val chargeOpt =
        if (spec.usesChargeLevel)
          Some(math.max(60.0, math.min(100.0, 98.0 - (snapshotIndex % 15) * 0.6 + rng.nextGaussian(0.0, 1.0))))
        else
          None

      ResourceEvent(
        eventId = rng.nextEventId("res"),
        eventTime = eventTime,
        sourceId = SourceId,
        resourceId = spec.resourceId,
        countermeasure = spec.countermeasure,
        costPerShotUsd = spec.costPerShotUsd,
        remainingInventory = remaining,
        maxInventory = spec.maxInventory,
        cooldownRemainingSec = cooldownSec,
        minRangeMeters = spec.minRangeMeters,
        maxRangeMeters = spec.maxRangeMeters,
        minAltitudeMeters = spec.minAltitudeMeters,
        maxAltitudeMeters = spec.maxAltitudeMeters,
        operational = true,
        chargeLevelPct = chargeOpt
      )
    }
  }
}
