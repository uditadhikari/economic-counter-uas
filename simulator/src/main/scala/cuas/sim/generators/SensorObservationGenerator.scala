package cuas.sim.generators

import cuas.common.models._
import cuas.sim.distributions._

/** Generates heteroscedastic multi-sensor telemetry (`radar`, `rf`, `acoustic`, `eoir`)
  * from a track's kinematic tick state and current `WeatherRegime`.
  *
  * Strictly emits observed `SensorObservationEvent` models — never any ground-truth labels.
  */
object SensorObservationGenerator {

  private val RadarSourceId    = "radar-array-01"
  private val RfSourceId       = "rf-elint-01"
  private val AcousticSourceId = "acoustic-grid-01"
  private val EoIrSourceId     = "eoir-turret-01"

  private def clamp(value: Double, minVal: Double, maxVal: Double): Double =
    math.max(minVal, math.min(maxVal, value))

  private def normalizeAngle(deg: Double): Double = {
    val mod = deg % 360.0
    if (mod < 0.0) mod + 360.0 else mod
  }

  def generateAll(
    state: TrackTickState,
    weatherRegime: WeatherRegime,
    rng: SeededRng
  ): Vector[SensorObservationEvent] = {
    val profile = ArchetypeProfiles.forArchetype(state.archetype)
    val wx = WeatherEffects.forRegime(weatherRegime)
    Vector(
      generateRadar(state, profile, wx, rng),
      generateRf(state, profile, wx, rng),
      generateAcoustic(state, profile, wx, rng),
      generateEoIr(state, profile, wx, rng)
    )
  }

  def generateRadar(
    state: TrackTickState,
    profile: ArchetypeProfile,
    wx: WeatherSensorMultipliers,
    rng: SeededRng
  ): RadarEvent = {
    val rangeFactor = 1.0 + (state.rangeMeters / 15000.0)
    val detProb = clamp(profile.radarBaseDetectionProb * wx.radarDetectionMult, 0.05, 0.995)
    val detected = rng.nextBernoulli(detProb)
    val eventId = rng.nextEventId("radar")

    if (!detected) {
      RadarEvent(
        eventId = eventId,
        eventTime = state.eventTime,
        sourceId = RadarSourceId,
        trackId = state.trackId,
        parentTrackId = state.parentTrackId,
        detectionAvailable = false
      )
    } else {
      val speedStd = 1.2 * rangeFactor * wx.radarNoiseMult
      val altStd = 4.5 * rangeFactor * wx.radarNoiseMult
      val rangeStd = 8.0 * rangeFactor * wx.radarNoiseMult
      val angleStd = 0.35 * wx.radarNoiseMult

      val measuredRange = math.max(10.0, state.rangeMeters + rng.nextGaussian(0.0, rangeStd))
      val measuredAz = normalizeAngle(state.azimuthDeg + rng.nextGaussian(0.0, angleStd))
      val measuredEl = clamp(state.elevationDeg + rng.nextGaussian(0.0, angleStd), 0.0, 90.0)
      val measuredAlt = math.max(1.0, state.altitudeMeters + rng.nextGaussian(0.0, altStd))
      val measuredSpeed = math.max(0.5, state.speedMps + rng.nextGaussian(0.0, speedStd))
      val measuredRadialVel = state.radialVelocityMps + rng.nextGaussian(0.0, speedStd)
      val measuredHeading = normalizeAngle(state.headingDeg + rng.nextGaussian(0.0, 2.0 * wx.radarNoiseMult))
      val measuredAngRate = math.max(0.0, state.angularRateDegPerSec + rng.nextGaussian(0.0, 0.3 * wx.radarNoiseMult))
      // Multiplicative log-normal measurement jitter around the track's true RCS
      val measuredRcs = math.max(1e-4, state.trueRcsSqm * rng.nextLogNormal(0.0, 0.15 * wx.radarNoiseMult))
      val snrDb = profile.radarBaseSnrDb - 3.5 * math.log10(math.max(1.0, state.rangeMeters / 1000.0)) +
        rng.nextGaussian(0.0, 2.0 * wx.radarNoiseMult)

      RadarEvent(
        eventId = eventId,
        eventTime = state.eventTime,
        sourceId = RadarSourceId,
        trackId = state.trackId,
        parentTrackId = state.parentTrackId,
        detectionAvailable = true,
        rangeMeters = Some(measuredRange),
        azimuthDeg = Some(measuredAz),
        elevationDeg = Some(measuredEl),
        altitudeMeters = Some(measuredAlt),
        speedMps = Some(measuredSpeed),
        radialVelocityMps = Some(measuredRadialVel),
        headingDeg = Some(measuredHeading),
        angularRateDegPerSec = Some(measuredAngRate),
        rcsSqm = Some(measuredRcs),
        speedStdDevMps = Some(speedStd),
        altitudeStdDevMeters = Some(altStd),
        signalToNoiseDb = Some(snrDb)
      )
    }
  }

  def generateRf(
    state: TrackTickState,
    profile: ArchetypeProfile,
    wx: WeatherSensorMultipliers,
    rng: SeededRng
  ): RfEvent = {
    val rfActive = rng.nextBernoulli(profile.rfActiveProb)
    val eventId = rng.nextEventId("rf")

    if (!rfActive) {
      RfEvent(
        eventId = eventId,
        eventTime = state.eventTime,
        sourceId = RfSourceId,
        trackId = state.trackId,
        rfActive = false
      )
    } else {
      val bearingStd = 1.8 * wx.rfNoiseMult
      val freqMhz = profile.rfCenterFreqMhz.sample(rng)
      val bwMhz = profile.rfBandwidthMhz.sample(rng)
      val pathLossDb = 2.0 * math.log10(math.max(1.0, state.rangeMeters / 1000.0))
      val powerDbm = profile.rfPowerDbm.sample(rng) - pathLossDb + rng.nextGaussian(0.0, 1.5 * wx.rfNoiseMult)
      val gnssScore = profile.gnssReliance.sample(rng)
      val linkConf = clamp(profile.linkProtocolConfidence.sample(rng) / wx.rfNoiseMult, 0.0, 1.0)
      val encrypted = rng.nextBernoulli(profile.encryptedLinkProb)
      val elint = rng.nextBernoulli(profile.elintEmitterProb)
      val bearing = normalizeAngle(state.azimuthDeg + rng.nextGaussian(0.0, bearingStd))

      RfEvent(
        eventId = eventId,
        eventTime = state.eventTime,
        sourceId = RfSourceId,
        trackId = state.trackId,
        rfActive = true,
        centerFrequencyMhz = Some(freqMhz),
        bandwidthMhz = Some(bwMhz),
        receivedPowerDbm = Some(powerDbm),
        gnssRelianceScore = Some(gnssScore),
        linkProtocolConfidence = Some(linkConf),
        isEncryptedLink = Some(encrypted),
        elintEmitterDetected = Some(elint),
        bearingDeg = Some(bearing),
        bearingStdDevDeg = Some(bearingStd)
      )
    }
  }

  def generateAcoustic(
    state: TrackTickState,
    profile: ArchetypeProfile,
    wx: WeatherSensorMultipliers,
    rng: SeededRng
  ): AcousticEvent = {
    val slant = state.slantRangeMeters
    val attenuation = math.exp(-slant / 1800.0)
    val detProb = clamp(profile.acousticBaseDetectionProb * attenuation * wx.acousticDetectionMult, 0.01, 0.98)
    val detected = rng.nextBernoulli(detProb)
    val ambientNoiseDb = WeatherEffects.BaseAmbientNoiseDb + wx.ambientNoiseShiftDb + rng.nextGaussian(0.0, 1.5)
    val eventId = rng.nextEventId("ac")

    if (!detected) {
      AcousticEvent(
        eventId = eventId,
        eventTime = state.eventTime,
        sourceId = AcousticSourceId,
        trackId = state.trackId,
        detectionAvailable = false,
        ambientNoiseDb = Some(ambientNoiseDb)
      )
    } else {
      val rangeStd = (35.0 + 0.04 * slant) * wx.acousticNoiseMult
      val bearingStd = 3.2 * wx.acousticNoiseMult
      val distAttenDb = 12.0 * math.log10(math.max(100.0, slant) / 500.0)
      val spl = profile.acousticSplAt500mDb.sample(rng) - distAttenDb + rng.nextGaussian(0.0, 2.0 * wx.acousticNoiseMult)
      val freqHz = math.max(30.0, profile.acousticFundamentalHz.sample(rng) + rng.nextGaussian(0.0, 5.0 * wx.acousticNoiseMult))
      val harmonicIdx = clamp(profile.acousticHarmonicIndex.sample(rng), 0.0, 1.0)
      val estRange = math.max(20.0, slant + rng.nextGaussian(0.0, rangeStd))
      val bearing = normalizeAngle(state.azimuthDeg + rng.nextGaussian(0.0, bearingStd))

      AcousticEvent(
        eventId = eventId,
        eventTime = state.eventTime,
        sourceId = AcousticSourceId,
        trackId = state.trackId,
        detectionAvailable = true,
        soundPressureLevelDb = Some(spl),
        fundamentalFreqHz = Some(freqHz),
        harmonicIndex = Some(harmonicIdx),
        estimatedRangeMeters = Some(estRange),
        rangeStdDevMeters = Some(rangeStd),
        bearingDeg = Some(bearing),
        bearingStdDevDeg = Some(bearingStd),
        ambientNoiseDb = Some(ambientNoiseDb)
      )
    }
  }

  def generateEoIr(
    state: TrackTickState,
    profile: ArchetypeProfile,
    wx: WeatherSensorMultipliers,
    rng: SeededRng
  ): EoIrEvent = {
    val slant = state.slantRangeMeters
    val excessRange = math.max(0.0, slant - 800.0)
    val rangeFactor = math.exp(-excessRange / profile.eoirEffectiveRangeMeters)
    val losProb = clamp(profile.eoirBaseLosProb * rangeFactor * wx.eoirLosMult, 0.02, 0.99)
    val losClear = rng.nextBernoulli(losProb)
    val eventId = rng.nextEventId("eoir")

    if (!losClear) {
      EoIrEvent(
        eventId = eventId,
        eventTime = state.eventTime,
        sourceId = EoIrSourceId,
        trackId = state.trackId,
        lineOfSightClear = false
      )
    } else {
      val speedStd = profile.eoirBaseSpeedStdDevMps * wx.eoirNoiseMult
      val altStd = profile.eoirBaseAltStdDevMeters * wx.eoirNoiseMult
      val thermalK = math.max(260.0, profile.thermalSignatureKelvin.sample(rng) + rng.nextGaussian(0.0, 3.0 * wx.eoirNoiseMult))
      val optConf = clamp(profile.opticalConfidence.sample(rng) * wx.eoirConfidenceScale, 0.0, 1.0)
      val estSpeed = math.max(0.5, state.speedMps + rng.nextGaussian(0.0, speedStd))
      val estAlt = math.max(1.0, state.altitudeMeters + rng.nextGaussian(0.0, altStd))
      val angularSize = math.max(
        0.02,
        profile.angularSizeAt1KmMrad * (1000.0 / math.max(100.0, slant)) + rng.nextGaussian(0.0, 0.05)
      )
      val groupCountOpt = state.swarmSizeHint.map { trueSize =>
        val jitter = math.round(rng.nextGaussian(0.0, 1.2)).toInt
        math.max(2, trueSize + jitter)
      }

      EoIrEvent(
        eventId = eventId,
        eventTime = state.eventTime,
        sourceId = EoIrSourceId,
        trackId = state.trackId,
        lineOfSightClear = true,
        thermalSignatureKelvin = Some(thermalK),
        opticalConfidence = Some(optConf),
        estimatedSpeedMps = Some(estSpeed),
        speedStdDevMps = Some(speedStd),
        estimatedAltitudeMeters = Some(estAlt),
        altitudeStdDevMeters = Some(altStd),
        apparentAngularSizeMrad = Some(angularSize),
        estimatedGroupCount = groupCountOpt
      )
    }
  }
}
