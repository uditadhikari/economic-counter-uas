package cuas.common.models

/** Sensor modalities producing observed telemetry in the C-UAS pipeline. */
sealed trait SensorType extends Product with Serializable {
  def code: String
}

object SensorType {
  case object Radar extends SensorType { val code: String = "radar" }
  case object RfElint extends SensorType { val code: String = "rf" }
  case object Acoustic extends SensorType { val code: String = "acoustic" }
  case object EoIr extends SensorType { val code: String = "eoir" }

  val values: Vector[SensorType] = Vector(Radar, RfElint, Acoustic, EoIr)

  private val byCode: Map[String, SensorType] =
    values.map(s => s.code -> s).toMap

  def fromCode(raw: String): Either[String, SensorType] =
    Option(raw)
      .map(_.trim.toLowerCase)
      .flatMap(byCode.get)
      .toRight(s"Unknown sensor type: '$raw'")
}

/** Seven hypothetical threat archetypes from Section 6 of the system architecture. */
sealed trait ThreatArchetype extends Product with Serializable {
  def code: String
  def displayName: String
}

object ThreatArchetype {
  case object CommercialQuadcopter extends ThreatArchetype {
    val code: String = "commercial_quadcopter"
    val displayName: String = "Commercial Quadcopter (COTS)"
  }

  case object LowRcsRfSilentScout extends ThreatArchetype {
    val code: String = "low_rcs_rf_silent_scout"
    val displayName: String = "Low-RCS / RF-Silent Scout"
  }

  case object LowAltitudeFastFpv extends ThreatArchetype {
    val code: String = "low_altitude_fast_fpv"
    val displayName: String = "Low-Altitude Fast FPV / Dash"
  }

  case object LoiteringMunition extends ThreatArchetype {
    val code: String = "loitering_munition"
    val displayName: String = "Loitering Munition (Orbit -> Dive)"
  }

  case object CoordinatedSwarm extends ThreatArchetype {
    val code: String = "coordinated_swarm"
    val displayName: String = "Coordinated Swarm (5-20+ units)"
  }

  case object StandoffStrikeUav extends ThreatArchetype {
    val code: String = "standoff_strike_uav"
    val displayName: String = "Standoff Strike UAV (Carrier)"
  }

  case object SpawnedStandoffMissile extends ThreatArchetype {
    val code: String = "spawned_standoff_missile"
    val displayName: String = "Spawned Standoff Missile (Child)"
  }

  val values: Vector[ThreatArchetype] = Vector(
    CommercialQuadcopter,
    LowRcsRfSilentScout,
    LowAltitudeFastFpv,
    LoiteringMunition,
    CoordinatedSwarm,
    StandoffStrikeUav,
    SpawnedStandoffMissile
  )

  private val byCode: Map[String, ThreatArchetype] =
    values.map(t => t.code -> t).toMap

  def fromCode(raw: String): Either[String, ThreatArchetype] =
    Option(raw)
      .map(_.trim.toLowerCase)
      .flatMap(byCode.get)
      .toRight(s"Unknown threat archetype: '$raw'")
}

/** Tracked flight phases used in stateful event processing and policy adaptation. */
sealed trait FlightPhase extends Product with Serializable {
  def code: String
}

object FlightPhase {
  case object Transit extends FlightPhase { val code: String = "TRANSIT" }
  case object Loiter extends FlightPhase { val code: String = "LOITER" }
  case object TerminalDive extends FlightPhase { val code: String = "TERMINAL_DIVE" }
  case object StandoffOrbit extends FlightPhase { val code: String = "STANDOFF_ORBIT" }
  case object InboundMissile extends FlightPhase { val code: String = "INBOUND_MISSILE" }

  val values: Vector[FlightPhase] = Vector(
    Transit,
    Loiter,
    TerminalDive,
    StandoffOrbit,
    InboundMissile
  )

  private val byCode: Map[String, FlightPhase] =
    values.map(p => p.code -> p).toMap

  def fromCode(raw: String): Either[String, FlightPhase] =
    Option(raw)
      .map(_.trim.toUpperCase)
      .flatMap(byCode.get)
      .toRight(s"Unknown flight phase: '$raw'")
}

/** Six counter-drone engagement modalities evaluated by the economic optimizer. */
sealed trait Countermeasure extends Product with Serializable {
  def code: String
  def displayName: String
}

object Countermeasure {
  case object MicrowaveAttack extends Countermeasure {
    val code: String = "microwave_attack"
    val displayName: String = "Microwave Attack (HPM)"
  }

  case object BurstShell extends Countermeasure {
    val code: String = "burst_shell"
    val displayName: String = "Air-Burst Shell"
  }

  case object Missiles extends Countermeasure {
    val code: String = "missiles"
    val displayName: String = "Interceptor Missiles"
  }

  case object LaserGuns extends Countermeasure {
    val code: String = "laser_guns"
    val displayName: String = "Laser Guns (HEL)"
  }

  case object GpsJamming extends Countermeasure {
    val code: String = "gps_jamming"
    val displayName: String = "GPS Jamming"
  }

  case object SignalJamming extends Countermeasure {
    val code: String = "signal_jamming"
    val displayName: String = "RF Signal Jamming"
  }

  val values: Vector[Countermeasure] = Vector(
    MicrowaveAttack,
    BurstShell,
    Missiles,
    LaserGuns,
    GpsJamming,
    SignalJamming
  )

  private val byCode: Map[String, Countermeasure] =
    values.map(c => c.code -> c).toMap

  def fromCode(raw: String): Either[String, Countermeasure] =
    Option(raw)
      .map(_.trim.toLowerCase)
      .flatMap(byCode.get)
      .toRight(s"Unknown countermeasure: '$raw'")
}

/** Discrete environmental weather regimes affecting sensor noise and LOS availability. */
sealed trait WeatherRegime extends Product with Serializable {
  def code: String
}

object WeatherRegime {
  case object Clear extends WeatherRegime { val code: String = "CLEAR" }
  case object Cloudy extends WeatherRegime { val code: String = "CLOUDY" }
  case object Rain extends WeatherRegime { val code: String = "RAIN" }
  case object Fog extends WeatherRegime { val code: String = "FOG" }
  case object Storm extends WeatherRegime { val code: String = "STORM" }
  case object HighWind extends WeatherRegime { val code: String = "HIGH_WIND" }

  val values: Vector[WeatherRegime] = Vector(
    Clear,
    Cloudy,
    Rain,
    Fog,
    Storm,
    HighWind
  )

  private val byCode: Map[String, WeatherRegime] =
    values.map(w => w.code -> w).toMap

  def fromCode(raw: String): Either[String, WeatherRegime] =
    Option(raw)
      .map(_.trim.toUpperCase)
      .flatMap(byCode.get)
      .toRight(s"Unknown weather regime: '$raw'")
}
