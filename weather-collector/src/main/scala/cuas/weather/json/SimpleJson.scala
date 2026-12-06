package cuas.weather.json

import cuas.common.models.WeatherEvent

import scala.collection.mutable

/** Minimal, zero-dependency RFC-8259 JSON AST and parser for REST weather payloads. */
sealed trait JsonValue extends Product with Serializable {
  def asObject: Option[Map[String, JsonValue]] = this match {
    case JObject(fields) => Some(fields)
    case _               => None
  }

  def asArray: Option[Vector[JsonValue]] = this match {
    case JArray(items) => Some(items)
    case _             => None
  }

  def asString: Option[String] = this match {
    case JString(s) => Some(s)
    case _          => None
  }

  def asDouble: Option[Double] = this match {
    case JNumber(n) => Some(n)
    case _          => None
  }

  def asInt: Option[Int] = this match {
    case JNumber(n) if n.isWhole && n >= Int.MinValue && n <= Int.MaxValue => Some(n.toInt)
    case _                                                                 => None
  }

  def asBoolean: Option[Boolean] = this match {
    case JBoolean(b) => Some(b)
    case _           => None
  }

  def field(name: String): Option[JsonValue] =
    asObject.flatMap(_.get(name)).filterNot(_ == JNull)
}

final case class JObject(fields: Map[String, JsonValue]) extends JsonValue
final case class JArray(items: Vector[JsonValue]) extends JsonValue
final case class JString(value: String) extends JsonValue
final case class JNumber(value: Double) extends JsonValue
final case class JBoolean(value: Boolean) extends JsonValue
case object JNull extends JsonValue

object SimpleJson {

  def parse(input: String): Either[String, JsonValue] = {
    if (input == null) Left("JSON input was null")
    else {
      val parser = new Parser(input)
      parser.parseRoot()
    }
  }

  private final class Parser(src: String) {
    private val len: Int = src.length
    private var pos: Int = 0

    def parseRoot(): Either[String, JsonValue] = {
      skipWhitespace()
      parseValue().flatMap { value =>
        skipWhitespace()
        if (pos == len) Right(value)
        else Left(s"Unexpected trailing character '${src.charAt(pos)}' at index $pos")
      }
    }

    private def skipWhitespace(): Unit =
      while (pos < len && isWhitespace(src.charAt(pos))) pos += 1

    private def isWhitespace(c: Char): Boolean =
      c == ' ' || c == '\t' || c == '\r' || c == '\n'

    private def parseValue(): Either[String, JsonValue] = {
      skipWhitespace()
      if (pos >= len) Left("Unexpected end of JSON input")
      else {
        src.charAt(pos) match {
          case '{' => parseObject()
          case '[' => parseArray()
          case '"' => parseString().map(JString)
          case 't' => parseLiteral("true", JBoolean(true))
          case 'f' => parseLiteral("false", JBoolean(false))
          case 'n' => parseLiteral("null", JNull)
          case c if c == '-' || (c >= '0' && c <= '9') => parseNumber()
          case c   => Left(s"Unexpected character '$c' at index $pos")
        }
      }
    }

    private def parseLiteral(expected: String, result: JsonValue): Either[String, JsonValue] = {
      if (src.startsWith(expected, pos)) {
        pos += expected.length
        Right(result)
      } else {
        Left(s"Expected '$expected' at index $pos")
      }
    }

    private def parseObject(): Either[String, JsonValue] = {
      pos += 1 // consume '{'
      skipWhitespace()
      val builder = mutable.Map.empty[String, JsonValue]
      if (pos < len && src.charAt(pos) == '}') {
        pos += 1
        return Right(JObject(builder.toMap))
      }

      var done = false
      while (!done) {
        skipWhitespace()
        if (pos >= len || src.charAt(pos) != '"')
          return Left(s"Expected object key string at index $pos")
        parseString() match {
          case Left(err) => return Left(err)
          case Right(key) =>
            skipWhitespace()
            if (pos >= len || src.charAt(pos) != ':')
              return Left(s"Expected ':' after key '$key' at index $pos")
            pos += 1
            parseValue() match {
              case Left(err) => return Left(err)
              case Right(value) =>
                builder.update(key, value)
                skipWhitespace()
                if (pos >= len) return Left("Unterminated JSON object")
                src.charAt(pos) match {
                  case ',' =>
                    pos += 1
                  case '}' =>
                    pos += 1
                    done = true
                  case c =>
                    return Left(s"Expected ',' or '}' in object at index $pos, found '$c'")
                }
            }
        }
      }
      Right(JObject(builder.toMap))
    }

    private def parseArray(): Either[String, JsonValue] = {
      pos += 1 // consume '['
      skipWhitespace()
      val builder = Vector.newBuilder[JsonValue]
      if (pos < len && src.charAt(pos) == ']') {
        pos += 1
        return Right(JArray(Vector.empty))
      }

      var done = false
      while (!done) {
        parseValue() match {
          case Left(err) => return Left(err)
          case Right(value) =>
            builder += value
            skipWhitespace()
            if (pos >= len) return Left("Unterminated JSON array")
            src.charAt(pos) match {
              case ',' =>
                pos += 1
              case ']' =>
                pos += 1
                done = true
              case c =>
                return Left(s"Expected ',' or ']' in array at index $pos, found '$c'")
            }
        }
      }
      Right(JArray(builder.result()))
    }

    private def parseString(): Either[String, String] = {
      pos += 1 // consume opening '"'
      val sb = new StringBuilder
      while (pos < len) {
        val c = src.charAt(pos)
        pos += 1
        if (c == '"') return Right(sb.toString())
        else if (c == '\\') {
          if (pos >= len) return Left("Unterminated escape sequence in string")
          val esc = src.charAt(pos)
          pos += 1
          esc match {
            case '"'  => sb.append('"')
            case '\\' => sb.append('\\')
            case '/'  => sb.append('/')
            case 'b'  => sb.append('\b')
            case 'f'  => sb.append('\f')
            case 'n'  => sb.append('\n')
            case 'r'  => sb.append('\r')
            case 't'  => sb.append('\t')
            case 'u' =>
              if (pos + 4 > len) return Left("Incomplete unicode escape in string")
              val hex = src.substring(pos, pos + 4)
              pos += 4
              try {
                sb.append(Integer.parseInt(hex, 16).toChar)
              } catch {
                case _: NumberFormatException =>
                  return Left(s"Invalid unicode escape '\\u$hex'")
              }
            case other =>
              return Left(s"Invalid escape '\\$other' at index $pos")
          }
        } else {
          sb.append(c)
        }
      }
      Left("Unterminated JSON string")
    }

    private def parseNumber(): Either[String, JsonValue] = {
      val start = pos
      if (pos < len && src.charAt(pos) == '-') pos += 1
      if (pos >= len || !src.charAt(pos).isDigit)
        return Left(s"Invalid number at index $start")
      while (pos < len && src.charAt(pos).isDigit) pos += 1
      if (pos < len && src.charAt(pos) == '.') {
        pos += 1
        if (pos >= len || !src.charAt(pos).isDigit)
          return Left(s"Invalid fractional number at index $start")
        while (pos < len && src.charAt(pos).isDigit) pos += 1
      }
      if (pos < len && (src.charAt(pos) == 'e' || src.charAt(pos) == 'E')) {
        pos += 1
        if (pos < len && (src.charAt(pos) == '+' || src.charAt(pos) == '-')) pos += 1
        if (pos >= len || !src.charAt(pos).isDigit)
          return Left(s"Invalid exponent in number at index $start")
        while (pos < len && src.charAt(pos).isDigit) pos += 1
      }
      val slice = src.substring(start, pos)
      try {
        val d = slice.toDouble
        if (d.isNaN || d.isInfinite) Left(s"Non-finite number '$slice' at index $start")
        else Right(JNumber(d))
      } catch {
        case _: NumberFormatException => Left(s"Malformed number '$slice' at index $start")
      }
    }
  }
}

/** Deterministic snake_case JSON serializer for `WeatherEvent` Kafka payloads. */
object WeatherJsonSerializer {

  private def escapeJson(s: String): String = {
    val sb = new StringBuilder(s.length + 4)
    sb.append('"')
    var i = 0
    while (i < s.length) {
      s.charAt(i) match {
        case '"'  => sb.append("\\\"")
        case '\\' => sb.append("\\\\")
        case '\n' => sb.append("\\n")
        case '\r' => sb.append("\\r")
        case '\t' => sb.append("\\t")
        case c if c < 0x20 => sb.append(f"\\u${c.toInt}%04x")
        case c    => sb.append(c)
      }
      i += 1
    }
    sb.append('"')
    sb.toString()
  }

  private def jsonOptDouble(opt: Option[Double]): String =
    opt match {
      case Some(d) if !d.isNaN && !d.isInfinite =>
        val rounded = math.rint(d * 1e6) / 1e6
        if (rounded == 0.0) "0.0" else rounded.toString
      case _ => "null"
    }

  def toJson(e: WeatherEvent): String = {
    val fields = Seq(
      "event_id"                -> escapeJson(e.eventId),
      "event_time"              -> escapeJson(e.eventTime.toString),
      "source_id"               -> escapeJson(e.sourceId),
      "schema_version"          -> escapeJson(e.schemaVersion),
      "region_id"               -> escapeJson(e.regionId),
      "weather_regime"          -> escapeJson(e.weatherRegime.code),
      "provider"                -> escapeJson(e.provider),
      "temperature_c"           -> jsonOptDouble(e.temperatureC),
      "relative_humidity_pct"   -> jsonOptDouble(e.relativeHumidityPct),
      "wind_speed_mps"          -> jsonOptDouble(e.windSpeedMps),
      "wind_direction_deg"      -> jsonOptDouble(e.windDirectionDeg),
      "precipitation_mm_per_hr" -> jsonOptDouble(e.precipitationMmPerHr),
      "visibility_meters"       -> jsonOptDouble(e.visibilityMeters),
      "cloud_cover_pct"         -> jsonOptDouble(e.cloudCoverPct)
    )
    fields.map { case (k, v) => s""""$k":$v""" }.mkString("{", ",", "}")
  }
}
