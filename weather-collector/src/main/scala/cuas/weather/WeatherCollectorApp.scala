package cuas.weather

import cuas.common.models.WeatherEvent

import java.time.Instant

/** CLI entrypoint for periodic external weather polling into Kafka `weather-events`.
  *
  * Example (live Open-Meteo with offline fallback, 3 polls):
  *   `sbt "weather-collector/run --mode open-meteo-fallback --max-polls 3 --poll-interval-sec 1"`
  */
object WeatherCollectorApp {

  def buildClient(config: WeatherCollectorConfig): WeatherClient = config.mode match {
    case WeatherSourceMode.OpenMeteo =>
      new HttpOpenMeteoClient(config)
    case WeatherSourceMode.Mock =>
      new MockWeatherClient(config.regionId, config.sourceId, config.mockSeed, providerName = "mock")
    case WeatherSourceMode.OpenMeteoWithFallback =>
      new FallbackWeatherClient(
        primary = new HttpOpenMeteoClient(config),
        fallback = new MockWeatherClient(config.regionId, config.sourceId, config.mockSeed, providerName = "mock-fallback")
      )
  }

  def run(
    config: WeatherCollectorConfig,
    client: WeatherClient,
    publisher: WeatherPublisher,
    nowFn: () => Instant = () => Instant.now(),
    sleepFn: Long => Unit = ms => Thread.sleep(ms)
  ): Either[String, Vector[WeatherEvent]] = {
    config.validate.flatMap { valid =>
      val collected = Vector.newBuilder[WeatherEvent]
      var pollIdx = 0
      var errorOpt: Option[String] = None
      val limit = valid.maxPolls.getOrElse(Int.MaxValue)

      while (pollIdx < limit && errorOpt.isEmpty) {
        val outcome = client.fetch(pollIdx, nowFn()).flatMap { event =>
          publisher.publish(event).map(_ => event)
        }
        outcome match {
          case Right(evt) =>
            collected += evt
            println(
              s"[cuas-weather-collector] poll=${pollIdx + 1} provider=${evt.provider} region=${evt.regionId} " +
                s"regime=${evt.weatherRegime.code} tempC=${evt.temperatureC.getOrElse("n/a")} " +
                s"windMps=${evt.windSpeedMps.getOrElse("n/a")} precipMmHr=${evt.precipitationMmPerHr.getOrElse("n/a")}"
            )
          case Left(err) =>
            errorOpt = Some(err)
        }
        pollIdx += 1
        if (pollIdx < limit && errorOpt.isEmpty && valid.pollIntervalSec > 0) {
          sleepFn(valid.pollIntervalSec.toLong * 1000L)
        }
      }

      errorOpt match {
        case Some(err) => Left(err)
        case None      => Right(collected.result())
      }
    }
  }

  def main(args: Array[String]): Unit = {
    val result = WeatherCollectorConfig.parseArgs(args.toSeq).flatMap { config =>
      val client = buildClient(config)
      val publisher: WeatherPublisher =
        if (config.dryRun) new DryRunWeatherPublisher()
        else new WeatherKafkaPublisher(config.kafkaBootstrapServers)
      try run(config, client, publisher)
      finally publisher.close()
    }

    result match {
      case Right(events) =>
        println(s"[cuas-weather-collector] Completed successfully: published ${events.size} weather event(s).")
      case Left(err) =>
        System.err.println(s"[cuas-weather-collector] ERROR: $err")
        sys.exit(1)
    }
  }
}
