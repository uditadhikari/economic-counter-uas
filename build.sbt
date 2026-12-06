ThisBuild / organization := "edu.harvard.cuas"
ThisBuild / version      := "0.1.0-SNAPSHOT"
ThisBuild / scalaVersion := "2.13.16"

val sparkVersion       = "3.5.6"
val deltaVersion       = "3.3.3"
val kafkaVersion       = "3.9.0"
val commonsMathVersion = "3.6.1"
val scalaTestVersion   = "3.2.19"

lazy val sparkJava17Options = Seq(
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
)

lazy val commonSettings = Seq(
  scalacOptions ++= Seq(
    "-deprecation",
    "-feature",
    "-unchecked",
    "-Xlint"
  ),
  Test / fork := true
)

lazy val root = (project in file("."))
  .aggregate(common, analytics, simulator, `weather-collector`, streaming)
  .settings(
    name := "economic-counter-uas",
    publish / skip := true
  )

lazy val common = (project in file("common"))
  .settings(
    commonSettings,
    name := "cuas-common",
    libraryDependencies ++= Seq(
      "org.apache.commons" % "commons-math3" % commonsMathVersion,
      "org.scalatest"     %% "scalatest"     % scalaTestVersion % Test
    )
  )

lazy val analytics = (project in file("analytics"))
  .dependsOn(common)
  .settings(
    commonSettings,
    name := "cuas-analytics",
    libraryDependencies ++= Seq(
      "org.apache.commons" % "commons-math3" % commonsMathVersion,
      "org.scalatest"     %% "scalatest"     % scalaTestVersion % Test
    )
  )

lazy val simulator = (project in file("simulator"))
  .dependsOn(common)
  .settings(
    commonSettings,
    name := "cuas-simulator",
    libraryDependencies ++= Seq(
      "org.apache.kafka"   % "kafka-clients" % kafkaVersion,
      "org.apache.commons" % "commons-math3" % commonsMathVersion,
      "org.scalatest"     %% "scalatest"     % scalaTestVersion % Test
    )
  )

lazy val `weather-collector` = (project in file("weather-collector"))
  .dependsOn(common)
  .settings(
    commonSettings,
    name := "cuas-weather-collector",
    libraryDependencies ++= Seq(
      "org.apache.kafka" % "kafka-clients" % kafkaVersion,
      "org.scalatest"   %% "scalatest"     % scalaTestVersion % Test
    )
  )

lazy val streaming = (project in file("streaming"))
  .dependsOn(common, analytics)
  .settings(
    commonSettings,
    name := "cuas-streaming",
    Test / javaOptions ++= sparkJava17Options,
    run / fork := true,
    run / baseDirectory := (LocalRootProject / baseDirectory).value,
    run / javaOptions ++= sparkJava17Options,
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core"            % sparkVersion,
      "org.apache.spark" %% "spark-sql"             % sparkVersion,
      "org.apache.spark" %% "spark-sql-kafka-0-10"  % sparkVersion,
      "io.delta"         %% "delta-spark"           % deltaVersion,
      "org.scalatest"    %% "scalatest"             % scalaTestVersion % Test
    )
  )
