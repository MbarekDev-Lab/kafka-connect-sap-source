val scala3Version = "3.10.1"
val kafkaVersion = "4.4.0"
val slf4jVersion = "2.0.17"
val scalaTestVersion = "3.2.20"
val scalaCheckVersion = "1.20.0"

val stageConnectPlugin = taskKey[Unit](
  "Stage the Kafka Connect plugin JAR and non-provided runtime dependencies under target/connect-plugin/sap-source"
)

lazy val root = project
  .in(file("."))
  .settings(
    name := "scala-kafka-data-streams",
    organization := "io.github.mbarekdevlab",
    version := "0.1.0-SNAPSHOT",
    scalaVersion := scala3Version,

    // Target JDK 17 bytecode so the plugin runs inside standard Kafka Connect containers (JDK 17/21+)
    scalacOptions ++= Seq(
      "-release:17",
      "-deprecation",
      "-feature",
      "-unchecked",
      "-Wunused:all"
    ),
    javacOptions ++= Seq("--release", "17"),

    libraryDependencies ++= Seq(
      // Provided by the Kafka Connect runtime worker classloader (ADR-0003)
      "org.apache.kafka" % "connect-api" % kafkaVersion % Provided,

      // Core Kafka clients & Streams (used by ProducerApp/ConsumerApp and upcoming Streams topology)
      "org.apache.kafka" % "kafka-clients" % kafkaVersion,
      "org.apache.kafka" % "kafka-streams" % kafkaVersion,
      "org.slf4j" % "slf4j-simple" % slf4jVersion,

      // Testing: ScalaTest + ScalaCheck + Kafka Streams test utilities
      "org.apache.kafka" % "kafka-streams-test-utils" % kafkaVersion % Test,
      "org.scalatest" %% "scalatest" % scalaTestVersion % Test,
      "org.scalacheck" %% "scalacheck" % scalaCheckVersion % Test,
      "org.scalatestplus" %% "scalacheck-1-20" % s"$scalaTestVersion.0" % Test
    ),

    // Directory-based Kafka Connect plugin layout avoids shaded uber-JAR ServiceLoader pitfalls.
    stageConnectPlugin := Def.uncached {
      val log = streams.value.log
      val conv = fileConverter.value
      val pluginJar = conv.toPath((Compile / packageBin).value).toFile
      val pluginDir = (ThisBuild / baseDirectory).value / "target" / "connect-plugin" / "sap-source"
      IO.delete(pluginDir)
      IO.createDirectory(pluginDir)

      val excludedPrefixes = Set(
        "kafka-clients-",
        "kafka-streams-",
        "connect-api-",
        "slf4j-",
        "rocksdbjni-",
        "lz4-java-",
        "snappy-java-",
        "zstd-jni-",
        "jackson-"
      )

      IO.copyFile(pluginJar, pluginDir / pluginJar.getName)

      val runtimeJars = (Runtime / dependencyClasspath).value
        .map(entry => conv.toPath(entry.data).toFile)
        .filter(f => f.isFile && f.getName.endsWith(".jar"))
        .filterNot(f => excludedPrefixes.exists(f.getName.startsWith))

      runtimeJars.foreach { jar =>
        IO.copyFile(jar, pluginDir / jar.getName)
      }

      val staged = (pluginDir * "*.jar").get().map(_.getName).sorted
      log.info(s"Staged Kafka Connect plugin (${staged.size} jars) into $pluginDir: ${staged.mkString(", ")}")
    }
  )
