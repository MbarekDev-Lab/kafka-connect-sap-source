val kafkaVersion = "4.4.0"
val slf4jVersion = "2.0.17"
val junitVersion = "5.11.4"
val jupiterInterfaceVersion = "0.13.3"
val jqwikVersion = "1.9.2"

val stageConnectPlugin = taskKey[Unit](
  "Stage the Kafka Connect plugin JAR and non-provided runtime dependencies under target/connect-plugin/sap-source"
)

lazy val root = project
  .in(file("."))
  .settings(
    name := "kafka-connect-sap-source",
    organization := "io.github.mbarekdevlab",
    version := "0.1.0-SNAPSHOT",

    // Pure Java 21 project (no Scala library on classpath or staged plugin)
    crossPaths := false,
    autoScalaLibrary := false,

    // Target JDK 21 bytecode matching the Java 21 migration baseline
    javacOptions ++= Seq(
      "--release", "21",
      "-Xlint:all",
      "-Xlint:-processing",
      "-Xlint:-serial"
    ),

    // Explicitly register JUnit 5 Jupiter interface (handles both @Test and jqwik @Property)
    testFrameworks := Seq(new TestFramework("com.github.sbt.junit.JupiterFramework")),

    libraryDependencies ++= Seq(
      // Provided by the Kafka Connect runtime worker classloader (ADR-0003)
      "org.apache.kafka" % "connect-api" % kafkaVersion % Provided,

      // Core Kafka clients & Streams (used by ProducerApp/ConsumerApp and upcoming Streams topology)
      "org.apache.kafka" % "kafka-clients" % kafkaVersion,
      "org.apache.kafka" % "kafka-streams" % kafkaVersion,
      "org.slf4j" % "slf4j-simple" % slf4jVersion,

      // Testing: JUnit 5 + jqwik property-based tests + Kafka Streams test utilities
      "org.apache.kafka" % "kafka-streams-test-utils" % kafkaVersion % Test,
      "org.junit.jupiter" % "junit-jupiter" % junitVersion % Test,
      "com.github.sbt.junit" % "jupiter-interface" % jupiterInterfaceVersion % Test,
      "net.jqwik" % "jqwik" % jqwikVersion % Test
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
