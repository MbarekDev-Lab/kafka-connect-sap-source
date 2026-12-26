# ADR-0003: Directory-Based Kafka Connect Plugin Isolation

## Status
Accepted

## Context
Packaging a Kafka Connect plugin as a shaded uber-JAR introduces common production bugs:
- Conflicting versions of `kafka-clients`, `connect-api`, or `slf4j-*` between the worker and the plugin.
- Broken `META-INF/services/*` descriptors or duplicate Jackson/Netty classes.
- Extra build-plugin coupling across major sbt versions.

## Decision
1. Declare `org.apache.kafka:connect-api` as `Provided` in `build.sbt`.
2. Target JVM 17 bytecode (`-release:17`) so JARs built on newer developer JDKs run safely on standard Kafka Connect container JVMs (JDK 17/21+).
3. Register the connector via `META-INF/services/org.apache.kafka.connect.source.SourceConnector` for standard `ServiceLoader` discovery.
4. Provide an sbt `stageConnectPlugin` task that copies the connector JAR plus non-provided runtime dependencies (e.g., `scala3-library`) into `target/connect-plugin/sap-source/`, mounted read-only at `/opt/kafka/plugins`.

## Consequences
- Clean classloader isolation aligned with Apache Kafka Connect's `PluginClassLoader` architecture.
- Small, auditable plugin directory with zero shading hacks.
- Easy to extend with customer-specific proprietary JARs (e.g., `sapjco3.jar` + native libs) without redistributing them inside the core artifact.
