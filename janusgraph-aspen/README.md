# JanusGraph-Aspen

A JanusGraph storage backend on [Aspen](https://github.com/aspen-ddp/aspen), a Scala 3 distributed object store.
Each graph is one Aspen KeyValue-object tree (TKVL); a small blocking Scala facade
(`org.janusgraph.diskstorage.aspen.bridge`) sits between the Java backend and Aspen's Futures.
Design: `docs/superpowers/specs/2026-12-05-aspen-storage-backend-design.md`. What proving it out taught about Aspen:
[FINDINGS.md](FINDINGS.md).

## Prerequisites

- **Aspen in the local Maven repository.** The module depends on `io.github.aspen-ddp:aspen_3:0.1-SNAPSHOT` and, for
  tests, its `tests` classifier (which holds `TestNetwork`). Neither is published anywhere; build them from an Aspen
  checkout beside this one, on its `janusgraph` branch:

  ```bash
  cd ../aspen
  git checkout janusgraph
  sbt publishLocal publishM2
  ```

  Repeat after every Aspen change.
- **JDK 21.** JanusGraph compiles with `release 11`, which JDK 25's javac refuses. Run Maven with
  `JAVA_HOME` pointing at a JDK 21 (e.g. `/usr/lib/jvm/java-21-openjdk-amd64`).
- **Maven 3.9.** If `mvn` is not on the `PATH`, IntelliJ IDEA's bundled one works:
  `<idea>/plugins/maven-plugin/lib/maven3/bin/mvn`.

## Building and testing

```bash
mvn -pl janusgraph-aspen -am -DskipTests install   # once, for the upstream modules
mvn -pl janusgraph-aspen test
```

Tests run against one in-process Aspen per JVM (`InProcessAspenProvider`, test code only): a `TestNetwork` whose host
runs its stores on its own threads. Main code does not depend on Aspen's test jar.

## Configuration

Options live under `storage.aspen` (`AspenStoreManager`): `graph-name`, `client-provider` (required), `scan-page-size`,
`commit-attempts`, `operation-timeout`; select the backend with `storage.backend=aspen`. They are not in the generated
`docs/configs/janusgraph-cfg.md`: the janusgraph-doc build that generates it does not have this module on its
classpath.

## Classpath

Aspen needs newer versions of some libraries than the parent POM pins; this module overrides them for itself only
(see `pom.xml` and FINDINGS.md "Limits hit"). Aspen's `scribe-slf4j2_3` is excluded so JanusGraph keeps its own SLF4J
binding.
