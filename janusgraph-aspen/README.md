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
mvn -pl janusgraph-aspen test                      # the required suites, ~76 minutes
```

Tests run against one in-process Aspen per JVM (`InProcessAspenProvider`, test code only): a `TestNetwork` whose host
runs its stores on its own threads. Main code does not depend on Aspen's test jar.

### Required suites

`mvn -pl janusgraph-aspen test` runs the store-level suites (`org.janusgraph.diskstorage.aspen.*Test`), the bridge
tests, and the graph-level suites (`org.janusgraph.graphdb.aspen.*Test`), each class in its own JVM, with the default
groups: the build leaves out `MEMORY_TESTS`, `PERFORMANCE_TESTS` and `BRITTLE_TESTS`. A single suite:

```bash
mvn -pl janusgraph-aspen test -Dtest=AspenGraphTest
mvn -pl janusgraph-aspen test -Dtest='org/janusgraph/graphdb/aspen/*Test'    # note the path form
```

`AspenGraphConcurrentTest` is a `PERFORMANCE_TESTS` suite, so a default build skips it. To run it (and the other graph
suites, brittle tests included) leave only `MEMORY_TESTS` out:

```bash
mvn -pl janusgraph-aspen test -Dtest='org/janusgraph/graphdb/aspen/*Test,AspenManagementTest' \
    -Dtest.excluded.groups=MEMORY_TESTS
```

### Stretch suites

These mirror BerkeleyJE's TinkerPop and OLAP suites, are excluded from a default build by the parent POM (by class
name, or by group), and are not required to pass; see FINDINGS.md "Stretch suites" for what they did:

```bash
mvn -pl janusgraph-aspen test -Dtest=AspenJanusGraphStructureTest
mvn -pl janusgraph-aspen test -Dtest=AspenJanusGraphProcessTest
mvn -pl janusgraph-aspen test -Dtest=AspenMultiQueryJanusGraphProcessTest
mvn -pl janusgraph-aspen test -Dtest=AspenJanusGraphComputerTest
mvn -pl janusgraph-aspen test -Dtest=AspenOLAPTest
mvn -pl janusgraph-aspen test -Dtest=AspenGraphPerformanceMemoryTest -Dtest.excluded.groups=NONE
```

## Configuration

Select the backend with `storage.backend=aspen`. Options live under `storage.aspen` (`AspenStoreManager`):

| Option | Meaning |
|---|---|
| `storage.aspen.graph-name` | Name of the graph; each graph is one Aspen tree, registered under this name |
| `storage.aspen.client-provider` | Required. Class name of an `AspenClientProvider` which supplies the Aspen client |
| `storage.aspen.scan-page-size` | Entries read per page by range scans |
| `storage.aspen.commit-attempts` | Attempts of a commit that collides with another before it fails with a temporary exception |
| `storage.aspen.operation-timeout` | How long one blocking Aspen operation may take |

They are not in the generated `docs/configs/janusgraph-cfg.md`: the janusgraph-doc build that generates it does not
have this module on its classpath. The tests' provider and setup are `InProcessAspenProvider` and `AspenStorageSetup`.

## Classpath

Aspen needs newer versions of some libraries than the parent POM pins; this module overrides them for itself only
(see `pom.xml` and FINDINGS.md "Limits hit"). Aspen's `scribe-slf4j2_3` is excluded so JanusGraph keeps its own SLF4J
binding.
