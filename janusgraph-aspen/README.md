# JanusGraph-Aspen

A JanusGraph storage backend on [Aspen](https://github.com/aspen-ddp/aspen), a Scala 3 distributed object store.
Each graph is one Aspen KeyValue-object tree (TKVL); a small blocking Scala facade
(`org.janusgraph.diskstorage.aspen.bridge`) sits between the Java backend and Aspen's Futures.

**Note**: This is purely a throw-away, proof-of-concept implementation that demonstrates that Aspen *can*
be used as a valid graph database backend. This implementation uses the simplest possible implementation 
approach though and has rather awful performance. In fact, it's probably the worst-possible 
implementation, given Aspen's architecture. On the plus side, it did highlight several key points for 
optimization which, after addressing, increased the performance of KeyValue objects by 3x. That's 
a win for Aspen but still a drop in the bucket compared to what a real design, optimized to Janusgraph's 
implementation could achieve. Treat this as a throw-away curiosity, not something serious.

Design: `docs/superpowers/specs/2026-12-05-aspen-storage-backend-design.md`. What proving it out taught about Aspen:
[FINDINGS.md](FINDINGS.md).

## Prerequisites

- **Aspen in the local Maven repository.** The module depends on `io.github.aspen-ddp:aspen_3:0.6-SNAPSHOT` and, for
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

The module is in the root POM's `aspen` profile, not its default modules, since a build of it needs the unpublished
Aspen artifacts above: a build without `-Paspen` leaves it out. Every command below passes `-Paspen`.

```bash
mvn -Paspen -pl janusgraph-aspen -am -DskipTests install        # once, for the upstream modules
mvn -Paspen -pl janusgraph-aspen test                           # the required suites, ~76 minutes
```

Tests run against one in-process Aspen per JVM (`InProcessAspenProvider`, test code only): a `TestNetwork` whose host
runs its stores on its own threads. Main code does not depend on Aspen's test jar.

### Required suites

`mvn -Paspen -pl janusgraph-aspen test` runs the store-level suites (`org.janusgraph.diskstorage.aspen.*Test`), the
bridge tests, and the graph-level suites (`org.janusgraph.graphdb.aspen.*Test`), each class in its own JVM, with the
default groups: the build leaves out `MEMORY_TESTS`, `PERFORMANCE_TESTS` and `BRITTLE_TESTS`. A single suite:

```bash
mvn -Paspen -pl janusgraph-aspen test -Dtest=AspenGraphTest
mvn -Paspen -pl janusgraph-aspen test -Dtest='org/janusgraph/graphdb/aspen/*Test'    # note the path form
```

`AspenGraphConcurrentTest` is a `PERFORMANCE_TESTS` suite, so a default build skips it. To run it (and the other graph
suites, brittle tests included) leave only `MEMORY_TESTS` out:

```bash
mvn -Paspen -pl janusgraph-aspen test -Dtest='org/janusgraph/graphdb/aspen/*Test,AspenManagementTest' \
    -Dtest.excluded.groups=MEMORY_TESTS
```

### Stretch suites

These mirror BerkeleyJE's TinkerPop and OLAP suites, are excluded from a default build by the parent POM (by class
name, or by group), and are not required to pass; see FINDINGS.md "Stretch suites" for what they did:

```bash
mvn -Paspen -pl janusgraph-aspen test -Dtest=AspenJanusGraphStructureTest
mvn -Paspen -pl janusgraph-aspen test -Dtest=AspenJanusGraphProcessTest
mvn -Paspen -pl janusgraph-aspen test -Dtest=AspenMultiQueryJanusGraphProcessTest
mvn -Paspen -pl janusgraph-aspen test -Dtest=AspenJanusGraphComputerTest
mvn -Paspen -pl janusgraph-aspen test -Dtest=AspenOLAPTest
mvn -Paspen -pl janusgraph-aspen test -Dtest=AspenGraphPerformanceMemoryTest -Dtest.excluded.groups=NONE
```

## Configuration

Select the backend with `storage.backend=aspen`. Options live under `storage.aspen` (`AspenStoreManager`):

| Option | Meaning |
|---|---|
| `storage.aspen.graph-name` | Name of the graph: one Aspen tree, registered under it. One writing instance per name (below) |
| `storage.aspen.client-provider` | Required. Class name of an `AspenClientProvider` which supplies the Aspen client |
| `storage.aspen.scan-page-size` | Entries read per page by range scans |
| `storage.aspen.commit-attempts` | Attempts of a commit that collides with another before it fails with a temporary exception |
| `storage.aspen.operation-timeout` | How long one blocking Aspen operation may take |

**Only ONE JanusGraph instance per Aspen graph name is supported for writing**, even within one JVM. The backend
reports `distributed(false)`, so JanusGraph's ID authority skips the claim wait that keeps instances from taking the
same ID block; two instances on one graph name can claim the same block. ID block claims are only safe with
`distributed(true)`, which is untested (FINDINGS.md "Behaviour gaps").

They are not in the generated `docs/configs/janusgraph-cfg.md`: the janusgraph-doc build that generates it does not
have this module on its classpath. The tests' provider and setup are `InProcessAspenProvider` and `AspenStorageSetup`.

## Classpath

Aspen needs newer versions of some libraries than the parent POM pins; this module overrides them for itself only
(see `pom.xml` and FINDINGS.md "Limits hit"). Aspen's `scribe-slf4j2_3` is excluded so JanusGraph keeps its own SLF4J
binding.
