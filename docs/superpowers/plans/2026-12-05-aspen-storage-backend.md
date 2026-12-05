# Aspen Storage Backend Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A `janusgraph-aspen` module (`storage.backend=aspen`) that stores a graph in one Aspen KeyValue TKVL and
passes JanusGraph's standard backend suites against an in-process Aspen.

**Architecture:** Java classes mirroring BerkeleyJE's (`AspenStoreManager`, `AspenKeyValueStore`, `AspenTx`,
`AspenLocks`) call a small blocking Scala facade (`GraphTree`) compiled in the same Maven module. A JanusGraph
transaction buffers writes and commits them in one Aspen transaction through one `prepareUpdates` batch; locks are a
JVM-local table plus Aspen per-key requirements in that batch. One Aspen change (requirement-only ops in
`prepareUpdates`) is made first, on Aspen's `janusgraph` branch.

**Tech Stack:** Java 8+/Maven (JanusGraph 1.3.0-SNAPSHOT), Scala 3.7.3 via `scala-maven-plugin` 4.9.x, Aspen
`io.github.aspen-ddp:aspen_3:0.1-SNAPSHOT` (+ `tests` classifier) from `sbt publishM2`, JUnit 5, ScalaTest (Aspen side).

**Spec:** `docs/superpowers/specs/2026-12-05-aspen-storage-backend-design.md`

## Global Constraints

- Aspen work happens in `/home/rakis/devel/aspen` on branch `janusgraph` (create it from `main`), following Aspen's
  root `CLAUDE.md` and `client/tkvl/CLAUDE.md`; update `client/tkvl/CLAUDE.md` for any behaviour change; after
  changing Aspen run `sbt publishLocal` there and `sbt test` in `../amoebafs` and `../amoeba-disk`; then
  `sbt publishM2` so Maven sees it.
- JanusGraph work happens on branch `aspen-experimental`.
- Tree: KeyValue-object TKVL, `ByteArrayKeyOrdering`. Tree key = `storeName` UTF-8 + `0x00` + JanusGraph key.
- Values live inline in the tree. No DataObject per value.
- A JanusGraph commit is exactly one Aspen transaction; never split. A commit failing for size fails and is recorded
  in `janusgraph-aspen/FINDINGS.md`.
- Reads are read-committed: no snapshot, no read-own-writes.
- Features: `orderedScan`, `keyOrdered`, `transactional`, `locking`, `keyConsistent` true; `supportsInterruption`,
  `optimisticLocking`, `cellTTL`, `distributed` false.
- Main code must not depend on Aspen's test jar; the in-process provider lives in `src/test`.
- Commit stats logged per commit: entries, locks, attempts, duration in ms.
- Aspen shortcomings are recorded in `FINDINGS.md` or fixed in Aspen, never worked around silently.

## Review Focus

- A scan of one store must never return keys of another store whose name extends it (`edgestore` vs
  `edgestore_lock_`): the `0x00` separator guarantees it; pinned by Task 5 `scanStaysInsideItsStore`.
- A scan that pages across many tree nodes while other transactions commit must return keys ascending, each at most
  once, and never past its end: Task 3 `scanAcrossPagesWithConcurrentInserts`.
- A transaction that writes a key twice, or puts then deletes it, commits only the last op: Task 5
  `lastWriteToAKeyWins`.
- A commit whose only effects are deletes of absent keys and lock checks must not fail as unpinned: Task 4
  `commitOfAbsentDeletesAndLockOnly`.
- A lock check on a key whose node the same batch splits must still be enforced: Task 1
  `requireAtRevisionSurvivesSplitOfItsNode`.

---

### Task 1: Aspen — requirement-only ops in `prepareUpdates`

**Files (in `/home/rakis/devel/aspen`, branch `janusgraph`):**
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/BatchOp.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/TieredKeyValueList.scala` (`prepareUpdates`)
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/KeyValueListNode.scala` (`planBatch`, its executor)
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/ListBatch.scala` (`empties`, staging)
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/DataObjectNodeEncoding.scala` (reject)
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/KeyValueError.scala` (new error)
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/CLAUDE.md`
- Test: `src/test/scala/io/github/aspen_ddp/aspen/client/tkvl/KeyValueNodePlanSuite.scala`,
  `src/test/scala/io/github/aspen_ddp/aspen/client/tkvl/TKVLBatchSuite.scala`

**Interfaces:**
- Produces:
  ```scala
  def prepareUpdates(inserts: List[TKVLInsert],
                     deletes: List[Key],
                     deletesAtRevision: List[(Key, ObjectRevision)] = Nil,
                     requireAtRevision: List[(Key, ObjectRevision)] = Nil,
                     requireAbsent: List[Key] = Nil)(using t: Transaction): Future[Unit]
  final case class KeyNotAbsent(key: Key) extends KeyValueError
  ```
  `BatchOp.Require(key: Key, revision: Option[ObjectRevision])` (`None` = must be absent). A key appears in at most
  one op of a batch (`BatchOp.from` throws `IllegalArgumentException` otherwise). Requirement ops add `KeyRevision` /
  `DoesNotExist` to the update of the node holding the key, alongside that node's writes; a node holding only
  requirement ops gets a requirement-only update (`t.update(ptr, None, None, reqs, Nil)`). Planning fails fast with
  `KeyNotAtRevision` / `KeyNotAbsent` when the node as read already contradicts a requirement. Requirement ops are
  not pins. DataObject trees reject them with `UnsupportedRequirement`.

- [ ] **Step 1: Create the branch** — `git -C /home/rakis/devel/aspen checkout -b janusgraph main`.

- [ ] **Step 2: Write failing plan tests in `KeyValueNodePlanSuite`**
  - `requireAtRevision only → requirement-only plan`: node holds `k@r`; `planBatch(shape, List(Require(k, Some(r))))`
    yields a plan whose requirements are exactly `List(KeyRevision(k, r))` and whose ops are empty.
  - `requireAbsent only`: node lacks `k`; requirements `List(DoesNotExist(k))`, no ops.
  - `require mismatch fails fast`: `Require(k, Some(other))` throws `KeyNotAtRevision(k, other)`; `Require(k, None)` on
    a held key throws `KeyNotAbsent(k)`.
  - `require rides with writes`: a put of `a` and `Require(b, Some(rb))` on one node → one `InPlace` change whose
    requirements contain `KeyRevision(b, rb)` and whose ops are only `Insert(a, ...)`.
  - `requireAtRevisionSurvivesSplitOfItsNode`: puts that force a split, plus `Require(b, Some(rb))` with `b` held;
    the split change's requirements contain `KeyRevision(b, rb)` whichever side `b` lands on.
  - `require kept when batch empties node`: removes of every held key plus `Require(x, None)` → `Empties` whose
    requirements contain `DoesNotExist(x)`.

- [ ] **Step 3: Run** `sbt 'testOnly *KeyValueNodePlanSuite'` — expected: compile failure (`Require` undefined).

- [ ] **Step 4: Implement** `BatchOp.Require`, the `from` validation, `KeyNotAbsent`, a requirement-only plan case
  (name it `RequirementsOnly(requirements: List[KeyRequirement])`), requirement threading through `InPlace`, split,
  `SplitMany` and `Empties` plans, and its executor staging. `ListBatch.empties` treats `Require` ops as neither
  removing nor putting (a node whose removes empty it still empties). `DataObjectNodeEncoding` throws
  `UnsupportedRequirement` for any `Require`.

- [ ] **Step 5: Run** `sbt 'testOnly *KeyValueNodePlanSuite'` — expected: PASS.

- [ ] **Step 6: Write failing integration tests in `TKVLBatchSuite`** (KV tree, existing fixtures):
  - `requireAtRevision commits when unchanged`: set `k`; read its revision; a transaction with
    `prepareUpdates(List(put a), Nil, requireAtRevision = List(k -> rev))` commits; `a` is present.
  - `requireAtRevision aborts after a competing write`: read `k`'s revision, overwrite `k` in another transaction,
    then the batch above fails (`KeyNotAtRevision` at prepare or `TransactionAborted` at commit) and `a` is absent.
  - `requireAbsent aborts when the key appears`: prepare with `requireAbsent = List(k)` before `k` is inserted by
    another committed transaction, then commit → aborted, nothing written.
  - `requirement-only batch needs replaySafe`: a batch of only requirements, marked `replaySafe`, commits; unmarked
    fails with `UnpinnedTransaction`.
  - `dataobject tree rejects require`: on a `DataObjectTKVL` the same call fails with `UnsupportedRequirement`.

- [ ] **Step 7: Run** `sbt 'testOnly *TKVLBatchSuite *KeyValueNodePlanSuite *TreeKindParitySuite'` — expected: PASS.
  Then `sbt test` — expected: no new failures versus `main`.

- [ ] **Step 8: Document** the new parameters and `KeyNotAbsent` in `client/tkvl/CLAUDE.md` (beside
  `prepareRequireRevisions`, noting that the batch form may share nodes with writes and the standalone form may not).

- [ ] **Step 9: Publish and check dependents** — `sbt publishLocal publishM2`; `sbt test` in `../amoebafs` and
  `../amoeba-disk` — expected: PASS. Confirm `~/.m2/repository/io/github/aspen-ddp/aspen_3/0.1-SNAPSHOT/` holds the
  main jar and the `-tests` jar.

- [ ] **Step 10: Commit** (Aspen repo) — `git commit -am "TKVL batches take requirement-only key checks"`.

---

### Task 2: Module scaffold, in-process Aspen, `GraphTree` open/get/put

**Files:**
- Modify: `pom.xml` (add `<module>janusgraph-aspen</module>` after `janusgraph-berkeleyje`)
- Create: `janusgraph-aspen/pom.xml`
- Create: `janusgraph-aspen/README.md` (prerequisite: `sbt publishM2` in `../aspen` on branch `janusgraph`)
- Create: `janusgraph-aspen/FINDINGS.md` (headings: Aspen changes, Limits hit, Behaviour gaps, Commit size)
- Create: `janusgraph-aspen/src/main/scala/org/janusgraph/diskstorage/aspen/bridge/AspenClientProvider.scala`
- Create: `janusgraph-aspen/src/main/scala/org/janusgraph/diskstorage/aspen/bridge/GraphTree.scala`
- Create: `janusgraph-aspen/src/main/scala/org/janusgraph/diskstorage/aspen/bridge/Values.scala`
- Create: `janusgraph-aspen/src/test/scala/org/janusgraph/diskstorage/aspen/InProcessAspenProvider.scala`
- Test: `janusgraph-aspen/src/test/java/org/janusgraph/diskstorage/aspen/bridge/GraphTreeTest.java`

**Interfaces:**
- Consumes: Task 1's `prepareUpdates`.
- Produces (Scala, package `org.janusgraph.diskstorage.aspen.bridge`, Java-callable; checked exceptions declared
  with `@throws`):
  ```scala
  trait AspenClientProvider:
    def client: AspenClient
    def allocationPool: PoolId          // pool for the tree's host object and nodes

  final class ReadResult(val value: Array[Byte], val revision: ObjectRevision)
  final class Entry(val key: Array[Byte], val value: Array[Byte])
  final class LockCheck(val key: Array[Byte], val revision: java.util.Optional[ObjectRevision]) // empty = absent
  final class CommitBatch(val puts: java.util.List[Entry],
                          val deletes: java.util.List[Array[Byte]],
                          val locks: java.util.List[LockCheck])
  final class CommitStats(val entries: Int, val locks: Int, val attempts: Int, val millis: Long)

  object GraphTree:
    @throws[BackendException] def open(provider: AspenClientProvider, graphName: String,
                                       timeout: java.time.Duration): GraphTree
  final class GraphTree:
    @throws[BackendException] def get(key: Array[Byte]): java.util.Optional[ReadResult]
    @throws[BackendException] def commit(batch: CommitBatch, maxAttempts: Int): CommitStats   // puts only in Task 2
  ```
  Test-side: `class InProcessAspenProvider extends AspenClientProvider` (public no-arg constructor) over one
  JVM-wide `TestNetwork`.

- [ ] **Step 1: Write `janusgraph-aspen/pom.xml`** — parent `janusgraph` 1.3.0-SNAPSHOT; deps `janusgraph-core`,
  `io.github.aspen-ddp:aspen_3:0.1-SNAPSHOT` (exclude `com.outr:scribe-slf4j2_3`, so JanusGraph keeps its own SLF4J
  binding), test deps `janusgraph-backend-testutils`, `aspen_3` classifier `tests`; `scala-maven-plugin` with
  `scalaVersion` 3.7.3 running `add-source`, `compile` (phase `process-resources`, so Java sees Scala classes) and
  `testCompile`; surefire and test-jar config copied from `janusgraph-berkeleyje/pom.xml`.

- [ ] **Step 2: Resolve the classpath** — run `mvn -pl janusgraph-aspen -am -DskipTests install` and
  `mvn -pl janusgraph-aspen dependency:tree`. Where the parent's `dependencyManagement` pins a version below what
  Aspen needs (known: `netty4.version` 4.1.138 vs Aspen's 4.2.19; `protobuf.version` 3.25.9 vs scalapb's), override
  it in this module's own `<dependencyManagement>`, and add `requireUpperBoundDeps` excludes only for this module if
  the enforcer fails. Expected: the build succeeds. Record each override in `FINDINGS.md` under "Limits hit".

- [ ] **Step 3: Write `GraphTreeTest`** (JUnit 5) with a fresh graph name per test (`"t-" + UUID`):
  - `openCreatesEmptyTree`: `get("a")` is empty.
  - `putThenGet`: commit puts `a→1`, `b→2`; `get("a")` holds `1` and a non-null revision.
  - `reopenSeesSameTree`: commit in one `GraphTree`, `open` again with the same name, `get` sees the value.
  - `concurrentOpensOfNewGraphAgree`: 4 threads `open` one new name, each commits a distinct key; every key is
    visible through each instance.
  - `manyPutsSplitNodes`: commit 5,000 puts of 16-byte keys in batches of 500; every key reads back.

- [ ] **Step 4: Run** `mvn -pl janusgraph-aspen test -Dtest=GraphTreeTest` — expected: compile failure.

- [ ] **Step 5: Implement `InProcessAspenProvider`** — a lazily created JVM singleton `TestNetwork(ec, threading =
  ec => new StoreThreadPool(maxThreads = 3), hostOptions = TestNetwork.HostOptions(clientStatusCache = true))`, `ec` a
  fixed pool of 8 daemon threads; `client = net.client`; `allocationPool = Radicle.poolId`. No shutdown (crash-only).
  If the threaded network needs driving to make progress (anything that hangs here), fix that in Aspen's
  `TestNetwork` on the `janusgraph` branch (Task 1's publish steps apply) and record it in `FINDINGS.md`.

- [ ] **Step 6: Implement `GraphTree.open` / `get` / `commit` (puts)** — the host object's registration id is
  `UUID.nameUUIDFromBytes(("janusgraph-aspen:" + graphName).getBytes(UTF_8))`; the tree root lives in that KV host
  object under key `Key(Array[Byte](0))`. Open: `getRegisteredKeyValueObject(id)`; if unregistered, transaction A
  allocates the host object from `allocationPool` and `prepareRegisterObject`s it; transaction B (marked
  `replaySafe`, as in `TKVLSuite`) runs `KVObjectRootManager.createNewTree(..., ByteArrayKeyOrdering,
  SinglePoolNodeAllocator(client, pool), Map())`. A lost race at either step re-reads and continues from what exists
  (registered but no root ⇒ run B). Keep one `KVObjectRootManager`; `getTree()` per call. Await every Future with
  the configured timeout; timeout ⇒ `TemporaryBackendException`, other failures ⇒ `PermanentBackendException`.
  `commit` builds one transaction with `prepareUpdates(inserts = puts as TKVLInsert)` and commits it; if the
  batch is empty it is not committed. **Pinning (controller ruling):** every commit adds its writer-slot put to the
  same batch — key `_aspen_pin` + `0x00` + 16-byte manager UUID (one random UUID per `GraphTree` instance) + 4-byte
  big-endian slot index, value an 8-byte commit counter, `TKVLInsert(requiredRevision = Some(slotRevision))`. Slots
  come from a per-`GraphTree` pool (borrowed for the duration of one commit, returned after). A new slot is created by
  a `MustNotExist` put in its own transaction marked `replaySafe("creates an unused writer pin slot")`. After a slot
  commit its revision is `ObjectRevision(tx.id)`; after `KeyNotAtRevision` or an unknown outcome, re-read it. Java
  sees revisions as `java.util.UUID` (`ReadResult.revision: UUID`, `LockCheck.revision: Optional[UUID]`).

- [ ] **Step 7: Run** `mvn -pl janusgraph-aspen test -Dtest=GraphTreeTest` — expected: PASS.

- [ ] **Step 8: Commit** — `git add pom.xml janusgraph-aspen && git commit -m "Add janusgraph-aspen module with Aspen graph tree facade"`.

---

### Task 3: `GraphTree.scan`

**Files:**
- Modify: `janusgraph-aspen/src/main/scala/org/janusgraph/diskstorage/aspen/bridge/GraphTree.scala`
- Test: `janusgraph-aspen/src/test/java/org/janusgraph/diskstorage/aspen/bridge/GraphTreeScanTest.java`

**Interfaces:**
- Produces: `@throws[BackendException] def scan(start: Array[Byte], endExclusive: Array[Byte], pageSize: Int): java.util.Iterator[Entry]`
  — lazy; ascending unsigned-byte order; `start` inclusive, `endExclusive` exclusive; fetches at most `pageSize`
  entries per page; a page read failing inside `hasNext`/`next` throws `org.janusgraph.core.JanusGraphException`
  wrapping the `BackendException`.

- [ ] **Step 1: Write `GraphTreeScanTest`:**
  - `emptyRange`: start == end → no entries.
  - `rangeIsHalfOpen`: keys `a,b,c,d`; `scan(b, d)` → `b, c`.
  - `unsignedOrder`: keys `0x01`, `0x7f`, `0x80`, `0xff` come back in that order.
  - `pagesJoinSeamlessly`: 1,000 keys, `pageSize` 7 → all 1,000 in order, no duplicates.
  - `scanAcrossPagesWithConcurrentInserts`: 2,000 even keys; while iterating with `pageSize` 13, another thread
    commits 500 odd keys; result is strictly ascending, has no duplicates, contains every even key, nothing ≥ end.

- [ ] **Step 2: Run** `mvn -pl janusgraph-aspen test -Dtest=GraphTreeScanTest` — expected: compile failure.

- [ ] **Step 3: Implement** with `TieredKeyValueList.foreachFrom(minKey, fn, stopWhen)`: each page starts at the
  page-start key, collects entries `< endExclusive` until `pageSize`, then stops; the next page starts at the last
  key + `0x00` (the smallest key above it).

- [ ] **Step 4: Run** the test — expected: PASS.

- [ ] **Step 5: Commit** — `git commit -am "GraphTree: paged range scans"`.

---

### Task 4: `GraphTree.commit` — deletes, lock checks, retries, errors; `clear` / `isEmpty`

**Files:**
- Modify: `janusgraph-aspen/src/main/scala/org/janusgraph/diskstorage/aspen/bridge/GraphTree.scala`
- Test: `janusgraph-aspen/src/test/java/org/janusgraph/diskstorage/aspen/bridge/GraphTreeCommitTest.java`

**Interfaces:**
- Produces: full `commit(batch, maxAttempts): CommitStats`; `@throws[BackendException] def clear(): Unit`;
  `@throws[BackendException] def isEmpty: Boolean`.
  Commit maps each lock by what the batch does to its key (spec "Locking"): put+present ⇒
  `TKVLInsert(requiredRevision = Some(rev))`; put+absent ⇒ `TKVLInsert(requireDoesNotExist = true)`;
  delete+present ⇒ `deletesAtRevision`; delete+absent ⇒ `requireAbsent` (and no delete); unwritten ⇒
  `requireAtRevision` / `requireAbsent`. Every commit is pinned by its writer slot (Task 2); no `replaySafe` on graph
  commits. Errors: a lock-derived failure at
  prepare (`KeyNotAtRevision`, `KeyNotAbsent`, `KeyAlreadyExists`) ⇒ `PermanentLockingException`;
  `TransactionAborted` ⇒ re-read every lock key; any not as recorded ⇒ `PermanentLockingException`, else retry with a
  fresh transaction, up to `maxAttempts`, then `TemporaryBackendException`; `TransactionOutcomeUnknown` ⇒
  `PermanentBackendException` saying the outcome is unknown; anything else ⇒ `PermanentBackendException`.

- [ ] **Step 1: Write `GraphTreeCommitTest`:**
  - `deleteRemoves`: put `a`, then delete `a` → `get(a)` empty.
  - `deleteOfAbsentKeyIsNoop`: delete `zz` on an empty tree commits; `attempts == 1`.
  - `lockUnchangedCommits`: read `k` (revision r); commit put `x` with lock `(k, r)` → succeeds.
  - `lockChangedFails`: read `k`'s revision; another commit overwrites `k`; commit with lock `(k, r)` throws
    `PermanentLockingException`, `x` absent.
  - `lockAbsentFailsWhenKeyAppears`: lock `(k, empty)`; another commit inserts `k`; commit throws
    `PermanentLockingException`.
  - `lockOnWrittenKeyUsesRevision`: lock `(k, r)` and put `k` in the same batch; a competing overwrite of `k` first ⇒
    `PermanentLockingException`; without it ⇒ commits.
  - `commitOfAbsentDeletesAndLockOnly`: batch = delete of absent `q` + lock `(k, r)` unchanged → commits (no
    `UnpinnedTransaction`).
  - `unlockedCollisionRetries`: 8 threads each commit put `hot→threadId` 20 times; all commits succeed; final value is
    one of the thread ids; some `CommitStats.attempts > 1` is allowed, none exceed `maxAttempts`.
  - `commitOfTenThousandEntriesIsAtomic`: one batch of 10,000 puts commits (or fails as a whole: then no key is
    present and the failure is written to `FINDINGS.md` "Commit size"); print `CommitStats` for 100 / 1,000 / 10,000
    entries.
  - `clearEmptiesTree`: put 100 keys, `clear()`, `isEmpty` true, then put/get works.

- [ ] **Step 2: Run** `mvn -pl janusgraph-aspen test -Dtest=GraphTreeCommitTest` — expected: failures.

- [ ] **Step 3: Implement** as in Interfaces. `clear`: `deleteTree(None)` then `createNewTree` into the same host
  slot; if Aspen leaves the root entry so that re-creation is refused, fix that in Aspen (Task 1's publish steps) or
  record why not in `FINDINGS.md`.

- [ ] **Step 4: Run** the test — expected: PASS. Copy the stats from the size test into `FINDINGS.md` "Commit size".

- [ ] **Step 5: Commit** — `git commit -am "GraphTree: atomic commits with lock checks and retries"`.

---

### Task 5: Java backend — store manager, store, transaction, lock table; `KeyValueStoreTest`

**Files:**
- Create: `janusgraph-aspen/src/main/java/org/janusgraph/diskstorage/aspen/AspenStoreManager.java`
- Create: `janusgraph-aspen/src/main/java/org/janusgraph/diskstorage/aspen/AspenKeyValueStore.java`
- Create: `janusgraph-aspen/src/main/java/org/janusgraph/diskstorage/aspen/AspenTx.java`
- Create: `janusgraph-aspen/src/main/java/org/janusgraph/diskstorage/aspen/AspenLocks.java`
- Modify: `janusgraph-core/src/main/java/org/janusgraph/diskstorage/StandardStoreManager.java` (add
  `ASPEN("org.janusgraph.diskstorage.aspen.AspenStoreManager", "aspen")`)
- Create: `janusgraph-aspen/src/test/java/org/janusgraph/AspenStorageSetup.java`
- Test: `janusgraph-aspen/src/test/java/org/janusgraph/diskstorage/aspen/AspenKeyValueTest.java`,
  `janusgraph-aspen/src/test/java/org/janusgraph/diskstorage/aspen/AspenBackendBehaviourTest.java`

**Interfaces:**
- Consumes: `GraphTree` (Tasks 2–4).
- Produces:
  - `AspenStoreManager extends AbstractStoreManager implements OrderedKeyValueStoreManager`, constructor
    `(Configuration)`. Config namespace `storage.aspen` (`ASPEN_NS`) with `ConfigOption`s: `GRAPH_NAME`
    (`graph-name`, String, default `"janusgraph"`), `CLIENT_PROVIDER` (`client-provider`, String class name, no
    default; missing ⇒ `PermanentBackendException`), `SCAN_PAGE_SIZE` (`scan-page-size`, int, 1000),
    `COMMIT_ATTEMPTS` (`commit-attempts`, int, 10), `OPERATION_TIMEOUT` (`operation-timeout`, Duration, 60 s).
    `exists()` = `!tree.isEmpty()`; `clearStorage()` = `tree.clear()`; `getLocalKeyPartition` and `getSlices` throw
    `UnsupportedOperationException`; `mutateMany` applies to the tx buffer.
  - `AspenLocks`: like `BerkeleyJELocks`, keyed by graph name, ref-counted by open managers;
    `ConcurrentMap<StaticBuffer, AspenTx> holders()` over full tree keys.
  - `AspenTx extends AbstractStoreTransaction`: buffer `LinkedHashMap<StaticBuffer, StaticBuffer>` (null value =
    delete, last op per key wins), locks `Map<StaticBuffer, Optional<ObjectRevision>>`; `commit()` sends one
    `CommitBatch`, logs `CommitStats` at DEBUG, then releases its locks (also on failure); `rollback()` drops buffer
    and releases locks. When `transactional` is false the tx is auto-commit: each `insert`/`delete` commits at once.
  - `AspenKeyValueStore implements OrderedKeyValueStore`: prefix = name UTF-8 + `0x00`; `getSlice` scans
    `[prefix+start, prefix+end)`, strips the prefix, applies `KeySelector` like BerkeleyJE; `acquireLock` takes the
    table lock (contention ⇒ `PermanentLockingException`, re-entry allowed), reads the key, compares with
    `expectedValue` (mismatch ⇒ `PermanentLockingException`), records the revision; `insert` ignores `ttl`.
  - `AspenStorageSetup.getAspenConfiguration(String graphName)` and `getAspenGraphConfiguration()` (backend `aspen`,
    provider `org.janusgraph.diskstorage.aspen.InProcessAspenProvider`, `DROP_ON_CLEAR` false).

- [ ] **Step 1: Write tests.** `AspenKeyValueTest extends KeyValueStoreTest` with `openStorageManager()` returning a
  manager on `AspenStorageSetup.getAspenConfiguration("kv-test")`. `AspenBackendBehaviourTest`:
  - `scanStaysInsideItsStore`: stores `edgestore` and `edgestore_lock_` each hold keys `0x00` and `0xff…`; a full scan
    of `edgestore` (start empty, end `0xff×8`) returns only its own two keys.
  - `lastWriteToAKeyWins`: in one tx put `k→1`, put `k→2`, put `j→1`, delete `j`; after commit `k=2`, `j` absent.
  - `readsSeeCommittedOnly`: a put buffered in tx1 is invisible to `get` in tx1 and tx2 until tx1 commits.
  - `rollbackDiscards`: put then rollback ⇒ absent.
  - `nonTransactionalWritesImmediately`: with `storage.transactions=false`, an insert is visible to another tx before
    any commit.
  - `secondLockFailsAtOnce`: two txs from two managers on one graph lock the same key; the second
    `acquireLock` throws `PermanentLockingException`; after the first commits, the lock is free.
  - `missingProviderFails`: no `client-provider` ⇒ constructor throws `PermanentBackendException`.

- [ ] **Step 2: Run** `mvn -pl janusgraph-aspen test -Dtest='AspenKeyValueTest,AspenBackendBehaviourTest'` —
  expected: compile failure.

- [ ] **Step 3: Implement** the four classes, the `StandardStoreManager` entry, and `AspenStorageSetup`.

- [ ] **Step 4: Run** the tests — expected: PASS (rebuild `janusgraph-core` first: `mvn -pl janusgraph-core install -DskipTests`).

- [ ] **Step 5: Commit** — `git add janusgraph-aspen janusgraph-core/src/main/java/org/janusgraph/diskstorage/StandardStoreManager.java && git commit -m "Aspen store manager, store and transactions"`.

---

### Task 6: Store-level suites

**Files (all under `janusgraph-aspen/src/test/java/org/janusgraph/diskstorage/aspen/`, mirroring the BerkeleyJE ones
of the same purpose):**
- Create: `AspenFixedLengthKCVSTest.java`, `AspenVariableLengthKCVSTest.java`, `AspenLockKeyColumnValueStoreTest.java`,
  `AspenLogTest.java`, `AspenIDBlockClaimsTest.java`

**Interfaces:**
- Consumes: `AspenStoreManager`, `AspenStorageSetup` (Task 5).

- [ ] **Step 1: Write the five classes** after their `Berkeley*` counterparts, using `AspenStorageSetup`.
  `AspenLockKeyColumnValueStoreTest`: `openStorageManager(int id, Configuration)` returns a manager on one shared graph
  name for every id; override `testRemoteLockContention` exactly as `BerkeleyLockKeyColumnValueStoreTest` does (second
  manager's `acquireLock` throws at once; after the first commits, the second locks with the new expected value and
  commits); `@Disabled("An Aspen backend lock is held until its transaction commits or rolls back")` on
  `expiredLocalLockIsIgnored`, `expiredRemoteLockIsIgnored`, `repeatLockingDoesNotExtendExpiration`. Disable
  `testLocksOnMultipleStores` only if it fails for the reason BerkeleyJE gives (mock locker / expected-value checking
  store), quoting that reason.

- [ ] **Step 2: Run** `mvn -pl janusgraph-aspen test -Dtest='Aspen*KCVSTest,AspenLockKeyColumnValueStoreTest,AspenLogTest,AspenIDBlockClaimsTest'`
  — expected: PASS. For each failure: if Aspen lacks what the test needs, fix it in Aspen (Task 1's branch and publish
  steps) or record it in `FINDINGS.md` "Behaviour gaps" with the test name and `@Disabled` quoting the entry; backend
  bugs get fixed.

- [ ] **Step 3: Commit** — `git add janusgraph-aspen && git commit -m "Aspen: store-level backend suites"`.

---

### Task 7: Graph-level suites

**Files (under `janusgraph-aspen/src/test/java/org/janusgraph/graphdb/aspen/`, mirroring `graphdb/berkeleyje/`):**
- Create: `AspenGraphTest.java` (`JanusGraphTest`), `AspenGraphConcurrentTest.java`, `AspenOperationCountingTest.java`,
  `AspenPartitionGraphTest.java`
- Create: `janusgraph-aspen/src/test/java/org/janusgraph/graphdb/database/management/AspenManagementTest.java`
  (mirrors `BerkeleyManagementTest`)
- Not ported: `BerkeleyTransactionTest` (BerkeleyJE-specific cursor behaviour, not a shared suite); transaction
  behaviour is covered by `JanusGraphTest` and Task 5's `AspenBackendBehaviourTest`.

**Interfaces:**
- Consumes: `AspenStorageSetup.getAspenGraphConfiguration()`.

- [ ] **Step 1: Write the classes** after their BerkeleyJE counterparts. Port BerkeleyJE overrides only where the
  reason also holds for Aspen; skip TTL tests (`cellTTL` false makes JanusGraph skip most) and BerkeleyJE-config tests.

- [ ] **Step 2: Run** `mvn -pl janusgraph-aspen test -Dtest='org.janusgraph.graphdb.aspen.*,AspenManagementTest'`
  — expected: PASS, with failures handled as in Task 6 Step 2.

- [ ] **Step 3: Commit** — `git commit -am "Aspen: graph-level backend suites"` (after `git add` of new files).

---

### Task 8: Stretch suites and findings

**Files:**
- Create (in the packages BerkeleyJE uses, e.g. `org/janusgraph/blueprints/` for the providers): `AspenGraphProvider.java`, `AspenProcessStandardSuite.java`,
  `AspenJanusGraphProcessTest.java`, `AspenJanusGraphStructureTest.java`, `AspenGraphComputerProvider.java`,
  `AspenJanusGraphComputerTest.java`, `AspenOLAPTest.java`, `AspenGraphPerformanceMemoryTest.java`
- Modify: `janusgraph-aspen/FINDINGS.md`, `janusgraph-aspen/README.md`

- [ ] **Step 1: Write the stretch classes** after their BerkeleyJE counterparts (TinkerPop ones tagged as BerkeleyJE
  tags them, so they stay out of the default run if BerkeleyJE's are).

- [ ] **Step 2: Run each once** — record pass/fail counts and any Aspen-attributable failures in `FINDINGS.md`. These
  do not gate completion.

- [ ] **Step 3: Finish `FINDINGS.md`** — every Aspen change with its reason and commit, every override/disable with
  its reason, classpath overrides, and the commit-size observations (does commit time grow faster than entry count?).
  `README.md`: how to build (publishM2 first), configure (`storage.aspen.*`), and run the suites.

- [ ] **Step 4: Run the required set once more** — `mvn -pl janusgraph-aspen test` — expected: PASS.

- [ ] **Step 5: Commit** — `git add janusgraph-aspen && git commit -m "Aspen: stretch suites and findings"`.
