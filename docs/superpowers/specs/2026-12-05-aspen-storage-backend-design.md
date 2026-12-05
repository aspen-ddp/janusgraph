# JanusGraph storage backend on Aspen — design

## Intent

Prove out Aspen (`../aspen`, a Scala 3 distributed object store with multi-object ACD transactions) with a
demanding, real-world application: JanusGraph. The deliverable is a new JanusGraph storage backend, modelled on the
BerkeleyJE backend (`janusgraph-berkeleyje`), that keeps all graph data in Aspen.

Success is **JanusGraph's standard backend test suites passing against an Aspen system running in-process** in the
test JVM.

## Goals

- A `janusgraph-aspen` Maven module, selectable with `storage.backend=aspen`, implementing JanusGraph's
  `OrderedKeyValueStoreManager` / `OrderedKeyValueStore`, as BerkeleyJE does.
- All of a JanusGraph transaction's writes commit atomically as one Aspen transaction.
- Locking (`acquireLock` with an expected value) enforced by Aspen's per-key revision requirements.
- The standard test suites pass (see Testing).

## Non-goals

- Running against a real multi-host Aspen cluster, or multiple JanusGraph instances across machines. The design keeps
  a seam for it (below) but builds and tests only the in-process mode.
- Performance tuning or benchmarks.
- Cell TTL (Aspen has no expiry). The backend reports `cellTTL(false)`.
- `getLocalKeyPartition` (unsupported, as in BerkeleyJE).

## Anti-goals

- Hiding Aspen shortcomings inside the backend. The point is to exercise Aspen: where Aspen lacks something the
  backend needs, record it (see Aspen gaps) rather than paper over it with a mechanism that defeats Aspen's guarantees.
- Storing each value in its own DataObject. JanusGraph's values are tiny (one entry per edge/property); an object per
  entry would make every insert an allocation and every scan one read per entry.

## Constraints

- Aspen is Scala 3 (3.7.x), built with sbt; JanusGraph is Java with Maven. Aspen is consumed via `sbt publishM2`
  (main jar plus its published test jar, which holds `TestNetwork`).
- Aspen transaction rules (Aspen root `CLAUDE.md`): each object updated at most once per transaction; every transaction
  needs a pin or `replaySafe`; collisions are expensive.
- Aspen's 20 s transaction horizon is measured from `TransactionBuilder` building the transaction at `commit()`
  (`TransactionBuilder.scala:106`), not from when preparation starts, so buffering a JanusGraph transaction's writes
  and preparing them at commit is not limited by it.
- Aspen's `ByteArrayKeyOrdering` is unsigned lexicographic, identical to `StaticBuffer.compareTo`, so tree order is
  JanusGraph's scan order.

## Approaches considered

- **A. Java backend + thin Scala facade in one Maven module (chosen).** `scala-maven-plugin` compiles a small Scala
  package next to the Java one. The Java classes mirror BerkeleyJE's (`AspenStoreManager`, `AspenKeyValueStore`,
  `AspenTx`); the Scala facade turns Aspen's Futures/`using` parameters into blocking Java-friendly calls. Chosen
  because the backend reads side by side with BerkeleyJE (useful when the goal is to show Aspen can do the same job),
  and one module keeps the change-build-test loop short.
- **B. Facade as a separate sbt project**, published to Maven; pure-Java module. Rejected: every boundary change means
  editing and republishing in two places.
- **C. Whole backend in Scala** inside the Maven module. Rejected: least code, but outside JanusGraph's conventions and
  no longer comparable with BerkeleyJE.

## Design

### Data layout

- One Aspen **KeyValue-object TKVL** (`TieredKeyValueList`, `ByteArrayKeyOrdering`) per graph. Values are stored inline
  in tier-0 nodes. The KV kind (not `DataObjectTKVL`) is required: it keeps per-key revisions, which writes and
  locking rely on, and tolerates concurrent writers.
- JanusGraph's named stores (`edgestore`, `graphindex`, `system_properties`, `janusgraph_ids`, logs, ...) share the tree.
  Tree key = `storeName UTF-8 bytes` + `0x00` + JanusGraph key. Store names contain no `0x00`, so each store's keys are
  contiguous and keep their relative order. *(My call.)*
- The tree's root is created on first open and found again by graph name through Aspen's registry
  (`registerObject`/`getRegisteredKeyValueObject` or `registerId`, builder's choice). `clearStorage` deletes the tree
  (`deleteTree`) and its registration; `exists` reports whether the registration is present and the tree non-empty.

### Transactions

- `AspenTx` (extends `AbstractStoreTransaction`) buffers mutations in memory: per tree key, the last put or delete
  wins. Nothing is sent to Aspen before `commit()`.
- Reads (`get`, `getSlice`) go straight to the tree and see committed data only; they do not see the transaction's
  own buffered writes. JanusGraph tracks its own uncommitted changes above the storage layer, as it does for the
  Cassandra and HBase backends. *(My call; if a suite proves this wrong, reads overlay the buffer.)*
- `commit()`: one Aspen transaction, built with a single `TieredKeyValueList.prepareUpdates(inserts, deletes, ...)`
  batch so each tree node is updated once, then committed and awaited. An empty buffer with no locks commits nothing.
  `rollback()` drops the buffer.
- Implicit transactions: `mutateMany` and the store's `insert`/`delete` always run under the `StoreTransaction`
  JanusGraph passes; where that transaction is not an open `AspenTx` with buffering semantics (e.g. a manager-level
  call outside a graph transaction), the backend creates its own Aspen transaction for the operation and commits it
  at once.
- Retries: Aspen aborts caused by concurrent writes to the same keys (puts are `Checked` by default) are retried by
  re-preparing the batch from fresh reads, giving last-writer-wins for unlocked keys. Aspen does not say which
  requirement failed, so after an abort the backend re-reads the locked keys: if any differs from its recorded
  revision (or now exists when it was absent), the commit fails with `PermanentLockingException`; otherwise it retries.
  *(My call.)*
- Isolation: reads are read-committed only. There is no snapshot and no read-set validation, and a scan that pages
  across nodes may see commits that land mid-scan. Tests that need stronger isolation are recorded (see Aspen gaps and
  findings), not worked around. *(My call.)*
- Commit size: Aspen in principle has no limit on a transaction's size, though very large commits may perform badly.
  A JanusGraph commit is never split across Aspen transactions, since that would break atomicity. If a commit fails
  because of its size, it fails, and the failure is recorded. The backend logs each commit's entry count, lock count, attempts
  and duration, so the effect of large commits on performance can be seen. *(Decided with the user.)*

### Locking

Two layers, decided with the user (option 1 of three: the others were JanusGraph's generic `ConsistentKeyLocker`,
which bypasses Aspen's checks, and lock entries held in Aspen, which need expiry):

- **JVM-local lock table**, like `BerkeleyJELocks`: shared by every store manager in the JVM that opens the same
  graph (keyed by graph name, reference-counted by open managers). `acquireLock` takes the key's lock for the
  transaction, or fails at once with `PermanentLockingException` if another transaction holds it; a transaction may
  re-take its own lock. Locks are released when the transaction commits or rolls back, after the Aspen outcome is
  known. This is what JanusGraph's lock tests expect of a store with `locking=true` within one JVM.
- **Aspen commit-time checks** decide everything across processes and are what keeps data correct.
  `acquireLock(key, expectedValue, tx)` reads the key now; if its value differs from `expectedValue`, it fails at once
  with `PermanentLockingException`. Otherwise it records `(key, revision-as-read or absent)`. At commit each recorded
  lock becomes a requirement in the same Aspen transaction and the same batch:
  - key also put by the transaction: an `AtRevision` put (present) or a `MustNotExist` put (absent);
  - key also deleted: a delete at the revision (`deletesAtRevision`) if present; if absent, an "absent" check;
  - key not written: a requirement-only check, "held at revision" or "absent".
  Requirement-only checks must be able to share a tree node with the batch's writes (Aspen allows one update per
  object per transaction, and `prepareRequireRevisions` may not touch nodes the transaction otherwise updates), so they
  are added to `prepareUpdates` itself. This is the Aspen change (see Aspen changes).
- Any lock requirement failing aborts the commit → `PermanentLockingException`.
- Every commit is pinned by its writer slot (see Pinning), lock-only commits included.
- `testRemoteLockContention` is overridden as BerkeleyJE overrides it (managers in one JVM share the lock table), and
  the lock-expiry tests (`expiredLocalLockIsIgnored`, `expiredRemoteLockIsIgnored`,
  `repeatLockingDoesNotExtendExpiration`) are disabled: these locks are held until commit or rollback.

### Pinning (added during implementation)

Aspen requires every transaction to carry a pin. A put of a key the tree does not hold carries only `DoesNotExist`,
which is not a pin, and marking such a commit `replaySafe` would be false: a replay after a later delete would bring
the key back. So every commit also rewrites a **writer slot** key: reserved prefix `_aspen_pin` + `0x00` + 16-byte
manager UUID + 4-byte big-endian slot index, value an 8-byte commit counter, written as an `AtRevision` put at the
revision the slot had after its last commit. Slots come from a per-`GraphTree` pool, one commit per slot at a time, so
slot writes never collide (KV requirements are per key). A slot is created lazily by a `MustNotExist` put in its own
`replaySafe` transaction (a replay fails `DoesNotExist` or recreates an unused slot). After `KeyNotAtRevision` or an
unknown outcome the slot's revision is re-read. Slot keys are never visible to JanusGraph (no store name starts with
`_aspen_pin`; `AspenKeyValueStore` refuses such names). No `replaySafe` is used for graph commits.

### Store features

Mirror BerkeleyJE's: `orderedScan`, `keyOrdered`, `transactional`, `locking`, `keyConsistent` true;
`supportsInterruption`, `cellTTL` false; `optimisticLocking` true (amended in Task 7: Aspen commits are first-committer-wins, which is what JanusGraphTest expects of an optimistic store); `distributed` false for now. *(My call; adjust if a suite
requires otherwise.)* Amended at the final review: with `distributed` false JanusGraph's ID block claims skip their
wait, so only one JanusGraph instance per Aspen graph name is supported for writing, even in one JVM
(FINDINGS.md "Behaviour gaps").

### Scala facade (`org.janusgraph.diskstorage.aspen.scala` or similar)

A small, blocking API the Java classes call, e.g.:

- `AspenGraphTree.open(client, graphName)`, `.delete()`, `.exists()`
- `get(key): Optional[(value, revision)]`
- `scan(startInclusive, endExclusive): java.util.Iterator[(key, value)]`, fetched lazily in pages
  (`foreachFrom` with `stopWhen`) so a large scan does not load the whole range at once
- `commit(puts, deletes, locks)` with the retry policy above, mapping Aspen errors to JanusGraph exceptions:
  `TransactionAborted` from a lock requirement → `PermanentLockingException`; `TransactionOutcomeUnknown` →
  `PermanentBackendException` with a clear message *(my call; not expected in-process)*, as is a timeout or interrupt
  while awaiting a commit already sent (amended at the final review; a timeout while still preparing stays
  `TemporaryBackendException`); other failures → `PermanentBackendException`.

Futures are awaited inside the facade; Java code never sees a Scala type beyond simple value holders.

### Connecting to Aspen

- An `AspenClientProvider` seam returns an `AspenClient`, and a config option (e.g. `storage.aspen.client-provider`)
  names the class. The only implementation built now lives in the module's **test** code. It starts one shared
  in-process `TestNetwork` per JVM in threaded mode (`StoreThreadPool` threading, as `ThreadedHostSuite` does, not the
  default lockstep mode, which needs the test to drive events and would hang a blocking facade) with
  `HostOptions(clientStatusCache = true)`. That setting makes a read straight after a commit see that commit, which
  JanusGraph's tests and the lock checks depend on. *(My call.)* Main code therefore does not depend on Aspen's test jar.
- A real-cluster provider (reading `aspen-client-config.yaml`) is a non-goal; the seam is there so it can be added.

### Build

- New module `janusgraph-aspen`, added to the root `pom.xml` beside `janusgraph-berkeleyje`.
- `scala-maven-plugin` (Scala 3, version matching Aspen's) compiles `src/main/scala` alongside `src/main/java`.
- Depends on `io.github.aspen-ddp:aspen_3:0.1-SNAPSHOT` (from `sbt publishM2` in `../aspen`), and on Aspen's test jar
  in test scope only (for `TestNetwork`).
- Precondition: run `sbt publishM2` in `../aspen` (on its `janusgraph` branch) before building the module. This is
  documented in the module's README; it is not automated.
- Registered as a backend shorthand (`storage.backend=aspen`) in `StandardStoreManager`, as BerkeleyJE is.

## Testing

Mirror `janusgraph-berkeleyje/src/test`, with an `AspenStorageSetup` that gives each test a fresh graph (fresh tree
name or cleared storage) on the shared in-process network.

**Required to pass** (the store-level and core graph suites):
`KeyValueStoreTest`, `KeyColumnValueStoreTest` (fixed- and variable-length key variants),
`LockKeyColumnValueStoreTest`, `KCVSLogTest`, ID block claims (`IDAuthorityTest`-based), `JanusGraphTest`,
`JanusGraphOperationCountingTest`, `JanusGraphConcurrentTest`, `JanusGraphPartitionGraphTest`, `ManagementTest`,
transaction tests.

**Stretch** *(my call)*: the TinkerPop `ProcessStandardSuite`/`ProcessComputerSuite`, structure suite, OLAP and
performance-memory tests. They are slow and test JanusGraph more than the backend.

Tests that depend on BerkeleyJE-specific behaviour (TTL, BerkeleyJE config keys) are not ported.

## Aspen changes, gaps and findings

- Aspen changes are in scope. They are made on Aspen's **`janusgraph` branch** (in `../aspen`) and must fit cleanly
  into Aspen's design: follow its root and module `CLAUDE.md` guides and its invariants (pin rule, sealed requirement
  hierarchy, threading rules), add tests there, update the relevant module `CLAUDE.md`, and keep AmoebaFS and
  amoeba-disk building as its development rules require. They are not workarounds shaped around this backend.
- Known change: requirement-only key checks inside a KV TKVL batch: `prepareUpdates` gains "require key at
  revision" and "require key absent" ops that add a `KeyRevision` / `DoesNotExist` requirement to the update of the
  node holding the key, alongside that node's writes, and stage a requirement-only update for a node with no writes.
- `FINDINGS.md` in the module records what proving out Aspen taught: each Aspen change and why, any limit hit
  (including oversized commits), tests that need behaviour Aspen does not give, and what the commit-size measurements
  show about large commits.

## Left to the builder

- Exact class and package names; config option names under `storage.aspen`.
- How the tree root is registered and found.
- Scan page size.
- Executor and await mechanics in the facade.
- Which BerkeleyJE test variants have meaningful Aspen counterparts.
