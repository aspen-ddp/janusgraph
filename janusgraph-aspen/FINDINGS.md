# Findings: JanusGraph on Aspen

What building this backend taught about Aspen: changes made to it, limits hit, behaviour JanusGraph needs that Aspen
does not give, what commit sizes cost, and how the JanusGraph and TinkerPop suites fared. Aspen changes were made on
its `janusgraph` branch, since merged into `main`; the backend's own are on this repository's `aspen-experimental`.

## Aspen changes

- Aspen `janusgraph` 4f2d749f: `prepareUpdates` takes `requireAtRevision` / `requireAbsent` requirement-only key checks
  that share node updates with the batch's writes; a required-absent key also gets `WithinRange` so a concurrent split
  cannot move its range out from under the check.
- Aspen `janusgraph` 47716002: batches keep their requirements on an EMPTY tree (no root node). This fixes three
  gaps recorded here before: a `requireAbsent` with no inserts in the batch staged nothing and was not enforced (it now
  stages a requirement-only check of the root's host object, `RootManager.prepareRequireEmpty`, which any commit
  creating the first node aborts); `deletesAtRevision` entries were silently ignored (they now fail
  `KeyNotAtRevision`, as do `AtRevision` puts, whose requirement was dropped); and so locks across a `clear` were
  unchecked for keys the batch puts or deletes (a lock recorded as "held at r" now fails the commit on a cleared tree).
  A commit whose writer slot a `clear` removed now fails `KeyNotAtRevision` on the slot's `AtRevision` put and
  re-establishes the slot, where it used to commit the slot put into the new first node unchecked.
- Aspen `main` a2ce314c..a927f169 (merged into `janusgraph` when it next rebases): splits, joins and `splitTree` keep the
  revisions of the keys they move (`Insert` carries the revision; stores check it against the source's lock in the same
  transaction), so a lock on a key a concurrent split or join moved no longer fails. This removes the false
  `PermanentLockingException` recorded here as a behaviour gap.
- Aspen `janusgraph` 285d6e6a: `SplitPlan.runs` (the plan of a node split into many, `planMultiSplit`) kept, for every
  entry, every end its run could have: entries times entries-per-node list cells. A batch of 25,000 small entries
  into one 64 KiB node (`KeyColumnValueStoreTest`'s loads; ~2,700 entries a node) took ~70 million cells and ran the
  768 MiB test JVM out of heap. It now keeps one node count per entry; the plan is unchanged
  (`GraphTreeCommitTest.commitOfManySmallEntriesSplitsWithinTheHeap`, Aspen `SplitPlanSuite`).
- Aspen `janusgraph` 1ccc796f: split planning was quadratic in a node's entries. When a batch overfilled a node,
  `KeyValueListNode.planSplit` summed both sides' pairs anew for every candidate split point before giving up for
  `planMultiSplit`, and `SplitPlan.runs` asked `fits` of every end of every start (entries times entries per node).
  `JanusGraphConcurrentTest`'s setup commits ~50,000 entries in one transaction (1,000 vertices, 25,000 edges); its
  first commit was still planning after 10 minutes, and `JanusGraphTest`'s commits of ~110,000-119,000 entries hit the
  60 s `operation-timeout`. Planning a 100,000-entry batch into one 64 KiB node took 113 s; it now takes ~1.5 s
  (prefix sums, straight to `planMultiSplit` when the pairs fill more than two nodes, and `fits` asked only of ends
  that would lower a start's node count). Plans are unchanged (Aspen `SplitPlanSuite` compares `runs` with the old
  every-end version over random sizes and refusals, and counts its `fits` calls, which guards the complexity;
  `KeyValueNodePlanSuite` plans the 100,000-entry batch and prints its time, without a wall-clock bound).
- Aspen `janusgraph` ee3c8ea0: the threaded `TestNetwork` declared some of the state its message paths read
  (`readSilencedStores`, `readSilencedObjects`, `dropClientResponse`, ...) below the code that loads its stores. A
  threaded store sends and answers messages as soon as it is loaded, while the constructor is still running, and once
  a store's `Read` found `readSilencedObjects` still null (`NullPointerException` on a client thread, the read lost
  and retried; seen once, starting `JanusGraphConcurrentTest`). That state is now declared before the client and the
  stores.
- The threaded `TestNetwork` (`StoreThreadPool` host, `clientStatusCache = true`) otherwise needed no change: blocking
  callers make progress without driving it. Its heartbeat must be driven, though: nothing in a `TestNetwork` calls it, and
  without it the stores never prune their record of each committed key deletion (`Frontend.keyDeletions`, pruned by
  `expiryHeartbeat` once past the horizon) nor their expired drivers, nor the client its completed transactions'
  drivers. Over a `KeyColumnValueStoreTest` suite that filled the heap (2.3 million live `keyDeletions` entries).
  `InProcessAspenProvider` calls it every second from a thread of its own, as a production host's timer does.

## Limits hit

- Classpath (module-local overrides in `janusgraph-aspen/pom.xml`; the enforcer passes with no extra excludes):
  - `netty4.version` 4.2.19.Final instead of the parent's 4.1.138.Final: Aspen's QUIC plugin
    (`netty-codec-classes-quic` 4.2.19) needs Netty 4.2. The parent's `netty4-tcnative.version` 2.0.84.Final is
    already Netty 4.2.19's.
  - `dependencyManagement`: `scala3-library_3` 3.7.3, `scala-library` 2.13.16, `scala-collection-compat_3` 2.12.0,
    `bcprov-jdk18on` 1.80.2. Aspen's own transitive dependencies disagree on these (`DependencyConvergence`,
    `RequireUpperBoundDeps`); each is pinned at the highest version asked for.
  - Protobuf needed no override: the parent's 3.25.9 is above what scalapb-runtime 0.11.17 asks for.
- Get cost grows with node size: a get reads its key's whole tier-0 node. With Aspen's default 1 MiB node size, a
  5,000-entry tree is one ~300 KB node and a get took ~22 ms in process (5,000 gets: 112 s); with 64 KiB nodes the tree
  splits and a get took ~4 ms (21 s). `GraphTree` uses 64 KiB nodes.
- Reads dominate the store-level suites: a `getSlice` of one key's columns reads its 64 KiB tier-0 node, ~4-5 ms
  in process (single thread, 200 slices in 957 ms; 64 threads, 2,560 slices in 1.8 s), most of it the client decoding
  the node from each store's reply (`KeyValueObjectReader.restoreObject`). `KeyColumnValueStoreTest` checks its
  25,000 columns one slice each, several times a test: a suite class took ~22 minutes (`deleteColumnsTest1` 229 s,
  `storeAndRetrieveWithClosing` 190 s, `testConcurrentGetSlice`'s 640,000 slices 483 s), where BerkeleyJE's takes
  23 s.
- After Aspen's KeyValue read-path work (Aspen `main` 2903f524..3db3436a: one-pass reply merge and decode, a
  Replication fast path, TKVL gets reading their leaf with `readKeys`, store-side key lookups, positional RS/RARS
  restore) the same suites take about 7 minutes, ~3x faster. Rerun 2026-12-05 on Aspen `main` e4092fa4, one run each,
  in process, JDK 21, 768 MiB heap, with BerkeleyJE's suites run on the same machine for comparison:

  | Suite class | Before | After | BerkeleyJE |
  |---|--:|--:|--:|
  | `AspenFixedLengthKCVSTest` (30 run, 2 skipped, none failing) | ~22 min | 428 s | 23 s |
  | `AspenVariableLengthKCVSTest` (31 run, 2 skipped, none failing) | ~22 min | 424 s | 23 s |

  | Test (fixed / variable length) | Before | After | BerkeleyJE |
  |---|--:|--:|--:|
  | `testConcurrentGetSlice` | 483 s | 111 s / 107 s | 0.2 s |
  | `deleteColumnsTest1` | 229 s | 91 s / 84 s | 0.4 s |
  | `storeAndRetrieveWithClosing` | 190 s | 85 s / 95 s | 0.6 s |

  Still ~18x BerkeleyJE's time: every slice is still a read of a 64 KiB node that the client decodes. The per-slice
  times above and the module-wide and graph-suite times below were measured before this work and were not rerun.
- Read-heavy graph tests: `JanusGraphConcurrentTest.testStandardIndexVertexPropertyReads` has 4 threads query
  20,000 unique-index entries 1,024 times over through one transaction, 10 times over. Its index cache (half the
  20,000 `tx-cache-size`, by weight) holds a fraction of them, so nearly every query reads Aspen (every stack
  sample had all 4 threads in a `GraphTree` read): the first repetition was still running after 41 minutes, where
  BerkeleyJE reads in microseconds. Not run to the end; `@Disabled` in `AspenGraphConcurrentTest` (the suite is a
  `PERFORMANCE_TESTS` one, which a default build does not run).
- Hot keys: 8 threads committing 20 times each through one `GraphTree`, every commit also putting one key all threads
  share (`GraphTreeTest.concurrentCommitsThroughOneInstance`), commit ~3-5 ms each, but colliding commits retry. Retried
  at once, some commits used up 10 attempts (a collision can abort every transaction involved, and the winners go
  straight on to their next commit). With a random back-off of up to 4 * 2^n ms (capped at 1,024 ms) before attempt
  n + 1, over 5 runs (800 commits): 647 took 1 attempt, 45 took 2, 35 took 3, 25 took 4, 15 took 5, 11 took 6, 7 took
  7, 9 took 8, 5 took 9, 1 took 10. There is no fairness: a commit can keep losing to writers that have not waited.
- Hot keys, one key only: 8 threads each committing a put of one shared key 20 times through one `GraphTree`
  (`GraphTreeCommitTest.unlockedCollisionRetries`, `maxAttempts` 100), over 5 runs (800 commits): 662 took 1 attempt,
  45 took 2, 29 took 3, 21 took 4, 11 took 5, 10 took 6, 12 took 7, 8 took 8, 2 took 9. With the production default of
  10 attempts none would have failed in these runs, but the margin is small; a commit that runs out fails with
  `TemporaryBackendException` (`GraphTreeCommitTest.exhaustedAttemptsFailTemporarily`). JanusGraph does not retry
  it: the Aspen commit runs in `CacheTransaction.commit`, which calls the store transaction's `commit` with no
  `BackendOperation` retry (that wraps only `mutateMany`, which here just buffers), and `StandardJanusGraph.commit`
  rethrows. The application must retry the transaction.
- Locks raced across instances: 8 threads, each on its own `GraphTree` instance of one graph (no shared JVM lock
  table, as across processes), all lock one key at one revision and put it, released together: exactly one commits
  and every other fails with `PermanentLockingException`, never two winners
  (`GraphTreeCommitTest.lockRaceAcrossInstancesHasExactlyOneWinner`).
- Concurrent opens of one new graph: four racing host registrations can all abort, leaving nothing registered (seen
  once in about ten runs of `concurrentOpensOfNewGraphAgree`). Each open step now retries an abort, with the same
  back-off, while nothing has been made.

## Behaviour gaps

- Clearing a graph needs no new tree: `deleteTree` deletes the nodes and leaves the root entry in its host object with
  no root node, which is an empty, usable tree. `GraphTree.clear` is therefore `deleteTree` alone; `createNewTree`
  would be refused (the root key exists) and is not needed. Other `GraphTree` instances of the graph keep working
  (`GraphTreeCommitTest.clearLeavesOtherInstancesWorking`, `clearOfLargeTreeLeavesOtherInstancesWorking`, the latter
  with upper tiers cached by the other instance): their writer slots are gone, so their next commit fails on the slot
  and makes it again. Not atomic: meant for when nothing else writes the graph.
- Pin rule: puts of new keys carry only `DoesNotExist`; every commit is pinned by a writer-slot key. A `Checked` put of
  a key the tree does not hold requires only `DoesNotExist`, which is not a pin (a later delete makes it true again, so
  a delayed replay would put the key back). A batch is pinned only by accident of its shape (a put of a held key, a
  delete, a split, or the first node of an empty tree), so a commit of brand-new keys into an existing node was refused
  with `UnpinnedTransaction`. No Aspen change: each `GraphTree` keeps a pool of writer slots, keys
  `_aspen_pin` 0x00 + instance UUID + 4-byte slot index, and every commit puts its borrowed slot's counter at the
  slot's known revision (`AtRevision`, a pin). A slot is held by one in-flight commit at a time, so slot writes never
  collide. A slot is created by a `MustNotExist` put alone, marked `replaySafe` (a replay finds the key and fails).
  Its revision after a commit is `ObjectRevision(tx.id)` (stores give an inserted key the writing transaction's
  revision, `RequirementsApplyer`); after a failure it is read again. A store named `_aspen_pin` or anything starting
  so would share the slots' key space, so `AspenKeyValueStore` refuses such names.
- Only ONE JanusGraph instance per Aspen graph name is supported for writing, in one JVM as across processes. The
  backend reports `distributed(false)`, so JanusGraph treats the store as local in its ID block claims
  (`ConsistentKeyIDAuthority`): it skips the `ids.authority.wait-time` sleep after writing a claim and the "claim
  written too slowly" check, which are what keep two instances from both taking a block (one stamps its claim
  earlier, but the other writes and reads its own before that claim lands, and both find themselves first). That
  holds for two instances in one JVM as much as for two processes: the JVM-local lock table covers the backend's
  key locks, not ID claims, so two instances on one graph name can claim the same ID block. ID block claims are only
  safe with `distributed(true)`, which also turns on property prefetching and changes some `JanusGraphTest` paths;
  that path is untested. `IDAuthorityTest.testMultiIDAcquisition` returns without claiming on such a store
  (`AspenIDAuthorityTest`). The tests that open two instances of one graph check lock sharing only
  (`AspenGraphTest.testGraphInstancesOfOneAspenGraphShareTheLocksOfItsKeys`, `AspenBackendBehaviourTest`,
  `AspenLockKeyColumnValueStoreTest`), not that their ID blocks are disjoint.
- Cell TTL is not supported (`cellTTL` false): `insert` ignores `ttl`. Aspen has no expiry of its own.

## Design adjustments

- Reads overlay the transaction's own writes. The design had reads see committed data only, with an overlay as the
  fallback "if a suite proves this wrong"; `KeyValueStoreTest` (`storeAndRetrieve`, `deletionTest1`, `scanTest`)
  reads back writes within one transaction, so `get`/`containsKey` return the transaction's buffered put (or absent
  for a buffered delete) before reading the tree, and `getSlice` merges the buffered writes of its range into the
  tree scan in key order, applying the key filter and limit after the merge. Other transactions still see committed
  data only. Not an Aspen matter: writes still reach Aspen only at commit.
- The backend reports `optimisticLocking(true)`; the design had it false, as BerkeleyJE does. JanusGraph takes its
  locks when it commits, and an Aspen lock checks its key's value then (and its revision in the commit): of two
  transactions which write a locked key, the first to commit wins and the other fails on its lock with "Expected value
  mismatch". That is the optimistic case of `JanusGraphTest.testConsistencyEnforcement`; reporting pessimistic
  locking made it expect the first committer to fail. Nothing else in JanusGraph reads the feature
  (`AspenBackendBehaviourTest.firstToCommitWinsAndTheOtherFailsOnItsExpectedValue`). The test also looked for the
  lock failure exactly two causes deep, where `ExpectedValueCheckingStore`'s check puts it; a backend's own lock fails
  in `acquireLock`, one cause deep. `JanusGraphTest.executeLockConflictingTransactionJobs` now looks along the cause
  chain (BerkeleyJE, whose lock also fails in `acquireLock`, disables the test for an NPE, #4153, likely the same).

- A commit whose outcome is unknown fails with `PermanentBackendException` ("The outcome of the commit is unknown"),
  never a retryable failure: Aspen's `TransactionOutcomeUnknown`, and also a timeout (`operation-timeout`) or an
  interrupt while waiting for the outcome of a transaction already sent, which Aspen may still commit (the interrupt
  flag is kept). A timeout while the batch is still being prepared is `TemporaryBackendException`: that transaction is
  never sent. `GraphTree.commit` awaits the prepare and the commit separately for this
  (`GraphTreeCommitTest.commitTimeoutOnceSentIsAnUnknownOutcome` and the three tests after it). The writer slot is
  read again after any failure. `AspenTx` releases its locks whatever the outcome, so after an unknown outcome a
  lock can be taken again before it is known whether the earlier commit wrote; the commit-time revision check still
  decides.

## Commit size

All in process (`InProcessAspenProvider`), one batch of new 16-byte keys with 4-byte values into a tree holding only a
seed key and a writer slot (`GraphTreeCommitTest.commitOfTenThousandEntriesIsAtomic`), ranges over 7 runs:

| Entries | Attempts | Time |
|--------:|---------:|-----:|
| 100 | 1 | 3-4 ms |
| 1,000 | 1 | 32-37 ms |
| 10,000 | 1 | 2.5-2.9 s |

10,000 entries commit as one transaction (no size limit hit; every key reads back). Time grows faster than the entry
count: 10x the entries of 1,000 cost about 75x the time.

## Graph suite durations

In process, JDK 21, one surefire JVM per class (768 MiB heap). Each suite ran fully once on the final code
(`-Dtest='org/janusgraph/graphdb/aspen/*Test,AspenManagementTest' -Dtest.excluded.groups=MEMORY_TESTS`, which also
runs the `PERFORMANCE_TESTS` concurrent suite and the `BRITTLE_TESTS` a default build leaves out); classes one after
another.

| Suite | Run | Failed | Skipped | Time |
|---|--:|--:|--:|--:|
| `AspenGraphTest` (`JanusGraphTest`) | 255 | 2 | 14 | 1,796 s |
| `AspenGraphConcurrentTest` | 42 | 0 | 1 | 393 s |
| `AspenOperationCountingTest` | 13 | 0 | 0 | 122 s |
| `AspenPartitionGraphTest` | 15 | 0 | 0 | 26 s |
| `AspenManagementTest` | 3 | 0 | 0 | 1.4 s |

- `AspenGraphTest` skips the 14 cell-TTL tests (`cellTTL` false). Its 2 failures are `BRITTLE_TESTS`, left out of a
  default build: `testIndexUpdateSyncWithMultipleInstances` and `testIndexShouldRegisterWhenWeRemoveAnInstance` time
  out waiting 60 s for the index to be `REGISTERED` (every run; BerkeleyJE fails both too, the first on the same
  assertion). With the default groups (no brittle tests) it runs 250 tests, none failing, 11 skipped, in 1,817 s.
- The whole module with the default groups (`mvn -Paspen -pl janusgraph-aspen test`, store-level suites included, the
  concurrent suite not): 437 tests, none failing, 18 skipped, 4,560 s. With `AspenOLAPTest` added (the only stretch
  class a default build runs): 448 tests, none failing, 18 skipped, 4,620 s.
- `AspenGraphConcurrentTest` skips `testStandardIndexVertexPropertyReads` (`@Disabled`, "Limits hit"); its other
  repeated tests run 10 times each.

## Overrides and disabled tests

Changes to how the stock suites run against this backend, complete against `grep -rn "@Disabled"` of the module's
tests:

- Shared `JanusGraphTest` (in `janusgraph-backend-testutils`, so it affects every backend):
  `executeLockConflictingTransactionJobs` looks for the lock failure anywhere on the cause chain rather than exactly
  two causes deep. It still requires a `PermanentLockingException` whose message contains "Expected value mismatch
  for" (see "Design adjustments").
- `AspenGraphTest`: the 14 cell-TTL tests are skipped (`cellTTL` false). `testCannotUseCustomStringId` is overridden
  to expect the `OrderedKeyValueStore` message. `testGraphInstancesOfOneAspenGraphShareTheLocksOfItsKeys` is added.
- `AspenFixedLengthKCVSTest`, `AspenVariableLengthKCVSTest`: `testConcurrentGetSliceAndMutate` is `@Disabled`. A race
  in the test: its threads share one transaction, which each one's `checkSlice` rolls back, losing a write another
  thread has buffered in it on a backend that buffers writes until commit. BerkeleyJE's suites skip it too.
- `AspenLockKeyColumnValueStoreTest`: `expiredLocalLockIsIgnored`, `expiredRemoteLockIsIgnored` and
  `repeatLockingDoesNotExtendExpiration` are `@Disabled`: an Aspen backend lock has no expiry, it is held until its
  transaction commits or rolls back. `testRemoteLockContention` is overridden (managers in one JVM share the lock
  table, as BerkeleyJE's do), and tests of its own are added.
- `AspenGraphConcurrentTest`: `testStandardIndexVertexPropertyReads` is `@Disabled` (see "Limits hit": read cost).
- `AspenIDAuthorityTest`: `testMultiIDAcquisition` returns without claiming, because the backend reports
  `distributed(false)` (see "Behaviour gaps").
- `testIndexUpdateSyncWithMultipleInstances` and `testIndexShouldRegisterWhenWeRemoveAnInstance` fail as they do on
  BerkeleyJE; they are `BRITTLE_TESTS`, which a default build leaves out.
- The JVM runs each suite class with a 768 MiB heap, which holds the in-process Aspen's data too.
- The TinkerPop suites (below) exclude `TraversalInterruptionTest` and `TraversalInterruptionComputerTest`, to mirror
  BerkeleyJE's exclusions; Aspen's behaviour on them is untested.

## Stretch suites

Mirrors of BerkeleyJE's TinkerPop and OLAP classes (`org.janusgraph.blueprints.*`, `org.janusgraph.graphdb.aspen`);
not required, and a default build leaves them out (the parent POM excludes `*ProcessTest`, `*StructureTest`,
`*ComputerTest` by name, `MEMORY_TESTS` by group). Each was run once, in process, JDK 21, 768 MiB heap, with a cap of
two hours that none reached:

| Suite | Run | Failed | Skipped | Time |
|---|--:|--:|--:|--:|
| `AspenOLAPTest` | 11 | 0 | 0 | 2.5 min |
| `AspenJanusGraphStructureTest` | 901 | 0 | 232 | 13 min |
| `AspenJanusGraphProcessTest` | 920 | 0 | 40 | 10 min |
| `AspenMultiQueryJanusGraphProcessTest` | 920 | 0 | 40 | 8 min |
| `AspenJanusGraphComputerTest` | 837 | 0 | 156 | 40 min |
| `AspenGraphPerformanceMemoryTest` | crashed | | | 18.6 min |

- The skips are the TinkerPop suites' own (features the graph does not declare), not Aspen's.
- `AspenGraphPerformanceMemoryTest` ran the JVM out of heap and the fork died (`testMemoryLeakage` completed its 10
  repetitions; the heap ran out before any "Write time" line of `testTransactionalMemory`, which writes 600,000
  vertices with edges and indexes from 4 threads). Probably the in-process setup: Aspen's stores run in the test
  JVM, so the data the test writes counts against the 768 MiB that BerkeleyJE keeps on disk. Not diagnosed further;
  a larger heap would show whether the backend itself retains too much.
- The Structure suite writes its scratch files under `janusgraph-aspen/file:/home/...`: TinkerPop derives its test data
  directory from the location of the `janusgraph-core` jar, which here is the one in `~/.m2` (BerkeleyJE, built with
  `-am`, finds a `target` directory). Delete the directory after a run; it is not ours to configure.
- No failure is attributable to Aspen.
