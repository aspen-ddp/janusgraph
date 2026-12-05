# Findings: JanusGraph on Aspen

What building this backend taught about Aspen: changes made to it, limits hit, behaviour JanusGraph needs that Aspen
does not give, and what commit sizes cost.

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
- Aspen `janusgraph` 285d6e6a: `SplitPlan.runs` (the plan of a node split into many, `planMultiSplit`) kept, for every
  entry, every end its run could have: entries times entries-per-node list cells. A batch of 25,000 small entries
  into one 64 KiB node (`KeyColumnValueStoreTest`'s loads; ~2,700 entries a node) took ~70 million cells and ran the
  768 MiB test JVM out of heap. It now keeps one node count per entry; the plan is unchanged
  (`GraphTreeCommitTest.commitOfManySmallEntriesSplitsWithinTheHeap`, Aspen `SplitPlanSuite`).
- The threaded `TestNetwork` (`StoreThreadPool` host, `clientStatusCache = true`) needed no change: blocking callers
  make progress without driving it. Its heartbeat must be driven, though: nothing in a `TestNetwork` calls it, and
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
  25,000 columns one slice each, several times a test: a suite class takes ~22 minutes (`deleteColumnsTest1` 229 s,
  `storeAndRetrieveWithClosing` 190 s, `testConcurrentGetSlice`'s 640,000 slices 483 s), where BerkeleyJE's takes
  about a minute.
- Hot keys: 8 threads committing 20 times each through one `GraphTree`, every commit also putting one key all threads
  share (`GraphTreeTest.concurrentCommitsThroughOneInstance`), commit ~3-5 ms each, but colliding commits retry. Retried
  at once, some commits used up 10 attempts (a collision can abort every transaction involved, and the winners go
  straight on to their next commit). With a random back-off of up to 4 * 2^n ms (capped at 1 s) before attempt n + 1,
  over 5 runs (800 commits): 647 took 1 attempt, 45 took 2, 35 took 3, 25 took 4, 15 took 5, 11 took 6, 7 took 7, 9 took
  8, 5 took 9, 1 took 10. There is no fairness: a commit can keep losing to writers that have not waited.
- Hot keys, one key only: 8 threads each committing a put of one shared key 20 times through one `GraphTree`
  (`GraphTreeCommitTest.unlockedCollisionRetries`, `maxAttempts` 100), over 5 runs (800 commits): 662 took 1 attempt,
  45 took 2, 29 took 3, 21 took 4, 11 took 5, 10 took 6, 12 took 7, 8 took 8, 2 took 9. With the production default of
  10 attempts none would have failed in these runs, but the margin is small; a commit that runs out fails with
  `TemporaryBackendException`, which JanusGraph retries as a whole.
- Concurrent opens of one new graph: four racing host registrations can all abort, leaving nothing registered (seen
  once in about ten runs of `concurrentOpensOfNewGraphAgree`). Each open step now retries an abort, with the same
  back-off, while nothing has been made.

## Behaviour gaps

- Splits and joins give the keys they move new revisions (Aspen `tkvl/CLAUDE.md`): a split allocates the new node
  with `Insert`s of the moved entries (`KeyValueListNode.split`, `ObjectAllocator.stageKeyValueObjectAllocation`) and a
  join `Insert`s the absorbed entries into the survivor (`KeyValueListNode.planBatchJoin`), and stores give every
  applied `Insert` the writing transaction's revision (`RequirementsApplyer`, `KVObjectState`). So a lock on a key
  that a concurrent split or join moved fails although the key's value never changed: a false lock conflict
  (`PermanentLockingException` from `GraphTree.commit`, which JanusGraph reports as a lock failure). Not fixed: it
  would need moves that keep each key's revision, a store-level change.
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
  revision, `RequirementsApplyer`); after a failure it is read again.
- The backend reports `distributed(false)`: running one graph from several JanusGraph processes is a non-goal of this
  proof. JanusGraph therefore treats the store as local in its ID block claims (`ConsistentKeyIDAuthority`): it skips
  the `ids.authority.wait-time` sleep after writing a claim and the "claim written too slowly" check, which are what
  keep two instances from both taking a block (one stamps its claim earlier, but the other writes and reads its own
  before that claim lands, and both find themselves first), and an instance claims one block at a time.
  `IDAuthorityTest.testMultiIDAcquisition` returns without claiming on such a store (`AspenIDAuthorityTest`). A
  multi-process deployment must report `distributed(true)`, which also turns on property prefetching and changes
  some `JanusGraphTest` paths; that path is untested.
- Cell TTL is not supported (`cellTTL` false): `insert` ignores `ttl`. Aspen has no expiry of its own.

## Design adjustments

- Reads overlay the transaction's own writes. The design had reads see committed data only, with an overlay as the
  fallback "if a suite proves this wrong"; `KeyValueStoreTest` (`storeAndRetrieve`, `deletionTest1`, `scanTest`)
  reads back writes within one transaction, so `get`/`containsKey` return the transaction's buffered put (or absent
  for a buffered delete) before reading the tree, and `getSlice` merges the buffered writes of its range into the
  tree scan in key order, applying the key filter and limit after the merge. Other transactions still see committed
  data only. Not an Aspen matter: writes still reach Aspen only at commit.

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
