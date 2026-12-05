// Copyright 2026 JanusGraph Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.janusgraph.diskstorage.aspen.bridge;

import org.janusgraph.diskstorage.BackendException;
import org.janusgraph.diskstorage.PermanentBackendException;
import org.janusgraph.diskstorage.TemporaryBackendException;
import org.janusgraph.diskstorage.aspen.InProcessAspenProvider;
import org.janusgraph.diskstorage.locking.PermanentLockingException;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiFunction;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class GraphTreeCommitTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(60);
    private static final int MAX_ATTEMPTS = 10;

    private final InProcessAspenProvider provider = new InProcessAspenProvider();

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static Entry entry(String key, String value) {
        return new Entry(bytes(key), bytes(value));
    }

    private static CommitBatch batch(List<Entry> puts, List<byte[]> deletes, List<LockCheck> locks) {
        return new CommitBatch(puts, deletes, locks);
    }

    private static CommitBatch puts(Entry... entries) {
        return batch(List.of(entries), Collections.emptyList(), Collections.emptyList());
    }

    private static CommitBatch deletes(String... keys) {
        List<byte[]> deletes = new ArrayList<>();
        for (String k : keys) {
            deletes.add(bytes(k));
        }
        return batch(Collections.emptyList(), deletes, Collections.emptyList());
    }

    private static LockCheck lock(String key, UUID revision) {
        return new LockCheck(bytes(key), Optional.ofNullable(revision));
    }

    private GraphTree open(String graphName) throws BackendException {
        return GraphTree.open(provider, graphName, TIMEOUT);
    }

    private GraphTree freshTree() throws BackendException {
        return open("t-" + UUID.randomUUID());
    }

    private static UUID revisionOf(GraphTree tree, String key) throws BackendException {
        return tree.get(bytes(key)).get().revision();
    }

    @Test
    public void deleteRemoves() throws BackendException {
        GraphTree tree = freshTree();
        tree.commit(puts(entry("a", "1")), MAX_ATTEMPTS);
        CommitStats stats = tree.commit(deletes("a"), MAX_ATTEMPTS);
        assertEquals(1, stats.entries());
        assertFalse(tree.get(bytes("a")).isPresent());
    }

    @Test
    public void deleteOfAbsentKeyIsNoop() throws BackendException {
        GraphTree tree = freshTree();
        CommitStats stats = tree.commit(deletes("zz"), MAX_ATTEMPTS);
        assertEquals(1, stats.attempts());
        assertFalse(tree.get(bytes("zz")).isPresent());
    }

    @Test
    public void lockUnchangedCommits() throws BackendException {
        GraphTree tree = freshTree();
        tree.commit(puts(entry("k", "v")), MAX_ATTEMPTS);
        UUID r = revisionOf(tree, "k");

        CommitStats stats = tree.commit(batch(List.of(entry("x", "1")), List.of(), List.of(lock("k", r))),
            MAX_ATTEMPTS);
        assertEquals(1, stats.locks());
        assertArrayEquals(bytes("1"), tree.get(bytes("x")).get().value());
        assertEquals(r, revisionOf(tree, "k"), "a lock writes nothing to its key");
    }

    @Test
    public void lockChangedFails() throws BackendException {
        GraphTree tree = freshTree();
        tree.commit(puts(entry("k", "v")), MAX_ATTEMPTS);
        UUID r = revisionOf(tree, "k");
        tree.commit(puts(entry("k", "w")), MAX_ATTEMPTS);

        CommitBatch locked = batch(List.of(entry("x", "1")), List.of(), List.of(lock("k", r)));
        assertThrows(PermanentLockingException.class, () -> tree.commit(locked, MAX_ATTEMPTS));
        assertFalse(tree.get(bytes("x")).isPresent());
    }

    @Test
    public void lockAbsentFailsWhenKeyAppears() throws BackendException {
        GraphTree tree = freshTree();
        tree.commit(puts(entry("other", "o")), MAX_ATTEMPTS);
        assertFalse(tree.get(bytes("k")).isPresent());
        tree.commit(puts(entry("k", "v")), MAX_ATTEMPTS);

        CommitBatch locked = batch(List.of(entry("x", "1")), List.of(), List.of(lock("k", null)));
        assertThrows(PermanentLockingException.class, () -> tree.commit(locked, MAX_ATTEMPTS));
        assertFalse(tree.get(bytes("x")).isPresent());
    }

    @Test
    public void lockAbsentCommitsWhileKeyStaysAbsent() throws BackendException {
        GraphTree tree = freshTree();
        tree.commit(puts(entry("other", "o")), MAX_ATTEMPTS);

        tree.commit(batch(List.of(entry("x", "1")), List.of(), List.of(lock("k", null))), MAX_ATTEMPTS);
        assertArrayEquals(bytes("1"), tree.get(bytes("x")).get().value());
        assertFalse(tree.get(bytes("k")).isPresent());
    }

    @Test
    public void lockOnWrittenKeyUsesRevision() throws BackendException {
        GraphTree tree = freshTree();
        tree.commit(puts(entry("k", "v")), MAX_ATTEMPTS);
        UUID r = revisionOf(tree, "k");
        tree.commit(puts(entry("k", "competing")), MAX_ATTEMPTS);

        CommitBatch stale = batch(List.of(entry("k", "mine")), List.of(), List.of(lock("k", r)));
        assertThrows(PermanentLockingException.class, () -> tree.commit(stale, MAX_ATTEMPTS));
        assertArrayEquals(bytes("competing"), tree.get(bytes("k")).get().value());

        UUID current = revisionOf(tree, "k");
        tree.commit(batch(List.of(entry("k", "mine")), List.of(), List.of(lock("k", current))), MAX_ATTEMPTS);
        assertArrayEquals(bytes("mine"), tree.get(bytes("k")).get().value());
    }

    @Test
    public void lockOnPutOfAbsentKeyRequiresItStillAbsent() throws BackendException {
        GraphTree tree = freshTree();
        tree.commit(puts(entry("other", "o")), MAX_ATTEMPTS);
        tree.commit(puts(entry("k", "competing")), MAX_ATTEMPTS);

        CommitBatch stale = batch(List.of(entry("k", "mine")), List.of(), List.of(lock("k", null)));
        assertThrows(PermanentLockingException.class, () -> tree.commit(stale, MAX_ATTEMPTS));
        assertArrayEquals(bytes("competing"), tree.get(bytes("k")).get().value());

        tree.commit(batch(List.of(entry("n", "mine")), List.of(), List.of(lock("n", null))), MAX_ATTEMPTS);
        assertArrayEquals(bytes("mine"), tree.get(bytes("n")).get().value());
    }

    @Test
    public void lockOnDeletedKeyUsesRevision() throws BackendException {
        GraphTree tree = freshTree();
        tree.commit(puts(entry("d", "v"), entry("e", "v")), MAX_ATTEMPTS);
        UUID r = revisionOf(tree, "d");
        tree.commit(puts(entry("d", "competing")), MAX_ATTEMPTS);

        CommitBatch stale = batch(List.of(), List.of(bytes("d")), List.of(lock("d", r)));
        assertThrows(PermanentLockingException.class, () -> tree.commit(stale, MAX_ATTEMPTS));
        assertArrayEquals(bytes("competing"), tree.get(bytes("d")).get().value());

        UUID e = revisionOf(tree, "e");
        tree.commit(batch(List.of(), List.of(bytes("e")), List.of(lock("e", e))), MAX_ATTEMPTS);
        assertFalse(tree.get(bytes("e")).isPresent());
    }

    @Test
    public void lockOnDeleteOfAbsentKeyRequiresItStillAbsent() throws BackendException {
        GraphTree tree = freshTree();
        tree.commit(puts(entry("other", "o")), MAX_ATTEMPTS);

        // Absent and locked as absent: the delete is dropped, the absence required
        tree.commit(batch(List.of(entry("x", "1")), List.of(bytes("q")), List.of(lock("q", null))), MAX_ATTEMPTS);
        assertArrayEquals(bytes("1"), tree.get(bytes("x")).get().value());

        tree.commit(puts(entry("q", "competing")), MAX_ATTEMPTS);
        CommitBatch stale = batch(List.of(entry("y", "1")), List.of(bytes("q")), List.of(lock("q", null)));
        assertThrows(PermanentLockingException.class, () -> tree.commit(stale, MAX_ATTEMPTS));
        assertArrayEquals(bytes("competing"), tree.get(bytes("q")).get().value());
        assertFalse(tree.get(bytes("y")).isPresent());
    }

    @Test
    public void commitOfAbsentDeletesAndLockOnly() throws BackendException {
        GraphTree tree = freshTree();
        tree.commit(puts(entry("k", "v")), MAX_ATTEMPTS);
        UUID r = revisionOf(tree, "k");

        CommitStats stats = tree.commit(batch(List.of(), List.of(bytes("q")), List.of(lock("k", r))), MAX_ATTEMPTS);
        assertEquals(1, stats.attempts());
        assertEquals(1, stats.locks());
        assertFalse(tree.get(bytes("q")).isPresent());
    }

    /**
     * Eight writers on one hot key collide and retry. The attempts limit is sized for that contention, not the
     * production default (10): with the random back-off, runs of `GraphTreeTest.concurrentCommitsThroughOneInstance`
     * took up to 10 attempts, and a commit has no fairness, so it can keep losing to writers that have not waited.
     * The attempt distribution is printed and recorded in FINDINGS.md.
     */
    @Test
    public void unlockedCollisionRetries() throws Exception {
        GraphTree tree = freshTree();
        int hotKeyMaxAttempts = 100;
        int threads = 8;
        int commits = 20;
        ConcurrentLinkedQueue<CommitStats> stats = new ConcurrentLinkedQueue<>();
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Callable<Void>> writers = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                String id = "thread-" + t;
                writers.add(() -> {
                    for (int c = 0; c < commits; c++) {
                        stats.add(tree.commit(puts(entry("hot", id)), hotKeyMaxAttempts));
                    }
                    return null;
                });
            }
            for (Future<Void> f : pool.invokeAll(writers)) {
                f.get(); // no commit failed
            }
        } finally {
            pool.shutdownNow();
        }
        assertEquals(threads * commits, stats.size());
        Map<Integer, Integer> distribution = new TreeMap<>();
        for (CommitStats s : stats) {
            assertTrue(s.attempts() >= 1 && s.attempts() <= hotKeyMaxAttempts, s.toString());
            distribution.merge(s.attempts(), 1, Integer::sum);
        }
        System.out.println("unlockedCollisionRetries attempts -> commits: " + distribution);
        String last = new String(tree.get(bytes("hot")).get().value(), StandardCharsets.UTF_8);
        assertTrue(last.matches("thread-[0-7]"), "the hot key holds one writer's value: " + last);
    }

    private static byte[] key16(int i) {
        return ByteBuffer.allocate(16).putLong(0x6a616e7573677261L).putLong(i).array();
    }

    @Test
    public void commitOfTenThousandEntriesIsAtomic() throws BackendException {
        for (int size : new int[]{100, 1_000, 10_000}) {
            GraphTree tree = freshTree();
            tree.commit(puts(entry("seed", "s")), MAX_ATTEMPTS); // slot established, tree not empty
            List<Entry> entries = new ArrayList<>(size);
            for (int i = 0; i < size; i++) {
                entries.add(new Entry(key16(i), ByteBuffer.allocate(4).putInt(i).array()));
            }
            try {
                CommitStats stats = tree.commit(batch(entries, List.of(), List.of()), MAX_ATTEMPTS);
                System.out.println("commit of " + size + " entries: " + stats);
                // A scan reads the entries back far faster than a get each
                Iterator<Entry> scanned = tree.scan(key16(0), key16(size), 1000);
                for (int i = 0; i < size; i++) {
                    assertTrue(scanned.hasNext(), "key " + i + " of " + size + " reads back");
                    Entry e = scanned.next();
                    assertArrayEquals(key16(i), e.key());
                    assertArrayEquals(ByteBuffer.allocate(4).putInt(i).array(), e.value());
                }
                assertFalse(scanned.hasNext());
            } catch (BackendException e) {
                System.out.println("commit of " + size + " entries failed: " + e);
                assertFalse(tree.scan(key16(0), key16(size), 1000).hasNext(), "a failed commit writes no key");
            }
        }
    }

    /**
     * A batch of many small entries splits one node into many. Planning that split once kept, for every entry, every
     * end its node could have (Aspen {@code SplitPlan.runs}): about 25,000 times 2,700 list cells here, more than the
     * test heap, as {@code KeyColumnValueStoreTest}'s 25,000-entry loads found.
     */
    @Test
    public void commitOfManySmallEntriesSplitsWithinTheHeap() throws BackendException {
        final int size = 25_000;
        GraphTree tree = freshTree();
        tree.commit(puts(entry("seed", "s")), MAX_ATTEMPTS);
        List<Entry> entries = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            entries.add(new Entry(key16(i), ByteBuffer.allocate(4).putInt(i).array()));
        }
        CommitStats stats = tree.commit(batch(entries, List.of(), List.of()), MAX_ATTEMPTS);
        System.out.println("commit of " + size + " entries: " + stats);
        Iterator<Entry> scanned = tree.scan(key16(0), key16(size), 1000);
        for (int i = 0; i < size; i++) {
            assertTrue(scanned.hasNext(), "key " + i + " reads back");
            assertArrayEquals(key16(i), scanned.next().key());
        }
        assertFalse(scanned.hasNext());
    }

    @Test
    public void clearEmptiesTree() throws BackendException {
        GraphTree tree = freshTree();
        List<Entry> entries = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            entries.add(new Entry(key16(i), key16(i)));
        }
        tree.commit(batch(entries, List.of(), List.of()), MAX_ATTEMPTS);
        assertFalse(tree.isEmpty());

        tree.clear();
        assertTrue(tree.isEmpty());
        for (int i = 0; i < 100; i++) {
            assertFalse(tree.get(key16(i)).isPresent());
        }

        tree.commit(puts(entry("after", "clear")), MAX_ATTEMPTS);
        assertArrayEquals(bytes("clear"), tree.get(bytes("after")).get().value());
        assertFalse(tree.isEmpty());
    }

    @Test
    public void isEmptyIgnoresWriterSlots() throws BackendException {
        GraphTree tree = freshTree();
        assertTrue(tree.isEmpty());
        tree.commit(puts(entry("a", "1")), MAX_ATTEMPTS);
        assertFalse(tree.isEmpty());
        tree.commit(deletes("a"), MAX_ATTEMPTS);
        assertTrue(tree.isEmpty(), "only the writer slot is left");
        tree.commit(puts(entry("zzz", "1")), MAX_ATTEMPTS); // sorts after the slots
        assertFalse(tree.isEmpty());
    }

    @Test
    public void clearLeavesOtherInstancesWorking() throws BackendException {
        String name = "t-" + UUID.randomUUID();
        GraphTree a = open(name);
        GraphTree b = open(name);
        a.commit(puts(entry("a", "1")), MAX_ATTEMPTS);
        b.commit(puts(entry("b", "1")), MAX_ATTEMPTS);

        a.clear();
        assertTrue(a.isEmpty());
        assertTrue(b.isEmpty());
        assertFalse(b.get(bytes("b")).isPresent());

        // Both instances' slots are gone: each commit finds its slot stale and makes it again
        b.commit(puts(entry("b", "2")), MAX_ATTEMPTS);
        a.commit(puts(entry("a", "2")), MAX_ATTEMPTS);
        b.commit(puts(entry("b", "3")), MAX_ATTEMPTS);
        a.commit(puts(entry("a", "3")), MAX_ATTEMPTS);
        assertArrayEquals(bytes("3"), a.get(bytes("b")).get().value());
        assertArrayEquals(bytes("3"), b.get(bytes("a")).get().value());

        // Cleared again through the other instance, with both slots in the tree
        b.clear();
        assertTrue(a.isEmpty());
        a.commit(puts(entry("a", "4")), MAX_ATTEMPTS);
        b.commit(puts(entry("b", "4")), MAX_ATTEMPTS);
        assertArrayEquals(bytes("4"), b.get(bytes("a")).get().value());
        assertArrayEquals(bytes("4"), a.get(bytes("b")).get().value());
    }

    /** As above, with a tree of more than one tier, whose upper tiers the other instance has read and cached */
    @Test
    public void clearOfLargeTreeLeavesOtherInstancesWorking() throws BackendException {
        String name = "t-" + UUID.randomUUID();
        GraphTree a = open(name);
        GraphTree b = open(name);
        int total = 5000;
        for (int start = 0; start < total; start += 1000) {
            List<Entry> entries = new ArrayList<>();
            for (int i = start; i < start + 1000; i++) {
                entries.add(new Entry(key16(i), key16(i)));
            }
            a.commit(batch(entries, List.of(), List.of()), MAX_ATTEMPTS);
        }
        b.commit(puts(entry("b", "1")), MAX_ATTEMPTS);
        for (int i = 0; i < total; i += 500) {
            assertTrue(b.get(key16(i)).isPresent());
        }

        a.clear();
        assertTrue(b.isEmpty());
        assertFalse(b.get(key16(0)).isPresent());
        assertFalse(b.get(key16(total - 1)).isPresent());

        b.commit(puts(new Entry(key16(7), bytes("b")), entry("b", "2")), MAX_ATTEMPTS);
        a.commit(puts(new Entry(key16(4000), bytes("a"))), MAX_ATTEMPTS);
        assertArrayEquals(bytes("b"), a.get(key16(7)).get().value());
        assertArrayEquals(bytes("2"), a.get(bytes("b")).get().value());
        assertArrayEquals(bytes("a"), b.get(key16(4000)).get().value());
        assertFalse(a.get(key16(8)).isPresent());
    }

    @Test
    public void interruptedCommitIsPermanentAndKeepsTheFlag() throws BackendException {
        GraphTree tree = freshTree();
        Thread.currentThread().interrupt();
        try {
            BackendException e = assertThrows(BackendException.class,
                () -> tree.commit(puts(entry("a", "1")), MAX_ATTEMPTS));
            assertTrue(e instanceof PermanentBackendException, e.toString());
            assertTrue(Thread.currentThread().isInterrupted(), "the interrupt flag is restored");
        } finally {
            Thread.interrupted();
        }
    }

    /** A future that never completes, for an attempt to wait on in place of its own */
    private static scala.concurrent.Future<?> never() {
        return scala.concurrent.Promise$.MODULE$.apply().future();
    }

    /** The test hook which has the given stage of each commit attempt wait on a future that never completes */
    private static BiFunction<String, scala.concurrent.Future<?>, scala.concurrent.Future<?>> stall(String stage,
                                                                                               boolean interrupt) {
        return (s, f) -> {
            if (!s.equals(stage)) return f;
            if (interrupt) Thread.currentThread().interrupt();
            return never();
        };
    }

    private static final Duration SHORT_TIMEOUT = Duration.ofSeconds(3);

    /**
     * Once the transaction is sent, a wait for its outcome that times out leaves the outcome unknown (Aspen may still
     * commit it): the same permanent failure as Aspen's TransactionOutcomeUnknown, never a retryable one. The writer
     * slot is read again before the next commit.
     */
    @Test
    public void commitTimeoutOnceSentIsAnUnknownOutcome() throws BackendException {
        GraphTree tree = GraphTree.open(provider, "t-" + UUID.randomUUID(), SHORT_TIMEOUT);
        tree.commit(puts(entry("seed", "s")), MAX_ATTEMPTS);
        tree.setAwaitHook(stall("commit", false));
        PermanentBackendException e = assertThrows(PermanentBackendException.class,
            () -> tree.commit(puts(entry("a", "1")), MAX_ATTEMPTS));
        assertTrue(e.getMessage().contains("outcome of the commit is unknown"), e::toString);
        assertInstanceOf(TimeoutException.class, e.getCause());

        tree.setAwaitHook((s, f) -> f);
        tree.commit(puts(entry("b", "2")), MAX_ATTEMPTS);
        assertArrayEquals(bytes("2"), tree.get(bytes("b")).get().value());
    }

    /** As a timeout: an interrupt while waiting for a sent transaction's outcome leaves it unknown */
    @Test
    public void commitInterruptOnceSentIsAnUnknownOutcomeAndKeepsTheFlag() throws BackendException {
        GraphTree tree = freshTree();
        tree.commit(puts(entry("seed", "s")), MAX_ATTEMPTS);
        tree.setAwaitHook(stall("commit", true));
        try {
            PermanentBackendException e = assertThrows(PermanentBackendException.class,
                () -> tree.commit(puts(entry("a", "1")), MAX_ATTEMPTS));
            assertTrue(e.getMessage().contains("outcome of the commit is unknown"), e::toString);
            assertInstanceOf(InterruptedException.class, e.getCause());
            assertTrue(Thread.currentThread().isInterrupted(), "the interrupt flag is restored");
        } finally {
            Thread.interrupted();
        }
        tree.setAwaitHook((s, f) -> f);
        tree.commit(puts(entry("b", "2")), MAX_ATTEMPTS);
        assertArrayEquals(bytes("2"), tree.get(bytes("b")).get().value());
    }

    /** A prepare that times out is never sent: the failure is temporary and nothing is written */
    @Test
    public void prepareTimeoutIsTemporaryAndWritesNothing() throws BackendException {
        GraphTree tree = GraphTree.open(provider, "t-" + UUID.randomUUID(), SHORT_TIMEOUT);
        tree.commit(puts(entry("seed", "s")), MAX_ATTEMPTS);
        tree.setAwaitHook(stall("prepare", false));
        TemporaryBackendException e = assertThrows(TemporaryBackendException.class,
            () -> tree.commit(puts(entry("a", "1")), MAX_ATTEMPTS));
        assertTrue(e.getMessage().contains("timed out"), e::toString);

        tree.setAwaitHook((s, f) -> f);
        tree.commit(puts(entry("b", "2")), MAX_ATTEMPTS);
        assertFalse(tree.get(bytes("a")).isPresent(), "the timed-out transaction was never sent");
        assertArrayEquals(bytes("2"), tree.get(bytes("b")).get().value());
    }

    /** An interrupt before the transaction is sent is a plain interrupted failure, not an unknown outcome */
    @Test
    public void prepareInterruptIsPermanentButNotUnknown() throws BackendException {
        GraphTree tree = freshTree();
        tree.commit(puts(entry("seed", "s")), MAX_ATTEMPTS);
        tree.setAwaitHook(stall("prepare", true));
        try {
            PermanentBackendException e = assertThrows(PermanentBackendException.class,
                () -> tree.commit(puts(entry("a", "1")), MAX_ATTEMPTS));
            assertTrue(e.getMessage().contains("interrupted"), e::toString);
            assertFalse(e.getMessage().contains("unknown"), e::toString);
            assertTrue(Thread.currentThread().isInterrupted(), "the interrupt flag is restored");
        } finally {
            Thread.interrupted();
        }
        tree.setAwaitHook((s, f) -> f);
        assertFalse(tree.get(bytes("a")).isPresent());
    }

    /**
     * Writers each on a GraphTree instance of their own (no shared JVM lock table between them, as across processes)
     * all lock one key at one revision and put it, released together: exactly one commits, every other fails on its
     * lock, and the key holds the winner's value.
     */
    @Test
    public void lockRaceAcrossInstancesHasExactlyOneWinner() throws Exception {
        String name = "t-" + UUID.randomUUID();
        int writers = 8;
        GraphTree setup = open(name);
        setup.commit(puts(entry("k", "initial")), MAX_ATTEMPTS);
        UUID r = revisionOf(setup, "k");
        List<GraphTree> trees = new ArrayList<>();
        for (int i = 0; i < writers; i++) {
            trees.add(open(name));
        }
        // Enough attempts that no writer runs out while all of them keep aborting each other
        int raceMaxAttempts = 100;
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(writers);
        List<Future<String>> outcomes = new ArrayList<>();
        try {
            for (int i = 0; i < writers; i++) {
                GraphTree tree = trees.get(i);
                String value = "writer-" + i;
                outcomes.add(pool.submit(() -> {
                    start.await();
                    try {
                        tree.commit(batch(List.of(entry("k", value)), List.of(), List.of(lock("k", r))),
                            raceMaxAttempts);
                        return value;
                    } catch (PermanentLockingException e) {
                        return null;
                    }
                }));
            }
            start.countDown();
            List<String> winners = new ArrayList<>();
            for (Future<String> outcome : outcomes) {
                String won = outcome.get(); // any failure other than a lock failure fails the test
                if (won != null) winners.add(won);
            }
            assertEquals(1, winners.size(), "winners: " + winners);
            assertArrayEquals(bytes(winners.get(0)), setup.get(bytes("k")).get().value());
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * A commit whose every attempt loses to a competing write runs out of attempts and fails with a temporary
     * failure. With one attempt, a write of the same (unlocked) key by another instance between the attempt's prepare
     * and its commit aborts it deterministically.
     */
    @Test
    public void exhaustedAttemptsFailTemporarily() throws BackendException {
        String name = "t-" + UUID.randomUUID();
        GraphTree tree = open(name);
        GraphTree competitor = open(name);
        tree.commit(puts(entry("hot", "0")), MAX_ATTEMPTS);
        competitor.commit(puts(entry("other", "0")), MAX_ATTEMPTS);
        tree.setAwaitHook((stage, f) -> {
            if (stage.equals("prepare")) {
                try {
                    scala.concurrent.Await.result(f, scala.concurrent.duration.Duration.create(60, TimeUnit.SECONDS));
                    competitor.commit(puts(entry("hot", "competitor")), MAX_ATTEMPTS);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
            return f;
        });
        TemporaryBackendException e = assertThrows(TemporaryBackendException.class,
            () -> tree.commit(puts(entry("hot", "mine")), 1));
        assertTrue(e.getMessage().contains("not done after 1 attempts"), e::toString);
        assertArrayEquals(bytes("competitor"), tree.get(bytes("hot")).get().value());
    }
}
