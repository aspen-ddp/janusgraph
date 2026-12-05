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
import org.janusgraph.diskstorage.aspen.InProcessAspenProvider;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class GraphTreeTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(60);
    private static final int MAX_ATTEMPTS = 10;

    private final InProcessAspenProvider provider = new InProcessAspenProvider();

    private static String freshGraphName() {
        return "t-" + UUID.randomUUID();
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static CommitBatch puts(List<Entry> entries) {
        return new CommitBatch(entries, Collections.emptyList(), Collections.emptyList());
    }

    private static CommitBatch puts(Entry... entries) {
        return puts(List.of(entries));
    }

    private GraphTree open(String graphName) throws BackendException {
        return GraphTree.open(provider, graphName, TIMEOUT);
    }

    @Test
    public void openCreatesEmptyTree() throws BackendException {
        GraphTree tree = open(freshGraphName());
        assertFalse(tree.get(bytes("a")).isPresent());
    }

    @Test
    public void putThenGet() throws BackendException {
        GraphTree tree = open(freshGraphName());
        tree.commit(puts(new Entry(bytes("a"), bytes("1")), new Entry(bytes("b"), bytes("2"))), MAX_ATTEMPTS);

        Optional<ReadResult> a = tree.get(bytes("a"));
        assertTrue(a.isPresent());
        assertArrayEquals(bytes("1"), a.get().value());
        assertNotNull(a.get().revision());
        assertArrayEquals(bytes("2"), tree.get(bytes("b")).get().value());
    }

    @Test
    public void reopenSeesSameTree() throws BackendException {
        String name = freshGraphName();
        open(name).commit(puts(new Entry(bytes("k"), bytes("v"))), MAX_ATTEMPTS);

        Optional<ReadResult> k = open(name).get(bytes("k"));
        assertTrue(k.isPresent());
        assertArrayEquals(bytes("v"), k.get().value());
    }

    @Test
    public void concurrentOpensOfNewGraphAgree() throws Exception {
        String name = freshGraphName();
        int threads = 4;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Callable<GraphTree>> opens = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                byte[] key = bytes("key-" + i);
                opens.add(() -> {
                    GraphTree tree = open(name);
                    tree.commit(puts(new Entry(key, key)), MAX_ATTEMPTS);
                    return tree;
                });
            }
            List<GraphTree> trees = new ArrayList<>();
            for (Future<GraphTree> f : pool.invokeAll(opens)) {
                trees.add(f.get());
            }
            for (GraphTree tree : trees) {
                for (int i = 0; i < threads; i++) {
                    Optional<ReadResult> r = tree.get(bytes("key-" + i));
                    assertTrue(r.isPresent(), "key-" + i + " is visible through every instance");
                    assertArrayEquals(bytes("key-" + i), r.get().value());
                }
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    public void everyCommitIsPinnedWithoutReplaySafe() throws BackendException {
        GraphTree tree = open(freshGraphName());
        // Only brand-new keys, into the node the first commit created: no put carries a pin of its own
        for (int i = 0; i < 5; i++) {
            CommitStats stats = tree.commit(puts(new Entry(bytes("new-" + i), bytes("v" + i))), MAX_ATTEMPTS);
            assertTrue(stats.attempts() >= 1);
        }
        for (int i = 0; i < 5; i++) {
            assertArrayEquals(bytes("v" + i), tree.get(bytes("new-" + i)).get().value());
        }
        // The writer slots live under their own prefix: a get of any other key never returns one
        assertFalse(tree.get(bytes("_aspen_pin")).isPresent());
        assertFalse(tree.get(new byte[0]).isPresent());
        assertFalse(tree.get(bytes("new-5")).isPresent());
    }

    /**
     * Many threads committing through one instance borrow, create and return writer slots concurrently. Every commit
     * also puts one key all threads share, so commits collide there and retry: the attempts limit is generous, since
     * this test is about the slots, not about how many retries a hot key costs (in runs of this test up to 10).
     */
    @Test
    public void concurrentCommitsThroughOneInstance() throws Exception {
        GraphTree tree = open(freshGraphName());
        int hotKeyMaxAttempts = 100;
        int threads = 8;
        int commits = 20;
        int keysPerCommit = 3;
        byte[] shared = bytes("shared");
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Callable<Void>> writers = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int thread = t;
                writers.add(() -> {
                    for (int c = 0; c < commits; c++) {
                        List<Entry> batch = new ArrayList<>();
                        for (int k = 0; k < keysPerCommit; k++) {
                            byte[] key = bytes("w-" + thread + "-" + c + "-" + k);
                            batch.add(new Entry(key, key));
                        }
                        batch.add(new Entry(shared, bytes("thread-" + thread)));
                        tree.commit(puts(batch), hotKeyMaxAttempts);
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
        for (int t = 0; t < threads; t++) {
            for (int c = 0; c < commits; c++) {
                for (int k = 0; k < keysPerCommit; k++) {
                    byte[] key = bytes("w-" + t + "-" + c + "-" + k);
                    Optional<ReadResult> r = tree.get(key);
                    assertTrue(r.isPresent(), "w-" + t + "-" + c + "-" + k + " reads back");
                    assertArrayEquals(key, r.get().value());
                }
            }
        }
        String last = new String(tree.get(shared).get().value(), StandardCharsets.UTF_8);
        assertTrue(last.startsWith("thread-"), "the shared key holds one writer's value: " + last);
    }

    @Test
    public void emptyBatchCommitsNothing() throws BackendException {
        CommitStats stats = open(freshGraphName()).commit(puts(), MAX_ATTEMPTS);
        assertEquals(0, stats.attempts());
    }

    private static byte[] key16(int i) {
        return ByteBuffer.allocate(16).putLong(0x6a616e7573677261L).putLong(i).array();
    }

    @Test
    public void manyPutsSplitNodes() throws BackendException {
        GraphTree tree = open(freshGraphName());
        int total = 5000;
        int batchSize = 500;
        for (int start = 0; start < total; start += batchSize) {
            List<Entry> batch = new ArrayList<>();
            for (int i = start; i < start + batchSize; i++) {
                batch.add(new Entry(key16(i), ByteBuffer.allocate(4).putInt(i).array()));
            }
            tree.commit(puts(batch), MAX_ATTEMPTS);
        }
        for (int i = 0; i < total; i++) {
            Optional<ReadResult> r = tree.get(key16(i));
            assertTrue(r.isPresent(), "key " + i + " reads back");
            assertArrayEquals(ByteBuffer.allocate(4).putInt(i).array(), r.get().value());
        }
    }
}
