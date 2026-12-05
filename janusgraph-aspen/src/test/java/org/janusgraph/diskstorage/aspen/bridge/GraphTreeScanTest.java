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
import java.util.Iterator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class GraphTreeScanTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(60);
    private static final int MAX_ATTEMPTS = 10;

    private final InProcessAspenProvider provider = new InProcessAspenProvider();

    private GraphTree openFresh() throws BackendException {
        return GraphTree.open(provider, "t-" + UUID.randomUUID(), TIMEOUT);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] key(int i) {
        return ByteBuffer.allocate(4).putInt(i).array();
    }

    private static void put(GraphTree tree, List<byte[]> keys) throws BackendException {
        int batchSize = 500;
        for (int s = 0; s < keys.size(); s += batchSize) {
            List<Entry> batch = new ArrayList<>();
            for (byte[] k : keys.subList(s, Math.min(keys.size(), s + batchSize))) {
                batch.add(new Entry(k, k));
            }
            tree.commit(new CommitBatch(batch, Collections.emptyList(), Collections.emptyList()), MAX_ATTEMPTS);
        }
    }

    private static List<byte[]> keysOf(Iterator<Entry> it) {
        List<byte[]> keys = new ArrayList<>();
        while (it.hasNext()) {
            keys.add(it.next().key());
        }
        return keys;
    }

    @Test
    public void emptyRange() throws BackendException {
        GraphTree tree = openFresh();
        put(tree, List.of(bytes("a"), bytes("b")));
        assertFalse(tree.scan(bytes("a"), bytes("a"), 10).hasNext());
    }

    @Test
    public void rangeIsHalfOpen() throws BackendException {
        GraphTree tree = openFresh();
        put(tree, List.of(bytes("a"), bytes("b"), bytes("c"), bytes("d")));
        List<byte[]> keys = keysOf(tree.scan(bytes("b"), bytes("d"), 10));
        assertEquals(2, keys.size());
        assertArrayEquals(bytes("b"), keys.get(0));
        assertArrayEquals(bytes("c"), keys.get(1));
    }

    @Test
    public void unsignedOrder() throws BackendException {
        GraphTree tree = openFresh();
        byte[][] expected = {{0x01}, {0x7f}, {(byte) 0x80}, {(byte) 0xff}};
        put(tree, List.of(expected[3], expected[1], expected[0], expected[2]));
        assertArrayEquals(expected[0], tree.scan(new byte[]{0x01}, new byte[]{0x02}, 2).next().key());
        // Starts above the writer slot keys ("_aspen_pin" + 0x00, which commits add), as JanusGraph's store prefixes do
        List<byte[]> keys = keysOf(tree.scan(new byte[]{0x60}, new byte[]{(byte) 0xff, (byte) 0xff}, 2));
        keys.add(0, expected[0]);
        assertEquals(4, keys.size());
        for (int i = 0; i < 4; i++) {
            assertArrayEquals(expected[i], keys.get(i));
        }
    }

    @Test
    public void pagesJoinSeamlessly() throws BackendException {
        GraphTree tree = openFresh();
        List<byte[]> all = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            all.add(key(i));
        }
        put(tree, all);
        List<byte[]> keys = keysOf(tree.scan(key(0), key(5000), 7));
        assertEquals(1000, keys.size());
        for (int i = 0; i < 1000; i++) {
            assertArrayEquals(key(i), keys.get(i));
        }
    }

    @Test
    public void scanAcrossPagesWithConcurrentInserts() throws Exception {
        GraphTree tree = openFresh();
        int evens = 2000;
        List<byte[]> even = new ArrayList<>();
        for (int i = 0; i < evens; i++) {
            even.add(key(2 * i));
        }
        put(tree, even);
        byte[] end = key(2 * evens);

        List<byte[]> odd = new ArrayList<>();
        for (int i = 0; i < 500; i++) {
            odd.add(key(8 * i + 1));
        }
        Iterator<Entry> it = tree.scan(key(0), end, 13);
        List<byte[]> seen = new ArrayList<>();
        seen.add(it.next().key());
        CompletableFuture<Void> writer = CompletableFuture.runAsync(() -> {
            try {
                put(tree, odd);
            } catch (BackendException e) {
                throw new RuntimeException(e);
            }
        });
        seen.addAll(keysOf(it));
        writer.get();

        for (int i = 1; i < seen.size(); i++) {
            assertTrue(java.util.Arrays.compareUnsigned(seen.get(i - 1), seen.get(i)) < 0,
                "strictly ascending at " + i);
        }
        int evenSeen = 0;
        for (byte[] k : seen) {
            int v = ByteBuffer.wrap(k).getInt();
            assertTrue(v < 2 * evens, "nothing at or past end");
            if (v % 2 == 0) {
                evenSeen++;
            }
        }
        assertEquals(evens, evenSeen);
    }
}
