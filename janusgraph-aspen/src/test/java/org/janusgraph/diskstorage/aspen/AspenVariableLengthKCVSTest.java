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


package org.janusgraph.diskstorage.aspen;

import org.janusgraph.AspenStorageSetup;
import org.janusgraph.diskstorage.BackendException;
import org.janusgraph.diskstorage.Entry;
import org.janusgraph.diskstorage.KeyColumnValueStoreTest;
import org.janusgraph.diskstorage.StaticBuffer;
import org.janusgraph.diskstorage.keycolumnvalue.KeyColumnValueStoreManager;
import org.janusgraph.diskstorage.keycolumnvalue.KeySliceQuery;
import org.janusgraph.diskstorage.keycolumnvalue.StoreTransaction;
import org.janusgraph.diskstorage.keycolumnvalue.keyvalue.OrderedKeyValueStoreManagerAdapter;
import org.janusgraph.diskstorage.util.StaticArrayBuffer;
import org.janusgraph.diskstorage.util.StaticArrayEntry;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class AspenVariableLengthKCVSTest extends KeyColumnValueStoreTest {

    @Override
    public KeyColumnValueStoreManager openStorageManager() throws BackendException {
        AspenStoreManager sm = new AspenStoreManager(AspenStorageSetup.getAspenConfiguration("kcvs-variable-test"));
        return new OrderedKeyValueStoreManagerAdapter(sm);
    }

    /**
     * Not run: its 64 threads share the test's one transaction field, and each one's checkSlice rolls back and
     * replaces the transaction, so a delete another thread has just buffered in it is lost before that thread commits
     * (seen: a column the thread had deleted read back). This backend buffers writes until commit, as BerkeleyJE does,
     * whose suites stub the test out.
     */
    @Override
    @Test
    @Disabled("Its threads share one transaction, which each one's checkSlice rolls back: a write another thread "
        + "has buffered in it is lost, on a backend which buffers writes until commit")
    public void testConcurrentGetSliceAndMutate() {
    }

    private static StaticBuffer buffer(String s) {
        return StaticArrayBuffer.of(s.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * A key which is a prefix of another key gets only its own columns: the variable-length key encoding keeps their
     * entries apart (as {@code BerkeleyVariableLengthKCVSTest} checks for BerkeleyJE).
     */
    @Test
    public void retrieveBackendAndGetKeyValue() throws BackendException {
        final StaticBuffer column = buffer("column");
        final StaticBuffer keyOne = buffer("hello");
        final StaticBuffer keyTwo = buffer("hel");

        StoreTransaction txh = manager.beginTransaction(getTxConfig());
        store.mutate(keyOne, Collections.singletonList(StaticArrayEntry.of(column, buffer("world"))),
            Collections.emptyList(), txh);
        txh.commit();
        txh = manager.beginTransaction(getTxConfig());
        store.mutate(keyTwo, Collections.singletonList(StaticArrayEntry.of(column, buffer("wor"))),
            Collections.emptyList(), txh);
        txh.commit();

        txh = manager.beginTransaction(getTxConfig());
        final List<Entry> result = store.getSlice(new KeySliceQuery(keyTwo,
            new StaticArrayBuffer(new byte[]{0}), new StaticArrayBuffer(new byte[]{(byte) 255})), txh);
        txh.commit();
        assertEquals(1, result.size());
        assertEquals(buffer("wor"), result.get(0).getValue());
    }
}
