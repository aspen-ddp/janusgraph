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
import org.janusgraph.diskstorage.PermanentBackendException;
import org.janusgraph.diskstorage.StaticBuffer;
import org.janusgraph.diskstorage.configuration.ModifiableConfiguration;
import org.janusgraph.diskstorage.keycolumnvalue.StoreTransaction;
import org.janusgraph.diskstorage.keycolumnvalue.keyvalue.KVQuery;
import org.janusgraph.diskstorage.keycolumnvalue.keyvalue.KeyValueEntry;
import org.janusgraph.diskstorage.locking.PermanentLockingException;
import org.janusgraph.diskstorage.util.RecordIterator;
import org.janusgraph.diskstorage.util.StandardBaseTransactionConfig;
import org.janusgraph.diskstorage.util.StaticArrayBuffer;
import org.janusgraph.diskstorage.util.time.TimestampProviders;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.STORAGE_TRANSACTIONAL;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Behaviour of the Aspen backend that {@code KeyValueStoreTest} does not pin down: store prefixes, transaction
 * buffering and what reads see of it, the JVM-local lock table and configuration.
 */
public class AspenBackendBehaviourTest {

    private final String graphName = "behaviour-" + UUID.randomUUID();
    private final List<AspenStoreManager> managers = new ArrayList<>();

    private AspenStoreManager open(ModifiableConfiguration config) throws BackendException {
        AspenStoreManager manager = new AspenStoreManager(config);
        managers.add(manager);
        return manager;
    }

    private AspenStoreManager open() throws BackendException {
        return open(AspenStorageSetup.getAspenConfiguration(graphName));
    }

    @AfterEach
    public void closeManagers() throws BackendException {
        for (AspenStoreManager manager : managers) manager.close();
    }

    private static StoreTransaction begin(AspenStoreManager manager) throws BackendException {
        return manager.beginTransaction(StandardBaseTransactionConfig.of(TimestampProviders.MICRO));
    }

    private static StaticBuffer buf(int... bytes) {
        byte[] b = new byte[bytes.length];
        for (int i = 0; i < bytes.length; i++) b[i] = (byte) bytes[i];
        return StaticArrayBuffer.of(b);
    }

    private static final StaticBuffer K = buf('k');
    private static final StaticBuffer J = buf('j');
    private static final StaticBuffer ONE = buf(1);
    private static final StaticBuffer TWO = buf(2);

    @Test
    public void scanStaysInsideItsStore() throws BackendException {
        AspenStoreManager manager = open();
        AspenKeyValueStore edges = manager.openDatabase("edgestore");
        AspenKeyValueStore locks = manager.openDatabase("edgestore_lock_");
        StaticBuffer low = buf(0x00);
        StaticBuffer high = buf(0xff, 0xff, 0xff, 0xff);
        StoreTransaction tx = begin(manager);
        edges.insert(low, ONE, tx, null);
        edges.insert(high, ONE, tx, null);
        locks.insert(low, TWO, tx, null);
        locks.insert(high, TWO, tx, null);
        tx.commit();

        StoreTransaction reader = begin(manager);
        List<StaticBuffer> keys = new ArrayList<>();
        try (RecordIterator<KeyValueEntry> it = edges.getSlice(
                new KVQuery(buf(), buf(0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff)), reader)) {
            while (it.hasNext()) {
                KeyValueEntry entry = it.next();
                assertEquals(ONE, entry.getValue());
                keys.add(entry.getKey());
            }
        } catch (java.io.IOException e) {
            throw new AssertionError(e);
        }
        assertEquals(List.of(low, high), keys);
        reader.commit();
    }

    @Test
    public void lastWriteToAKeyWins() throws BackendException {
        AspenStoreManager manager = open();
        AspenKeyValueStore store = manager.openDatabase("s");
        StoreTransaction tx = begin(manager);
        store.insert(K, ONE, tx, null);
        store.insert(K, TWO, tx, null);
        store.insert(J, ONE, tx, null);
        store.delete(J, tx);
        tx.commit();

        StoreTransaction reader = begin(manager);
        assertEquals(TWO, store.get(K, reader));
        assertNull(store.get(J, reader));
        reader.commit();
    }

    @Test
    public void readsSeeOwnWritesAndOthersCommittedOnly() throws BackendException {
        AspenStoreManager manager = open();
        AspenKeyValueStore store = manager.openDatabase("s");
        StoreTransaction setup = begin(manager);
        store.insert(J, ONE, setup, null);
        setup.commit();

        StoreTransaction tx1 = begin(manager);
        StoreTransaction tx2 = begin(manager);
        store.insert(K, ONE, tx1, null);
        store.delete(J, tx1);
        assertEquals(ONE, store.get(K, tx1));
        assertTrue(store.containsKey(K, tx1));
        assertNull(store.get(J, tx1));
        assertFalse(store.containsKey(J, tx1));
        assertNull(store.get(K, tx2));
        assertEquals(ONE, store.get(J, tx2));
        tx1.commit();
        assertEquals(ONE, store.get(K, tx2));
        assertNull(store.get(J, tx2));
        tx2.commit();
    }

    @Test
    public void sliceMergesOwnWrites() throws BackendException {
        AspenStoreManager manager = open();
        AspenKeyValueStore store = manager.openDatabase("s");
        AspenKeyValueStore other = manager.openDatabase("t");
        StoreTransaction setup = begin(manager);
        store.insert(buf(1), ONE, setup, null);
        store.insert(buf(3), ONE, setup, null);
        store.insert(buf(5), ONE, setup, null);
        store.insert(buf(7), ONE, setup, null);
        setup.commit();

        StoreTransaction tx = begin(manager);
        store.insert(buf(0), TWO, tx, null);  // before the range
        store.insert(buf(2), TWO, tx, null);  // added inside the range
        store.insert(buf(5), TWO, tx, null);  // replaces a committed entry
        store.delete(buf(3), tx);              // hides a committed entry
        store.insert(buf(6), TWO, tx, null);
        store.insert(buf(9), TWO, tx, null);  // past the range
        other.insert(buf(4), TWO, tx, null);  // another store

        assertEquals(List.of(buf(1), buf(2), buf(5), buf(6), buf(7)), keys(store, tx, buf(1), buf(8), -1));
        assertEquals(TWO, slice(store, tx, buf(5), buf(6), -1).get(0).getValue());
        // The limit applies to the merged entries: the hidden 3 does not count, the added 2 does
        assertEquals(List.of(buf(1), buf(2), buf(5)), keys(store, tx, buf(1), buf(8), 3));

        StoreTransaction reader = begin(manager);
        assertEquals(List.of(buf(1), buf(3), buf(5), buf(7)), keys(store, reader, buf(1), buf(8), -1));
        reader.commit();
        tx.rollback();
    }

    private static List<KeyValueEntry> slice(AspenKeyValueStore store, StoreTransaction tx, StaticBuffer start,
                                             StaticBuffer end, int limit) throws BackendException {
        KVQuery query = limit > 0 ? new KVQuery(start, end, limit) : new KVQuery(start, end);
        List<KeyValueEntry> entries = new ArrayList<>();
        try (RecordIterator<KeyValueEntry> it = store.getSlice(query, tx)) {
            it.forEachRemaining(entries::add);
        } catch (java.io.IOException e) {
            throw new AssertionError(e);
        }
        return entries;
    }

    private static List<StaticBuffer> keys(AspenKeyValueStore store, StoreTransaction tx, StaticBuffer start,
                                           StaticBuffer end, int limit) throws BackendException {
        List<StaticBuffer> keys = new ArrayList<>();
        for (KeyValueEntry entry : slice(store, tx, start, end, limit)) keys.add(entry.getKey());
        return keys;
    }

    @Test
    public void rollbackDiscards() throws BackendException {
        AspenStoreManager manager = open();
        AspenKeyValueStore store = manager.openDatabase("s");
        StoreTransaction tx = begin(manager);
        store.insert(K, ONE, tx, null);
        tx.rollback();

        StoreTransaction reader = begin(manager);
        assertNull(store.get(K, reader));
        reader.commit();
    }

    @Test
    public void nonTransactionalWritesImmediately() throws BackendException {
        AspenStoreManager manager = open(AspenStorageSetup.getAspenConfiguration(graphName)
            .set(STORAGE_TRANSACTIONAL, false));
        AspenKeyValueStore store = manager.openDatabase("s");
        StoreTransaction writer = begin(manager);
        StoreTransaction reader = begin(manager);
        store.insert(K, ONE, writer, null);
        assertEquals(ONE, store.get(K, reader));
        writer.commit();
        reader.commit();
    }

    @Test
    public void secondLockFailsAtOnce() throws BackendException {
        AspenStoreManager first = open();
        AspenStoreManager second = open();
        AspenKeyValueStore store1 = first.openDatabase("s");
        AspenKeyValueStore store2 = second.openDatabase("s");
        StoreTransaction tx1 = begin(first);
        StoreTransaction tx2 = begin(second);
        store1.acquireLock(K, null, tx1);
        assertThrows(PermanentLockingException.class, () -> store2.acquireLock(K, null, tx2));
        store1.insert(K, ONE, tx1, null);
        tx1.commit();
        tx2.rollback();

        StoreTransaction tx3 = begin(second);
        store2.acquireLock(K, ONE, tx3);
        store2.insert(K, TWO, tx3, null);
        tx3.commit();
        StoreTransaction reader = begin(first);
        assertEquals(TWO, store1.get(K, reader));
        reader.commit();
    }

    /**
     * Locking is optimistic in JanusGraph's sense: of two transactions which write a key, each locking it as JanusGraph
     * does when it commits, the first to commit wins and the other fails on its lock, the key no longer having the
     * value it expected (JanusGraphTest.testConsistencyEnforcement).
     */
    @Test
    public void firstToCommitWinsAndTheOtherFailsOnItsExpectedValue() throws BackendException {
        AspenStoreManager manager = open();
        assertTrue(manager.getFeatures().hasOptimisticLocking());
        AspenKeyValueStore store = manager.openDatabase("s");
        StoreTransaction tx1 = begin(manager);
        StoreTransaction tx2 = begin(manager);
        store.insert(K, ONE, tx1, null);
        store.insert(K, TWO, tx2, null);

        store.acquireLock(K, null, tx1);
        tx1.commit();
        PermanentLockingException failure =
            assertThrows(PermanentLockingException.class, () -> store.acquireLock(K, null, tx2));
        assertTrue(failure.getMessage().contains("Expected value mismatch for"), failure::getMessage);
        tx2.rollback();

        StoreTransaction reader = begin(manager);
        assertEquals(ONE, store.get(K, reader));
        reader.commit();
    }

    /** The writer slot keys of the graph's tree start with "_aspen_pin" 0x00: no store may share their key space */
    @Test
    public void storeNamesOfTheWriterSlotPrefixAreRefused() throws BackendException {
        AspenStoreManager manager = open();
        IllegalArgumentException e =
            assertThrows(IllegalArgumentException.class, () -> manager.openDatabase("_aspen_pin"));
        assertTrue(e.getMessage().contains("reserved"), e::getMessage);
        assertThrows(IllegalArgumentException.class, () -> manager.openDatabase("_aspen_pins"));
        manager.openDatabase("aspen_pin"); // not the prefix
    }

    @Test
    public void missingProviderFails() {
        ModifiableConfiguration config = AspenStorageSetup.getAspenConfiguration(graphName);
        config.remove(AspenStoreManager.CLIENT_PROVIDER);
        assertThrows(PermanentBackendException.class, () -> new AspenStoreManager(config));
    }
}
