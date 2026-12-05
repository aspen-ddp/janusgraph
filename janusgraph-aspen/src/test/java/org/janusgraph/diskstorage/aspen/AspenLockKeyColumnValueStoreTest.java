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
import org.janusgraph.diskstorage.KeyValueStoreUtil;
import org.janusgraph.diskstorage.LockKeyColumnValueStoreTest;
import org.janusgraph.diskstorage.StaticBuffer;
import org.janusgraph.diskstorage.configuration.Configuration;
import org.janusgraph.diskstorage.configuration.MergedConfiguration;
import org.janusgraph.diskstorage.keycolumnvalue.KCVSUtil;
import org.janusgraph.diskstorage.keycolumnvalue.KeyColumnValueStore;
import org.janusgraph.diskstorage.keycolumnvalue.KeyColumnValueStoreManager;
import org.janusgraph.diskstorage.keycolumnvalue.StoreTransaction;
import org.janusgraph.diskstorage.keycolumnvalue.keyvalue.OrderedKeyValueStoreManagerAdapter;
import org.janusgraph.diskstorage.locking.PermanentLockingException;
import org.janusgraph.diskstorage.util.StaticArrayEntry;
import org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static org.janusgraph.diskstorage.keycolumnvalue.KeyColumnValueStore.NO_DELETIONS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The lock tests on Aspen, whose store managers here all open one graph, as the graph instances of a JVM which open one
 * graph do: they share the locks of its keys.
 */
public class AspenLockKeyColumnValueStoreTest extends LockKeyColumnValueStoreTest {

    private static final String GRAPH_NAME = "lock-test";
    private static final String NO_EXPIRY = "An Aspen backend lock is held until its transaction commits or rolls back";

    private final StaticBuffer key = KeyValueStoreUtil.getBuffer("testkey");
    private final StaticBuffer column = KeyValueStoreUtil.getBuffer("col1");
    private final StaticBuffer value = KeyValueStoreUtil.getBuffer("val1");
    private final StaticBuffer otherValue = KeyValueStoreUtil.getBuffer("val2");

    /** The test's configuration (its lock settings) over the Aspen one, on the same graph for every id */
    @Override
    public KeyColumnValueStoreManager openStorageManager(int id, Configuration configuration) throws BackendException {
        return openStorageManager(
            new MergedConfiguration(configuration, AspenStorageSetup.getAspenConfiguration(GRAPH_NAME)));
    }

    private static KeyColumnValueStoreManager openStorageManager(Configuration configuration) throws BackendException {
        return new OrderedKeyValueStoreManagerAdapter(new AspenStoreManager(configuration));
    }

    private List<Entry> entry(StaticBuffer entryValue) {
        return Collections.singletonList(StaticArrayEntry.of(column, entryValue));
    }

    /**
     * The managers share their locks, so a transaction of one fails at once to take a lock which a transaction of
     * another holds, rather than when it commits, as against another process.
     */
    @Override
    @Test
    public void testRemoteLockContention() throws BackendException {
        store[0].acquireLock(key, column, null, tx[0][0]);
        assertThrows(PermanentLockingException.class, () -> store[1].acquireLock(key, column, null, tx[1][0]));
        store[0].mutate(key, entry(value), NO_DELETIONS, tx[0][0]);
        tx[0][0].commit();
        tx[0][0] = newTransaction(manager[0]);

        store[1].acquireLock(key, column, value, tx[1][1]);
        store[1].mutate(key, entry(otherValue), NO_DELETIONS, tx[1][1]);
        tx[1][1].commit();
        tx[1][1] = newTransaction(manager[1]);
        assertEquals(otherValue, KCVSUtil.get(store[0], key, column, tx[0][0]));
    }

    @Override
    @Test
    @Disabled(NO_EXPIRY)
    public void expiredLocalLockIsIgnored() {
    }

    @Override
    @Test
    @Disabled(NO_EXPIRY)
    public void expiredRemoteLockIsIgnored() {
    }

    @Override
    @Test
    @Disabled(NO_EXPIRY)
    public void repeatLockingDoesNotExtendExpiration() {
    }

    @Test
    public void testCommitAndRollbackReleaseTheLocks() throws BackendException {
        store[0].acquireLock(key, column, null, tx[0][0]);
        tx[0][0].rollback();
        tx[0][0] = newTransaction(manager[0]);

        store[1].acquireLock(key, column, null, tx[1][0]);
        store[1].mutate(key, entry(value), NO_DELETIONS, tx[1][0]);
        tx[1][0].commit();
        tx[1][0] = newTransaction(manager[1]);

        store[0].acquireLock(key, column, value, tx[0][0]);
        store[0].mutate(key, entry(otherValue), NO_DELETIONS, tx[0][0]);
        tx[0][0].commit();
        tx[0][0] = newTransaction(manager[0]);
        assertEquals(otherValue, KCVSUtil.get(store[1], key, column, tx[1][0]));
    }

    /**
     * The lock records the key's revision when it is taken, and the commit requires it: a transaction which didn't
     * lock the key and wrote it since fails the lock holder's commit, as a writer in another process would.
     */
    @Test
    public void testCommitFailsWhereAnotherTransactionWroteTheLockedKey() throws BackendException {
        store[0].acquireLock(key, column, null, tx[0][0]);
        store[1].mutate(key, entry(value), NO_DELETIONS, tx[1][0]);
        tx[1][0].commit();
        tx[1][0] = newTransaction(manager[1]);

        store[0].mutate(key, entry(otherValue), NO_DELETIONS, tx[0][0]);
        try {
            assertThrows(PermanentLockingException.class, () -> tx[0][0].commit());
        } finally {
            tx[0][0] = newTransaction(manager[0]);
        }
        assertEquals(value, KCVSUtil.get(store[0], key, column, tx[0][0]));

        //The failed commit released the lock
        store[1].acquireLock(key, column, value, tx[1][0]);
        store[1].mutate(key, entry(otherValue), NO_DELETIONS, tx[1][0]);
        tx[1][0].commit();
        tx[1][0] = newTransaction(manager[1]);
        assertEquals(otherValue, KCVSUtil.get(store[0], key, column, tx[0][1]));
    }

    /**
     * Without transactions, Aspen takes no locks: two transactions both lock a key and write it.
     */
    @Test
    public void testNoLocksWithoutTransactions() throws BackendException {
        final KeyColumnValueStoreManager nonTransactional = openStorageManager(
            AspenStorageSetup.getAspenConfiguration(GRAPH_NAME + "-no-transactions")
                .set(GraphDatabaseConfiguration.STORAGE_TRANSACTIONAL, false));
        final KeyColumnValueStore nonTransactionalStore = nonTransactional.openDatabase(DB_NAME);
        try {
            final StoreTransaction first = nonTransactional.beginTransaction(getTxConfig());
            final StoreTransaction second = nonTransactional.beginTransaction(getTxConfig());
            nonTransactionalStore.acquireLock(key, column, null, first);
            nonTransactionalStore.acquireLock(key, column, null, second);
            nonTransactionalStore.mutate(key, entry(value), NO_DELETIONS, first);
            nonTransactionalStore.mutate(key, entry(otherValue), NO_DELETIONS, second);
            first.commit();
            second.commit();
            final StoreTransaction reader = nonTransactional.beginTransaction(getTxConfig());
            assertEquals(otherValue, KCVSUtil.get(nonTransactionalStore, key, column, reader));
            reader.commit();
        } finally {
            nonTransactionalStore.close();
            nonTransactional.clearStorage();
            nonTransactional.close();
        }
    }

    /**
     * The transactions of a manager of another graph don't contend for the locks of this one.
     */
    @Test
    public void testManagerOfAnotherGraphHasLocksOfItsOwn() throws BackendException {
        final KeyColumnValueStoreManager elsewhere =
            openStorageManager(AspenStorageSetup.getAspenConfiguration(GRAPH_NAME + "-elsewhere"));
        final KeyColumnValueStore elsewhereStore = elsewhere.openDatabase(DB_NAME);
        final StoreTransaction elsewhereTx = elsewhere.beginTransaction(getTxConfig());
        try {
            store[0].acquireLock(key, column, null, tx[0][0]);
            elsewhereStore.acquireLock(key, column, null, elsewhereTx);
            elsewhereStore.mutate(key, entry(value), NO_DELETIONS, elsewhereTx);
        } finally {
            elsewhereTx.rollback();
            elsewhereStore.close();
            elsewhere.clearStorage();
            elsewhere.close();
        }
    }
}
