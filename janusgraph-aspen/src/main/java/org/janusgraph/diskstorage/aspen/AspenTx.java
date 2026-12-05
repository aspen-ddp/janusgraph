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

import org.janusgraph.diskstorage.BackendException;
import org.janusgraph.diskstorage.BaseTransactionConfig;
import org.janusgraph.diskstorage.StaticBuffer;
import org.janusgraph.diskstorage.aspen.bridge.CommitBatch;
import org.janusgraph.diskstorage.aspen.bridge.CommitStats;
import org.janusgraph.diskstorage.aspen.bridge.Entry;
import org.janusgraph.diskstorage.aspen.bridge.LockCheck;
import org.janusgraph.diskstorage.aspen.bridge.ReadResult;
import org.janusgraph.diskstorage.common.AbstractStoreTransaction;
import org.janusgraph.diskstorage.locking.PermanentLockingException;
import org.janusgraph.diskstorage.util.StaticArrayBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentMap;

/**
 * A transaction on an Aspen graph. Its writes are buffered, the last put or delete of a key winning, and sent to Aspen
 * in one transaction at {@link #commit()}. Its reads see them over the committed data (other transactions see
 * committed data only). Each lock it takes records the revision of its key
 * as read, or that the key was absent, and the commit requires the key to be so still.
 * <p>
 * Without transactions ({@code storage.transactions=false}) each put and delete is committed at once, on its own.
 */
public class AspenTx extends AbstractStoreTransaction {

    private static final Logger log = LoggerFactory.getLogger(AspenTx.class);

    private final AspenStoreManager manager;
    private final ConcurrentMap<StaticBuffer, AspenTx> lockHolders;
    // Tree key to value, null for a delete; in tree order, so a store's range is a sub-map
    private final NavigableMap<StaticBuffer, StaticBuffer> buffer = new TreeMap<>();
    // Tree key to the revision it had when locked; empty if it was absent
    private final Map<StaticBuffer, Optional<UUID>> locks = new LinkedHashMap<>();

    AspenTx(AspenStoreManager manager, BaseTransactionConfig config) {
        super(config);
        this.manager = manager;
        this.lockHolders = manager.getLockHolders();
    }

    synchronized void put(StaticBuffer treeKey, StaticBuffer value) throws BackendException {
        if (manager.isTransactional()) {
            buffer.put(treeKey, value);
        } else {
            send(Collections.singletonMap(treeKey, value), Collections.emptyMap());
        }
    }

    synchronized void delete(StaticBuffer treeKey) throws BackendException {
        if (manager.isTransactional()) {
            buffer.put(treeKey, null);
        } else {
            send(Collections.singletonMap(treeKey, null), Collections.emptyMap());
        }
    }

    /**
     * This transaction's buffered write of the tree key: an entry whose value is the put value, or null for a
     * delete; null if the key has no buffered write.
     */
    synchronized Map.Entry<StaticBuffer, StaticBuffer> bufferedWrite(StaticBuffer treeKey) {
        return buffer.containsKey(treeKey)
            ? new AbstractMap.SimpleImmutableEntry<>(treeKey, buffer.get(treeKey)) : null;
    }

    /**
     * A copy of this transaction's buffered writes of the tree keys {@code start <= key < end}, in tree order; null
     * values are deletes.
     */
    synchronized NavigableMap<StaticBuffer, StaticBuffer> bufferedWrites(StaticBuffer start, StaticBuffer end) {
        if (start.compareTo(end) >= 0) return Collections.emptyNavigableMap();
        return new TreeMap<>(buffer.subMap(start, true, end, false));
    }

    /**
     * Takes the lock of the key for this transaction, unless it holds it already, reads the key and records its
     * revision, which the commit requires.
     *
     * @throws PermanentLockingException if another transaction of this JVM holds the lock, or the key's value is not
     *                                   the expected one
     */
    synchronized void lock(AspenKeyValueStore store, StaticBuffer key, StaticBuffer expectedValue)
            throws BackendException {
        final StaticBuffer treeKey = store.treeKey(key);
        if (locks.containsKey(treeKey)) return;
        final AspenTx holder = lockHolders.putIfAbsent(treeKey, this);
        if (holder != null && holder != this) {
            //Fails at once like JanusGraph's other lockers on contention within a JVM
            throw new PermanentLockingException("Local lock contention: another transaction holds the lock of " + key
                + " (store=" + store.getName() + ")");
        }
        try {
            final Optional<ReadResult> read = manager.getTree().get(treeKey.as(StaticBuffer.ARRAY_FACTORY));
            final StaticBuffer actualValue = read.map(r -> (StaticBuffer) StaticArrayBuffer.of(r.value())).orElse(null);
            if (!Objects.equals(expectedValue, actualValue)) {
                throw new PermanentLockingException("Expected value mismatch for " + key + ": expected="
                    + expectedValue + " vs actual=" + actualValue + " (store=" + store.getName() + ")");
            }
            locks.put(treeKey, read.map(ReadResult::revision));
        } catch (BackendException | RuntimeException e) {
            lockHolders.remove(treeKey, this);
            throw e;
        }
    }

    /**
     * Sends the buffered writes and the lock checks to Aspen in one transaction, then releases the locks, whatever the
     * outcome. A lock whose key is not as recorded fails the commit with {@link PermanentLockingException}.
     */
    @Override
    public synchronized void commit() throws BackendException {
        super.commit();
        try {
            send(buffer, locks);
        } finally {
            buffer.clear();
            releaseLocks();
        }
    }

    @Override
    public synchronized void rollback() throws BackendException {
        super.rollback();
        buffer.clear();
        releaseLocks();
    }

    private void send(Map<StaticBuffer, StaticBuffer> writes, Map<StaticBuffer, Optional<UUID>> lockChecks)
            throws BackendException {
        if (writes.isEmpty() && lockChecks.isEmpty()) return;
        final List<Entry> puts = new ArrayList<>();
        final List<byte[]> deletes = new ArrayList<>();
        writes.forEach((key, value) -> {
            if (value == null) deletes.add(key.as(StaticBuffer.ARRAY_FACTORY));
            else puts.add(new Entry(key.as(StaticBuffer.ARRAY_FACTORY), value.as(StaticBuffer.ARRAY_FACTORY)));
        });
        final List<LockCheck> checks = new ArrayList<>(lockChecks.size());
        lockChecks.forEach((key, revision) -> checks.add(new LockCheck(key.as(StaticBuffer.ARRAY_FACTORY), revision)));
        final CommitStats stats = manager.getTree().commit(new CommitBatch(puts, deletes, checks),
            manager.getCommitAttempts());
        log.debug("Committed to graph {}: {}", manager.getGraphName(), stats);
    }

    //Once the outcome of the Aspen commit is known, so that the next holder of a lock reads it
    private void releaseLocks() {
        for (StaticBuffer key : locks.keySet()) {
            lockHolders.remove(key, this);
        }
        locks.clear();
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() + "@" + Integer.toHexString(hashCode());
    }
}
