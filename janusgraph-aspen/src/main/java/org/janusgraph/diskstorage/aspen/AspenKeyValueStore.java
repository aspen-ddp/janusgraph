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

import com.google.common.base.Preconditions;
import org.janusgraph.diskstorage.BackendException;
import org.janusgraph.diskstorage.StaticBuffer;
import org.janusgraph.diskstorage.aspen.bridge.Entry;
import org.janusgraph.diskstorage.aspen.bridge.ReadResult;
import org.janusgraph.diskstorage.keycolumnvalue.StoreTransaction;
import org.janusgraph.diskstorage.keycolumnvalue.keyvalue.KVQuery;
import org.janusgraph.diskstorage.keycolumnvalue.keyvalue.KeySelector;
import org.janusgraph.diskstorage.keycolumnvalue.keyvalue.KeyValueEntry;
import org.janusgraph.diskstorage.keycolumnvalue.keyvalue.OrderedKeyValueStore;
import org.janusgraph.diskstorage.util.RecordIterator;
import org.janusgraph.diskstorage.util.StaticArrayBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;

/**
 * A named store of an Aspen graph. All the stores of a graph share its tree: a store's keys are its name in UTF-8, a
 * {@code 0x00} byte, then the key within the store. Store names contain no {@code 0x00}, so each store's keys are
 * contiguous in the tree and keep their order.
 */
public class AspenKeyValueStore implements OrderedKeyValueStore {

    private static final Logger log = LoggerFactory.getLogger(AspenKeyValueStore.class);

    private final String name;
    private final AspenStoreManager manager;
    private final byte[] prefix;

    AspenKeyValueStore(String name, AspenStoreManager manager) {
        Preconditions.checkArgument(name.indexOf('\0') < 0, "Store name contains a NUL character: %s", name);
        this.name = name;
        this.manager = manager;
        final byte[] nameBytes = name.getBytes(StandardCharsets.UTF_8);
        this.prefix = Arrays.copyOf(nameBytes, nameBytes.length + 1);
    }

    @Override
    public String getName() {
        return name;
    }

    /** The tree key of a key of this store */
    StaticBuffer treeKey(StaticBuffer key) {
        return StaticArrayBuffer.of(treeKeyBytes(key));
    }

    private byte[] treeKeyBytes(StaticBuffer key) {
        final byte[] treeKey = Arrays.copyOf(prefix, prefix.length + key.length());
        for (int i = 0; i < key.length(); i++) {
            treeKey[prefix.length + i] = key.getByte(i);
        }
        return treeKey;
    }

    private static AspenTx tx(StoreTransaction txh) {
        Preconditions.checkArgument(txh != null);
        return (AspenTx) txh;
    }

    @Override
    public void close() throws BackendException {
        manager.removeDatabase(this);
    }

    /** The committed value of the key: a transaction does not see its own buffered writes */
    @Override
    public StaticBuffer get(StaticBuffer key, StoreTransaction txh) throws BackendException {
        log.trace("db={}, op=get, tx={}", name, txh);
        final Optional<ReadResult> read = manager.getTree().get(treeKeyBytes(key));
        return read.map(r -> (StaticBuffer) StaticArrayBuffer.of(r.value())).orElse(null);
    }

    @Override
    public boolean containsKey(StaticBuffer key, StoreTransaction txh) throws BackendException {
        return get(key, txh) != null;
    }

    /**
     * Takes the lock of the key for the transaction until the outcome of its commit is known, or it rolls back. The
     * lock fails at once if another transaction of this JVM holds it, whichever store manager opened the graph. The
     * key is read now and must have the expected value; its revision as read is required at commit, in the same Aspen
     * transaction as the writes.
     * <p>
     * Without transactions ({@code storage.transactions=false}), nothing is locked.
     *
     * @throws org.janusgraph.diskstorage.locking.PermanentLockingException if another transaction holds the lock,
     *         or the key has another value
     */
    @Override
    public void acquireLock(StaticBuffer key, StaticBuffer expectedValue, StoreTransaction txh)
            throws BackendException {
        if (!manager.isTransactional()) {
            log.warn("Attempt to acquire lock with transactions disabled");
            return;
        }
        log.trace("db={}, op=acquireLock, tx={}", name, txh);
        tx(txh).lock(this, key, expectedValue);
    }

    /** The committed entries of the range, as {@link #get} sees them, read lazily in pages */
    @Override
    public RecordIterator<KeyValueEntry> getSlice(KVQuery query, StoreTransaction txh) throws BackendException {
        log.trace("beginning db={}, op=getSlice, tx={}", name, txh);
        final KeySelector selector = query.getKeySelector();
        final int pageSize = query.hasLimit()
            ? Math.min(manager.getScanPageSize(), query.getLimit()) : manager.getScanPageSize();
        final Iterator<Entry> entries =
            manager.getTree().scan(treeKeyBytes(query.getStart()), treeKeyBytes(query.getEnd()), pageSize);

        return new RecordIterator<KeyValueEntry>() {
            private KeyValueEntry current;

            @Override
            public boolean hasNext() {
                if (current == null) {
                    current = getNextEntry();
                }
                return current != null;
            }

            @Override
            public KeyValueEntry next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                KeyValueEntry next = current;
                current = null;
                return next;
            }

            private KeyValueEntry getNextEntry() {
                while (!selector.reachedLimit() && entries.hasNext()) {
                    final Entry entry = entries.next();
                    final StaticBuffer key = new StaticArrayBuffer(entry.key(), prefix.length, entry.key().length);
                    if (selector.include(key)) {
                        return new KeyValueEntry(key, StaticArrayBuffer.of(entry.value()));
                    }
                }
                return null;
            }

            @Override
            public void close() {
            }

            @Override
            public void remove() {
                throw new UnsupportedOperationException();
            }
        };
    }

    @Override
    public Map<KVQuery, RecordIterator<KeyValueEntry>> getSlices(List<KVQuery> queries, StoreTransaction txh)
            throws BackendException {
        throw new UnsupportedOperationException();
    }

    /** Buffers the put in the transaction. Cells do not expire: {@code ttl} is ignored. */
    @Override
    public void insert(StaticBuffer key, StaticBuffer value, StoreTransaction txh, Integer ttl)
            throws BackendException {
        log.trace("db={}, op=insert, tx={}", name, txh);
        tx(txh).put(treeKey(key), value);
    }

    @Override
    public void delete(StaticBuffer key, StoreTransaction txh) throws BackendException {
        log.trace("db={}, op=delete, tx={}", name, txh);
        tx(txh).delete(treeKey(key));
    }
}
