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
 * contiguous in the tree and keep their order. Store names starting with {@value #RESERVED_PREFIX} are refused: the
 * graph's writer slot keys start so.
 */
public class AspenKeyValueStore implements OrderedKeyValueStore {

    private static final Logger log = LoggerFactory.getLogger(AspenKeyValueStore.class);

    /** The prefix of the tree keys of {@code GraphTree}'s writer slots, which no store name may start with */
    static final String RESERVED_PREFIX = "_aspen_pin";

    private final String name;
    private final AspenStoreManager manager;
    private final byte[] prefix;

    AspenKeyValueStore(String name, AspenStoreManager manager) {
        Preconditions.checkArgument(name.indexOf('\0') < 0, "Store name contains a NUL character: %s", name);
        Preconditions.checkArgument(!name.startsWith(RESERVED_PREFIX),
            "Store name %s starts with %s, which is reserved for the writer slot keys", name, RESERVED_PREFIX);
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

    /** The key's value as the transaction sees it: its own buffered write if it has one, else the committed value */
    @Override
    public StaticBuffer get(StaticBuffer key, StoreTransaction txh) throws BackendException {
        log.trace("db={}, op=get, tx={}", name, txh);
        final byte[] treeKey = treeKeyBytes(key);
        final Map.Entry<StaticBuffer, StaticBuffer> own = tx(txh).bufferedWrite(StaticArrayBuffer.of(treeKey));
        if (own != null) return own.getValue();
        final Optional<ReadResult> read = manager.getTree().get(treeKey);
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

    /**
     * The entries of the range as the transaction sees them: the committed entries, read lazily in pages, merged in
     * key order with the transaction's buffered writes of the range (a put adds or replaces an entry, a delete hides
     * one). The query's key filter and limit apply to the merged entries.
     */
    @Override
    public RecordIterator<KeyValueEntry> getSlice(KVQuery query, StoreTransaction txh) throws BackendException {
        log.trace("beginning db={}, op=getSlice, tx={}", name, txh);
        final KeySelector selector = query.getKeySelector();
        final int pageSize = query.hasLimit()
            ? Math.min(manager.getScanPageSize(), query.getLimit()) : manager.getScanPageSize();
        final byte[] start = treeKeyBytes(query.getStart());
        final byte[] end = treeKeyBytes(query.getEnd());
        final Iterator<Map.Entry<StaticBuffer, StaticBuffer>> own =
            tx(txh).bufferedWrites(StaticArrayBuffer.of(start), StaticArrayBuffer.of(end)).entrySet().iterator();
        final Iterator<Entry> committed = manager.getTree().scan(start, end, pageSize);

        return new RecordIterator<KeyValueEntry>() {
            private KeyValueEntry current;
            private Map.Entry<StaticBuffer, StaticBuffer> nextOwn;
            private StaticBuffer nextCommittedKey;
            private Entry nextCommitted;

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
                while (!selector.reachedLimit()) {
                    if (nextOwn == null && own.hasNext()) nextOwn = own.next();
                    if (nextCommitted == null && committed.hasNext()) {
                        nextCommitted = committed.next();
                        nextCommittedKey = StaticArrayBuffer.of(nextCommitted.key());
                    }
                    final StaticBuffer treeKey;
                    final StaticBuffer value;
                    if (nextOwn == null && nextCommitted == null) {
                        return null;
                    }
                    final int order = nextOwn == null ? 1
                        : nextCommitted == null ? -1 : nextOwn.getKey().compareTo(nextCommittedKey);
                    if (order <= 0) {
                        treeKey = nextOwn.getKey();
                        value = nextOwn.getValue();
                        nextOwn = null;
                        if (order == 0) nextCommitted = null;
                    } else {
                        treeKey = nextCommittedKey;
                        value = StaticArrayBuffer.of(nextCommitted.value());
                        nextCommitted = null;
                    }
                    if (value == null) continue; // a buffered delete
                    final StaticBuffer key = treeKey.subrange(prefix.length, treeKey.length() - prefix.length);
                    if (selector.include(key)) {
                        return new KeyValueEntry(key, value);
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
