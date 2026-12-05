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

import org.janusgraph.diskstorage.StaticBuffer;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * The transactions which hold the locks of the keys of an Aspen graph. A transaction takes a lock in
 * {@link AspenKeyValueStore#acquireLock} and holds it until the outcome of its commit is known, or it rolls back.
 * <p>
 * All the store managers of a JVM which open the same graph share these locks: they are kept by graph name while a
 * store manager has the graph open. They keep transactions of this JVM from taking a lock another holds; across
 * processes, the revision checks of the Aspen commit decide (see {@link AspenTx#commit()}). Keys are full tree keys:
 * the store's prefix and the key within the store.
 */
final class AspenLocks {

    private static final Map<String, AspenLocks> OPEN = new HashMap<>();

    private final String graphName;
    private final ConcurrentMap<StaticBuffer, AspenTx> holders = new ConcurrentHashMap<>();
    private int managers;

    private AspenLocks(String graphName) {
        this.graphName = graphName;
    }

    /**
     * Returns the locks of the graph of the given name, for a store manager which opened it; the manager calls
     * {@link #close()} when it closes.
     */
    static AspenLocks open(String graphName) {
        synchronized (OPEN) {
            final AspenLocks locks = OPEN.computeIfAbsent(graphName, AspenLocks::new);
            locks.managers++;
            return locks;
        }
    }

    void close() {
        synchronized (OPEN) {
            if (--managers == 0) {
                OPEN.remove(graphName);
            }
        }
    }

    /**
     * The transactions which hold the locks of the graph's tree keys.
     */
    ConcurrentMap<StaticBuffer, AspenTx> holders() {
        return holders;
    }
}
