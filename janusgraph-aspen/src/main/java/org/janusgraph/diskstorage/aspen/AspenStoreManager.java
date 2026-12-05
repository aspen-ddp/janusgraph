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
import org.janusgraph.diskstorage.BaseTransactionConfig;
import org.janusgraph.diskstorage.PermanentBackendException;
import org.janusgraph.diskstorage.StaticBuffer;
import org.janusgraph.diskstorage.aspen.bridge.AspenClientProvider;
import org.janusgraph.diskstorage.aspen.bridge.GraphTree;
import org.janusgraph.diskstorage.common.AbstractStoreManager;
import org.janusgraph.diskstorage.configuration.ConfigNamespace;
import org.janusgraph.diskstorage.configuration.ConfigOption;
import org.janusgraph.diskstorage.configuration.Configuration;
import org.janusgraph.diskstorage.keycolumnvalue.KeyRange;
import org.janusgraph.diskstorage.keycolumnvalue.StandardStoreFeatures;
import org.janusgraph.diskstorage.keycolumnvalue.StoreFeatures;
import org.janusgraph.diskstorage.keycolumnvalue.StoreTransaction;
import org.janusgraph.diskstorage.keycolumnvalue.keyvalue.KVMutation;
import org.janusgraph.diskstorage.keycolumnvalue.keyvalue.KeyValueEntry;
import org.janusgraph.diskstorage.keycolumnvalue.keyvalue.OrderedKeyValueStoreManager;
import org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration;
import org.janusgraph.graphdb.configuration.PreInitializeConfigOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import static org.janusgraph.diskstorage.configuration.ConfigOption.disallowEmpty;

/**
 * A storage backend on Aspen. Each graph is one Aspen tree, found by graph name, which all the graph's stores share
 * (see {@link AspenKeyValueStore}). Transactions buffer their writes and commit them in one Aspen transaction (see
 * {@link AspenTx}).
 */
@PreInitializeConfigOptions
public class AspenStoreManager extends AbstractStoreManager implements OrderedKeyValueStoreManager {

    private static final Logger log = LoggerFactory.getLogger(AspenStoreManager.class);

    public static final ConfigNamespace ASPEN_NS =
            new ConfigNamespace(GraphDatabaseConfiguration.STORAGE_NS, "aspen", "Aspen storage backend options");

    public static final ConfigOption<String> GRAPH_NAME =
            new ConfigOption<>(ASPEN_NS, "graph-name",
            "The name of the graph in Aspen: graph instances using the same name share the same data. Only one " +
            "JanusGraph instance per graph name may write: the backend reports distributed(false), so instances " +
            "sharing a graph name (even in one JVM) can claim the same ID block; ID block claims are only safe " +
            "with distributed(true), which is untested",
            ConfigOption.Type.LOCAL, String.class, "janusgraph", disallowEmpty(String.class));

    public static final ConfigOption<String> CLIENT_PROVIDER =
            new ConfigOption<>(ASPEN_NS, "client-provider",
            "The class implementing org.janusgraph.diskstorage.aspen.bridge.AspenClientProvider which supplies the " +
            "Aspen client; it must have a public no-argument constructor",
            ConfigOption.Type.LOCAL, String.class);

    public static final ConfigOption<Integer> SCAN_PAGE_SIZE =
            new ConfigOption<>(ASPEN_NS, "scan-page-size",
            "The most entries a range scan reads from Aspen at a time",
            ConfigOption.Type.MASKABLE, 1000, ConfigOption.positiveInt());

    public static final ConfigOption<Integer> COMMIT_ATTEMPTS =
            new ConfigOption<>(ASPEN_NS, "commit-attempts",
            "The most Aspen transactions a commit tries when competing writes abort it, before it fails with a " +
            "temporary failure",
            ConfigOption.Type.MASKABLE, 10, ConfigOption.positiveInt());

    public static final ConfigOption<Duration> OPERATION_TIMEOUT =
            new ConfigOption<>(ASPEN_NS, "operation-timeout",
            "How long a single Aspen operation (a read, a scan page, a commit attempt) may take",
            ConfigOption.Type.MASKABLE, Duration.class, Duration.ofSeconds(60),
            d -> d != null && !d.isNegative() && !d.isZero());

    private final String graphName;
    private final GraphTree tree;
    private final int scanPageSize;
    private final int commitAttempts;
    private final StoreFeatures features;
    private final Map<String, AspenKeyValueStore> stores = new ConcurrentHashMap<>();
    private final AspenLocks locks;
    private boolean closed;

    public AspenStoreManager(Configuration configuration) throws BackendException {
        super(configuration);
        graphName = configuration.get(GRAPH_NAME);
        scanPageSize = configuration.get(SCAN_PAGE_SIZE);
        commitAttempts = configuration.get(COMMIT_ATTEMPTS);
        tree = GraphTree.open(provider(configuration), graphName, configuration.get(OPERATION_TIMEOUT));
        locks = AspenLocks.open(graphName);

        features = new StandardStoreFeatures.Builder()
                    .orderedScan(true)
                    .transactional(transactional)
                    .keyConsistent(GraphDatabaseConfiguration.buildGraphConfiguration())
                    .locking(true)
                    .keyOrdered(true)
                    .supportsInterruption(false)
                    .cellTTL(false)
                    // JanusGraph locks when it commits, and a lock checks the key's value then: the first of two
                    // transactions writing a locked key to commit wins, the other fails on its lock
                    .optimisticLocking(true)
                    .distributed(false)
                    .build();
    }

    private static AspenClientProvider provider(Configuration configuration) throws BackendException {
        if (!configuration.has(CLIENT_PROVIDER)) {
            throw new PermanentBackendException(
                "No Aspen client provider: set " + CLIENT_PROVIDER.toStringWithoutRoot());
        }
        final String className = configuration.get(CLIENT_PROVIDER);
        try {
            return (AspenClientProvider) Class.forName(className).getDeclaredConstructor().newInstance();
        } catch (ReflectiveOperationException | ClassCastException e) {
            throw new PermanentBackendException("Could not create the Aspen client provider " + className, e);
        }
    }

    @Override
    public StoreFeatures getFeatures() {
        return features;
    }

    @Override
    public List<KeyRange> getLocalKeyPartition() throws BackendException {
        throw new UnsupportedOperationException();
    }

    @Override
    public AspenTx beginTransaction(final BaseTransactionConfig txCfg) throws BackendException {
        return new AspenTx(this, txCfg);
    }

    @Override
    public AspenKeyValueStore openDatabase(String name) throws BackendException {
        Preconditions.checkNotNull(name);
        return stores.computeIfAbsent(name, n -> {
            log.debug("Opened database {}", n);
            return new AspenKeyValueStore(n, this);
        });
    }

    @Override
    public void mutateMany(Map<String, KVMutation> mutations, StoreTransaction txh) throws BackendException {
        for (Map.Entry<String, KVMutation> mutation : mutations.entrySet()) {
            AspenKeyValueStore store = openDatabase(mutation.getKey());
            KVMutation mutationValue = mutation.getValue();

            if (!mutationValue.hasAdditions() && !mutationValue.hasDeletions()) {
                log.debug("Empty mutation set for {}, doing nothing", mutation.getKey());
            } else {
                log.debug("Mutating {}", mutation.getKey());
            }

            if (mutationValue.hasAdditions()) {
                for (KeyValueEntry entry : mutationValue.getAdditions()) {
                    store.insert(entry.getKey(), entry.getValue(), txh, entry.getTtl());
                    log.trace("Insertion on {}: {}", mutation.getKey(), entry);
                }
            }
            if (mutationValue.hasDeletions()) {
                for (StaticBuffer del : mutationValue.getDeletions()) {
                    store.delete(del, txh);
                    log.trace("Deletion on {}: {}", mutation.getKey(), del);
                }
            }
        }
    }

    GraphTree getTree() {
        return tree;
    }

    String getGraphName() {
        return graphName;
    }

    boolean isTransactional() {
        return transactional;
    }

    int getScanPageSize() {
        return scanPageSize;
    }

    int getCommitAttempts() {
        return commitAttempts;
    }

    ConcurrentMap<StaticBuffer, AspenTx> getLockHolders() {
        return locks.holders();
    }

    void removeDatabase(AspenKeyValueStore store) {
        if (stores.remove(store.getName(), store)) {
            log.debug("Removed database {}", store.getName());
        }
    }

    @Override
    public synchronized void close() throws BackendException {
        if (closed) return;
        closed = true;
        stores.clear();
        locks.close();
    }

    /** Removes every entry of the graph. Meant for when nothing else writes the graph: it is not atomic. */
    @Override
    public void clearStorage() throws BackendException {
        tree.clear();
    }

    @Override
    public boolean exists() throws BackendException {
        return !tree.isEmpty();
    }

    @Override
    public String getName() {
        return getClass().getSimpleName() + ":" + graphName;
    }
}
