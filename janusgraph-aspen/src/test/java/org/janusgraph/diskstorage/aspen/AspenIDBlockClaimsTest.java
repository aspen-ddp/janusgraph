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
import org.janusgraph.core.JanusGraph;
import org.janusgraph.core.JanusGraphFactory;
import org.janusgraph.diskstorage.BackendException;
import org.janusgraph.diskstorage.IDAuthority;
import org.janusgraph.diskstorage.IDBlock;
import org.janusgraph.graphdb.database.StandardJanusGraph;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The ID authority of a graph on Aspen claims its ID blocks one at a time, whatever their partitions and id namespaces
 * (the store has locking of its own and isn't distributed, as BerkeleyJE's). Claims asked for in parallel all
 * succeed, and no two blocks of a partition and namespace overlap.
 */
public class AspenIDBlockClaimsTest {

    private static final int CLAIMANTS = 8;
    private static final int PARTITIONS = 8;
    //The id namespaces of the graph's pools: normal, unmodifiable and partitioned vertices, relations and schema
    private static final int NAMESPACES = 5;
    private static final int ROUNDS = 3;
    private static final Duration TIMEOUT = Duration.ofSeconds(60);
    private static final String GRAPH = "id-claims-test";

    private JanusGraph graph;
    private ExecutorService claimants;

    @AfterEach
    public void tearDown() throws InterruptedException, BackendException {
        try {
            if (claimants != null) {
                claimants.shutdownNow();
                assertTrue(claimants.awaitTermination(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS), "a claim didn't end");
            }
        } finally {
            if (graph != null) {
                graph.close();
                //One graph for every run, emptied after it: no tree is left behind per run
                final AspenStoreManager manager = new AspenStoreManager(AspenStorageSetup.getAspenConfiguration(GRAPH));
                try {
                    manager.clearStorage();
                } finally {
                    manager.close();
                }
            }
        }
    }

    private static final class Claim {
        final int partition;
        final int namespace;
        final Future<IDBlock> block;

        Claim(int partition, int namespace, Future<IDBlock> block) {
            this.partition = partition;
            this.namespace = namespace;
            this.block = block;
        }
    }

    @Test
    public void claimsOfDifferentPartitionsAndNamespacesInParallelGetDisjointBlocks() throws Exception {
        graph = JanusGraphFactory.open(
            AspenStorageSetup.getAspenConfiguration(GRAPH).getConfiguration());
        final IDAuthority authority = ((StandardJanusGraph) graph).getBackend().getIDAuthority();
        claimants = Executors.newFixedThreadPool(CLAIMANTS);

        final List<Claim> claims = new ArrayList<>(ROUNDS * PARTITIONS * NAMESPACES);
        for (int round = 0; round < ROUNDS; round++) {
            for (int partition = 0; partition < PARTITIONS; partition++) {
                for (int namespace = 0; namespace < NAMESPACES; namespace++) {
                    final int claimPartition = partition;
                    final int claimNamespace = namespace;
                    claims.add(new Claim(partition, namespace,
                        claimants.submit(() -> authority.getIDBlock(claimPartition, claimNamespace, TIMEOUT))));
                }
            }
        }

        final Map<List<Integer>, List<long[]>> ranges = new HashMap<>();
        for (Claim claim : claims) {
            final IDBlock block = claim.block.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertTrue(block.numIds() > 0);
            ranges.computeIfAbsent(List.of(claim.partition, claim.namespace), k -> new ArrayList<>())
                .add(new long[]{block.getId(0), block.getId(block.numIds() - 1)});
        }
        ranges.forEach((partitionAndNamespace, blocks) -> {
            assertEquals(ROUNDS, blocks.size());
            blocks.sort(Comparator.comparingLong(range -> range[0]));
            for (int i = 1; i < blocks.size(); i++) {
                assertTrue(blocks.get(i - 1)[1] < blocks.get(i)[0], "overlapping blocks of (partition, namespace) "
                    + partitionAndNamespace + ": " + blocks.get(i - 1)[0] + ".." + blocks.get(i - 1)[1] + " and "
                    + blocks.get(i)[0] + ".." + blocks.get(i)[1]);
            }
        });
    }
}
