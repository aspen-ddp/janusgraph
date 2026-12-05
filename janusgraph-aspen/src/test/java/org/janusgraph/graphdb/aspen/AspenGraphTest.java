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

package org.janusgraph.graphdb.aspen;

import org.janusgraph.AspenStorageSetup;
import org.janusgraph.core.JanusGraph;
import org.janusgraph.core.JanusGraphException;
import org.janusgraph.core.JanusGraphFactory;
import org.janusgraph.core.JanusGraphTransaction;
import org.janusgraph.diskstorage.configuration.WriteConfiguration;
import org.janusgraph.graphdb.JanusGraphTest;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.ALLOW_CUSTOM_VERTEX_ID_TYPES;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.ALLOW_SETTING_VERTEX_ID;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class AspenGraphTest extends JanusGraphTest {

    @Override
    public WriteConfiguration getConfiguration() {
        return AspenStorageSetup.getAspenGraphConfiguration();
    }

    /**
     * Graph instances of this JVM which open the same Aspen graph share the locks of its keys (and the commit checks
     * the revisions the locks recorded).
     */
    @Test
    public void testGraphInstancesOfOneAspenGraphShareTheLocksOfItsKeys() throws Exception {
        makeLockedUniqueName();
        final JanusGraph other = JanusGraphFactory.open(config.copy());
        try {
            //A transaction of one instance fails to commit a value which a transaction of the other committed
            final JanusGraphTransaction late = other.newTransaction();
            late.addVertex("name", "first");
            tx.addVertex("name", "first");
            newTx();
            final JanusGraphException failure = assertThrows(JanusGraphException.class, late::commit);
            assertTrue(isLockingFailure(failure), failure::toString);

            //Of the transactions of both instances which commit the same value at once, one adds it
            assertEquals(1, addVerticesAtOnce(Arrays.asList(graph, other), 8, "same"));
            newTx();
            assertEquals(1, verticesNamed(tx, "same").size());
        } finally {
            other.close();
        }
    }

    @Test
    public void testCannotUseCustomStringId() {
        JanusGraphException ex = assertThrows(JanusGraphException.class,
            () -> clopen(option(ALLOW_SETTING_VERTEX_ID), true, option(ALLOW_CUSTOM_VERTEX_ID_TYPES), true));
        assertEquals("allow-custom-vid-types is not supported for OrderedKeyValueStore", ex.getMessage());
    }
}
