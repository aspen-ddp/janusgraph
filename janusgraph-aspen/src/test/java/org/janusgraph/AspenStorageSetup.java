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

package org.janusgraph;

import org.janusgraph.diskstorage.aspen.AspenStoreManager;
import org.janusgraph.diskstorage.configuration.ModifiableConfiguration;
import org.janusgraph.diskstorage.configuration.WriteConfiguration;

import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.DROP_ON_CLEAR;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.STORAGE_BACKEND;
import static org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.buildGraphConfiguration;

/**
 * Configurations for graphs on the in-process Aspen every test of this JVM shares.
 */
public class AspenStorageSetup extends StorageSetup {

    public static final String PROVIDER = "org.janusgraph.diskstorage.aspen.InProcessAspenProvider";

    public static ModifiableConfiguration getAspenConfiguration(String graphName) {
        return buildGraphConfiguration()
                .set(STORAGE_BACKEND, "aspen")
                .set(AspenStoreManager.GRAPH_NAME, graphName)
                .set(AspenStoreManager.CLIENT_PROVIDER, PROVIDER)
                .set(DROP_ON_CLEAR, false);
    }

    public static ModifiableConfiguration getAspenConfiguration() {
        return getAspenConfiguration("janusgraph-test");
    }

    public static WriteConfiguration getAspenGraphConfiguration() {
        return getAspenConfiguration().getConfiguration();
    }
}
