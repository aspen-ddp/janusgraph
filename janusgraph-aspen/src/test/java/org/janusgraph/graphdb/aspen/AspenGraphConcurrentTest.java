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
import org.janusgraph.diskstorage.configuration.WriteConfiguration;
import org.janusgraph.graphdb.JanusGraphConcurrentTest;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

public class AspenGraphConcurrentTest extends JanusGraphConcurrentTest {

    @Override
    public WriteConfiguration getConfiguration() {
        return AspenStorageSetup.getAspenGraphConfiguration();
    }

    @Override
    @Test
    @Disabled("Hours a repetition, and it repeats 10 times, on Aspen's ~4-5 ms reads (FINDINGS.md \"Limits hit\"): 4 " +
        "threads query 20,000 index entries 1,024 times over through one transaction whose index cache holds a " +
        "fraction of them, so nearly every query reads Aspen")
    public void testStandardIndexVertexPropertyReads() {
    }
}
