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
import org.janusgraph.diskstorage.IDAuthorityTest;
import org.janusgraph.diskstorage.keycolumnvalue.KeyColumnValueStoreManager;
import org.janusgraph.diskstorage.keycolumnvalue.keyvalue.OrderedKeyValueStoreManagerAdapter;

/**
 * The ID authority tests on Aspen. Every manager opens the same graph, so the authorities claim against each other's
 * claims through Aspen. The backend reports {@code distributed(false)}, so {@code testMultiIDAcquisition} returns at
 * once without claiming (as on every local store), and claims skip the wait that protects concurrent instances
 * (FINDINGS.md, "Behaviour gaps").
 */
public class AspenIDAuthorityTest extends IDAuthorityTest {

    @Override
    public KeyColumnValueStoreManager openStorageManager() throws BackendException {
        return new OrderedKeyValueStoreManagerAdapter(
            new AspenStoreManager(AspenStorageSetup.getAspenConfiguration("id-authority-test")));
    }
}
