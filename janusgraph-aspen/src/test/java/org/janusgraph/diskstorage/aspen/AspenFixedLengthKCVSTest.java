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

import com.google.common.collect.ImmutableMap;
import org.janusgraph.AspenStorageSetup;
import org.janusgraph.diskstorage.BackendException;
import org.janusgraph.diskstorage.KeyColumnValueStoreTest;
import org.janusgraph.diskstorage.keycolumnvalue.KeyColumnValueStoreManager;
import org.janusgraph.diskstorage.keycolumnvalue.keyvalue.OrderedKeyValueStoreManagerAdapter;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

public class AspenFixedLengthKCVSTest extends KeyColumnValueStoreTest {

    @Override
    public KeyColumnValueStoreManager openStorageManager() throws BackendException {
        AspenStoreManager sm = new AspenStoreManager(AspenStorageSetup.getAspenConfiguration("kcvs-fixed-test"));
        return new OrderedKeyValueStoreManagerAdapter(sm, ImmutableMap.of(storeName, 8));
    }

    /**
     * Not run: its 64 threads share the test's one transaction field, and each one's checkSlice rolls back and
     * replaces the transaction, so a delete another thread has just buffered in it is lost before that thread commits
     * (seen: a column the thread had deleted read back). This backend buffers writes until commit, as BerkeleyJE does,
     * whose suites stub the test out.
     */
    @Override
    @Test
    @Disabled("Its threads share one transaction, which each one's checkSlice rolls back: a write another thread "
        + "has buffered in it is lost, on a backend which buffers writes until commit")
    public void testConcurrentGetSliceAndMutate() {
    }
}
