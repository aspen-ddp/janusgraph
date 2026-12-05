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

package org.janusgraph.diskstorage.aspen

import io.github.aspen_ddp.aspen.TestNetwork
import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.server.host.StoreThreadPool
import org.janusgraph.diskstorage.aspen.bridge.AspenClientProvider

import java.util.concurrent.{Executors, ThreadFactory}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.ExecutionContext

/** One in-process Aspen per JVM: a TestNetwork whose host runs its stores on threads of its own (as
  * ThreadedHostSuite's does), so blocking callers need not drive it. Its client records its own transactions' outcomes,
  * so a read straight after a commit sees it. Never shut down (Aspen is crash-only); its threads end with the JVM.
  */
object InProcessAspenProvider:
  private lazy val network: TestNetwork =
    // Aspen logs every object read at INFO, through scribe rather than SLF4J
    scribe.Logger.root.clearHandlers().withHandler(minimumLevel = Some(scribe.Level.Warn)).replace()
    val threads = new AtomicInteger()
    val factory: ThreadFactory = r =>
      val t = new Thread(r, s"aspen-in-process-${threads.incrementAndGet()}")
      t.setDaemon(true)
      t
    val ec = ExecutionContext.fromExecutorService(Executors.newFixedThreadPool(8, factory))
    new TestNetwork(ec,
      threading = _ => new StoreThreadPool(maxThreads = 3),
      hostOptions = TestNetwork.HostOptions(clientStatusCache = true))

class InProcessAspenProvider extends AspenClientProvider:
  def client: AspenClient = InProcessAspenProvider.network.client
  def allocationPool: PoolId = Radicle.poolId
