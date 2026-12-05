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

package org.janusgraph.diskstorage.aspen.bridge

import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.aspen.common.pool.PoolId

/** Supplies the Aspen client the backend runs on. */
trait AspenClientProvider:
  def client: AspenClient

  /** The pool the graph tree's host object and nodes are allocated from */
  def allocationPool: PoolId
