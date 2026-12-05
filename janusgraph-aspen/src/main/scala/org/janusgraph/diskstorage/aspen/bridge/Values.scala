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

import java.util.UUID

// Revisions are Aspen ObjectRevisions as their UUIDs (ObjectRevision.lastUpdateTxUUID): ObjectRevision is a Scala value
// class, which Java would see as a UUID in some places and boxed in others.

/** A value read from the graph tree, with the revision of its key */
final class ReadResult(val value: Array[Byte], val revision: UUID)

/** A key and the value to put under it */
final class Entry(val key: Array[Byte], val value: Array[Byte])

/** A key whose state, as read when the lock was taken, a commit requires: held at `revision`, or absent when empty */
final class LockCheck(val key: Array[Byte], val revision: java.util.Optional[UUID])

/** What one commit writes and checks, in one Aspen transaction */
final class CommitBatch(val puts: java.util.List[Entry],
                        val deletes: java.util.List[Array[Byte]],
                        val locks: java.util.List[LockCheck])

/** What a commit did: entries written (puts and deletes), locks checked, graph-commit transactions tried, and how long
  * it took. `attempts` does not count the transactions that create a writer slot when a commit first borrows it, or
  * finds it gone after a `clear`.
  */
final class CommitStats(val entries: Int, val locks: Int, val attempts: Int, val millis: Long):
  override def toString: String = s"entries=$entries locks=$locks attempts=$attempts millis=$millis"
