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

import io.github.aspen_ddp.aspen.client.{AspenClient, Transaction, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, KeyNotAbsent, KeyNotAtRevision, SinglePoolNodeAllocator, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyAlreadyExists, KeyValueObjectPointer, ObjectRevision, Value}
import org.janusgraph.core.JanusGraphException
import org.janusgraph.diskstorage.{BackendException, PermanentBackendException, TemporaryBackendException}
import org.janusgraph.diskstorage.locking.PermanentLockingException

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import java.util.concurrent.{ConcurrentLinkedQueue, ThreadLocalRandom, TimeoutException}
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration.{FiniteDuration, NANOSECONDS}
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.jdk.OptionConverters.*
import scala.util.control.NonFatal

object GraphTree:
  /** The key of the tree's root in its host object */
  private val TreeKey = Key(Array[Byte](0))

  /** Tree node size. A get reads its whole tier-0 node, so it costs time in proportion to the node's size: with
    * Aspen's default (1 MiB) a get of a 5,000-entry node took ~22 ms in process, with 64 KiB ~4 ms (FINDINGS.md)
    */
  private val NodeSize = 64 * 1024

  /** Writer slot keys: this prefix, a 16-byte GraphTree instance UUID, a 4-byte big-endian slot index */
  private val SlotPrefix: Array[Byte] = "_aspen_pin".getBytes(UTF_8) :+ 0.toByte

  /** The least key above every writer slot key */
  private val SlotPrefixEnd: Array[Byte] = "_aspen_pin".getBytes(UTF_8) :+ 1.toByte

  /** The registry id of the host object of graph `graphName`'s tree */
  def registrationId(graphName: String): UUID =
    UUID.nameUUIDFromBytes(("janusgraph-aspen:" + graphName).getBytes(UTF_8))

  /** Opens graph `graphName`'s tree, creating it if it does not exist. Concurrent opens of a new graph, in this
    * process or others, agree on one tree: each step that loses a race reads what the winner made and goes on from
    * there.
    */
  @throws[BackendException]
  def open(provider: AspenClientProvider, graphName: String, timeout: java.time.Duration): GraphTree =
    val client = provider.client
    val limit = FiniteDuration(timeout.toNanos, NANOSECONDS)
    def await[T](f: Future[T]): T = Await.result(f, limit)
    given ExecutionContext = client.clientContext
    val id = registrationId(graphName)

    def registeredHost(): Option[KeyValueObjectPointer] =
      try Some(await(client.getRegisteredKeyValueObject(id)))
      catch case _: NoSuchElementException => None

    def hasRoot(host: KeyValueObjectPointer): Boolean =
      await(client.read(host)).contents.contains(TreeKey)

    // Transaction A: the host object, allocated and registered together. The registry insert pins it.
    def registerHost(): KeyValueObjectPointer =
      given tx: Transaction = client.newTransaction()
      await(for
        pool <- client.getStoragePool(provider.allocationPool)
        host <- pool.allocator.allocateKeyValueObject()
        _ <- client.prepareRegisterObject(id, host)
        _ <- tx.commit()
      yield host)

    // Transaction B: the tree's root in the host object. Its DoesNotExist on the root key is no pin, but a replay
    // finds the root it wrote and fails, so it is harmless.
    def createTree(host: KeyValueObjectPointer): Unit =
      given tx: Transaction = client.newTransaction()
      tx.replaySafe(s"janusgraph-aspen: creates graph $graphName's tree root only while the root key is absent")
      await(for
        _ <- KVObjectRootManager.createNewTree(client, host, TreeKey, ByteArrayKeyOrdering,
          new SinglePoolNodeAllocator(client, provider.allocationPool, NodeSize), Map())
        _ <- tx.commit()
      yield ())

    // Each step that fails reads again: a lost race finds the winner's work. A collision can abort every transaction
    // involved, so an abort with nothing made is tried again.
    def ensureHost(n: Int): KeyValueObjectPointer =
      registeredHost().getOrElse:
        try registerHost()
        catch case NonFatal(e) =>
          registeredHost().getOrElse:
            e match
              case _: TransactionAborted if n < OpenAttempts =>
                backOff(n)
                ensureHost(n + 1)
              case _ => throw e

    def ensureTree(host: KeyValueObjectPointer, n: Int): Unit =
      if !hasRoot(host) then
        try createTree(host)
        catch case NonFatal(e) =>
          if !hasRoot(host) then
            e match
              case _: TransactionAborted if n < OpenAttempts =>
                backOff(n)
                ensureTree(host, n + 1)
              case _ => throw e

    translated(s"Opening graph $graphName"):
      val host = ensureHost(1)
      ensureTree(host, 1)
      new GraphTree(client, new KVObjectRootManager(client, TreeKey, host), limit)

  /** Waits before attempt `n + 1` of a commit or open step aborted by a competing write: a random time of 1 to
    * 4 * 2^n ms, at most 1,024 ms (from n = 8 on). Writers that collided and retried at once would mostly collide
    * again (in Aspen a collision can abort every transaction involved), so with many writers on one key they could
    * use up their attempts.
    */
  private def backOff(n: Int): Unit =
    Thread.sleep(ThreadLocalRandom.current().nextLong(4L << math.min(n, 8)) + 1)

  /** Transactions an open step tries before it gives up */
  private val OpenAttempts = 10

  /** Runs `body`, turning its failures into JanusGraph's: a timeout is temporary, anything else permanent. An
    * interrupt keeps the thread's interrupt flag set.
    */
  private def translated[T](what: String)(body: => T): T =
    try body
    catch
      case e: BackendException => throw e
      case e: TimeoutException => throw new TemporaryBackendException(s"$what timed out", e)
      case e: InterruptedException =>
        Thread.currentThread().interrupt()
        throw new PermanentBackendException(s"$what was interrupted", e)
      case NonFatal(e) => throw new PermanentBackendException(s"$what failed: $e", e)

/** One graph's tree: a KeyValue-object TKVL ordered as unsigned byte arrays. Blocking; safe to share between threads.
  *
  * Every commit is pinned (Aspen's pin rule) by a writer slot: a key of this instance's own, written in the commit's
  * batch at the revision it was last seen at. A put of a key the tree does not hold carries only `DoesNotExist`, which
  * a later delete makes true again, so a batch of new keys would otherwise have no pin and could be replayed. A
  * commit borrows a slot no other in-flight commit holds, so slot writes never collide (requirements are per key).
  */
final class GraphTree private (client: AspenClient, root: KVObjectRootManager, timeout: FiniteDuration):
  import GraphTree.{SlotPrefix, SlotPrefixEnd, backOff, translated}

  private given ExecutionContext = client.clientContext

  private def await[T](f: Future[T]): T = Await.result(f, timeout)

  /** Test hook: given each commit attempt's prepare future (stage "prepare") and then its commit future (stage
    * "commit"), returns the future the attempt awaits in its place. The identity unless a test sets it.
    */
  @volatile private var awaitHook: java.util.function.BiFunction[String, Future[?], Future[?]] = (_, f) => f

  /** Sets the test hook of each commit attempt's awaits (see `awaitHook`); for tests only */
  private[bridge] def setAwaitHook(hook: java.util.function.BiFunction[String, Future[?], Future[?]]): Unit =
    awaitHook = hook

  /** A writer slot. `revision` is the slot key's revision as last known; None when it must be read again (or the key
    * created). Held by one commit at a time.
    */
  private final class Slot(val key: Key):
    var revision: Option[ObjectRevision] = None
    var counter: Long = 0

  private val owner: UUID = UUID.randomUUID()
  private val nextSlot = new AtomicInteger()
  private val freeSlots = new ConcurrentLinkedQueue[Slot]()

  private def newSlotKey(): Key =
    Key(ByteBuffer.allocate(SlotPrefix.length + 20).put(SlotPrefix)
      .putLong(owner.getMostSignificantBits).putLong(owner.getLeastSignificantBits)
      .putInt(nextSlot.getAndIncrement()).array())

  private def counterValue(n: Long): Value = Value(ByteBuffer.allocate(8).putLong(n).array())

  /** Learns the slot's revision, creating its key if the tree does not hold it. The create is a `MustNotExist` put
    * alone, so it has no pin; a replay of it finds the key and fails, which is harmless. A failed create is retried
    * (a racing first write to an empty tree aborts it) unless the key turns out to be there.
    */
  private def establish(slot: Slot, maxAttempts: Int): Unit =
    def read(): Option[ObjectRevision] = await(root.getTree().flatMap(_.get(slot.key))).map(_.revision)

    def create(n: Int): ObjectRevision =
      given tx: Transaction = client.newTransaction()
      tx.replaySafe("creates an unused writer pin slot")
      val insert = TKVLInsert(slot.key, counterValue(slot.counter), requireDoesNotExist = true)
      try
        await(root.getTree().flatMap(_.prepareUpdates(List(insert), Nil)).flatMap(_ => tx.commit()))
        ObjectRevision(tx.id)
      catch case NonFatal(e) =>
        read() match
          case Some(rev) => rev
          case None => if n < maxAttempts then create(n + 1) else throw e

    slot.revision = Some(read().getOrElse(create(1)))

  private def borrowSlot(): Slot =
    val free = freeSlots.poll()
    if free != null then free else new Slot(newSlotKey())

  /** The value held under `key` and the key's revision, or empty if the tree does not hold it */
  @throws[BackendException]
  def get(key: Array[Byte]): java.util.Optional[ReadResult] =
    translated("Reading a key"):
      await(root.getTree().flatMap(_.get(Key(key)))) match
        case Some(vs) => java.util.Optional.of(new ReadResult(vs.value.bytes, vs.revision.lastUpdateTxUUID))
        case None => java.util.Optional.empty()

  /** Writes the batch's puts and deletes in one Aspen transaction, pinned by a writer slot, requiring every lock's
    * key to be as the lock recorded it. A lock joins the batch's op on its key (design doc "Locking"): a put of a key
    * locked as held is made at the recorded revision, of one locked as absent only while it is absent; a delete of a
    * key locked as held is made at the recorded revision, and the delete of one locked as absent is dropped for a
    * requirement that it is still absent; a locked key the batch does not write is required at its revision, or
    * absent.
    *
    * A lock found not as recorded fails the commit with `PermanentLockingException`. A transaction aborted at commit
    * by a competing write is tried again (after a random back-off) if every lock key still reads as recorded, and a
    * writer slot found at another revision than expected (a split moved it, or a `clear` removed it) is read again,
    * or made again, and the commit tried again: up to `maxAttempts` transactions in all, then the commit fails with
    * `TemporaryBackendException`, which the caller may retry (JanusGraph does not retry a commit itself). A
    * transaction whose outcome cannot be learned fails with `PermanentBackendException` ("outcome is unknown"): Aspen
    * reports `TransactionOutcomeUnknown`, or the wait for the commit's outcome, once the transaction was sent, timed
    * out or was interrupted (it may still commit). A timeout while the transaction is still being prepared fails with
    * `TemporaryBackendException`: nothing was sent. Any other failure is a `PermanentBackendException`. A failed
    * commit writes nothing, unless its outcome is unknown. An empty batch commits nothing.
    */
  @throws[BackendException]
  def commit(batch: CommitBatch, maxAttempts: Int): CommitStats =
    val started = System.nanoTime()
    val puts = batch.puts.asScala.toList.map(e => Key(e.key) -> Value(e.value))
    val deletes = batch.deletes.asScala.toList.map(Key(_))
    val locks = batch.locks.asScala.toList.map(l => Key(l.key) -> l.revision.toScala.map(new ObjectRevision(_)))
    val locked = locks.toMap
    val putKeys = puts.map(_._1).toSet
    val deleteKeys = deletes.toSet

    val inserts = puts.map: (k, v) =>
      locked.get(k) match
        case None => TKVLInsert(k, v)
        case Some(Some(rev)) => TKVLInsert(k, v, requiredRevision = Some(rev))
        case Some(None) => TKVLInsert(k, v, requireDoesNotExist = true)
    val plainDeletes = deletes.filterNot(locked.contains)
    val deletesAtRevision = deletes.flatMap(k => locked.get(k).flatten.map(k -> _))
    val requireAtRevision = locks.collect { case (k, Some(rev)) if !putKeys(k) && !deleteKeys(k) => k -> rev }
    val requireAbsent = locks.collect { case (k, None) if !putKeys(k) => k }

    def lockFailure(key: Key, cause: Throwable) =
      new PermanentLockingException(s"Locked key $key is no longer as the lock read it", cause)

    // The first lock key that no longer reads as recorded
    def changedLock(): Option[Key] =
      val reads = Future.traverse(locks): (k, rev) =>
        root.getTree().flatMap(_.get(k)).map(vs => Option.when(vs.map(_.revision) != rev)(k))
      await(reads).flatten.headOption

    def outcomeUnknown(cause: Throwable) =
      new PermanentBackendException("The outcome of the commit is unknown: it may or may not be written", cause)

    // Once the transaction is sent, a wait for its outcome that ends early leaves the outcome unknown
    def awaitCommit(tx: Transaction): Unit =
      try await(awaitHook.apply("commit", tx.commit()))
      catch
        case e: TimeoutException => throw outcomeUnknown(e)
        case e: InterruptedException =>
          Thread.currentThread().interrupt()
          throw outcomeUnknown(e)

    def attempt(slot: Slot, n: Int): Int =
      if slot.revision.isEmpty then establish(slot, maxAttempts)
      val tx = client.newTransaction()
      val pin = TKVLInsert(slot.key, counterValue(slot.counter + 1), requiredRevision = slot.revision)
      // Committed only once prepared within the timeout: a prepare that times out is never sent
      val prepared = root.getTree().flatMap: tree =>
        tree.prepareUpdates(pin :: inserts, plainDeletes, deletesAtRevision, requireAtRevision, requireAbsent)(using tx)
      try
        await(awaitHook.apply("prepare", prepared))
        awaitCommit(tx)
        slot.revision = Some(ObjectRevision(tx.id))
        slot.counter += 1
        n
      catch
        case e: Throwable =>
          slot.revision = None
          def again(backOffFirst: Boolean): Int =
            if n >= maxAttempts then
              throw new TemporaryBackendException(s"Commit not done after $n attempts, the last failing with $e", e)
            if backOffFirst then backOff(n)
            attempt(slot, n + 1)
          e match
            case _: TransactionAborted =>
              changedLock() match
                case Some(k) => throw lockFailure(k, e)
                case None => again(backOffFirst = true)
            case _: TransactionOutcomeUnknown => throw outcomeUnknown(e)
            case _: BackendException => throw e // the outcome is unknown (awaitCommit)
            case _ =>
              val key = e match
                case KeyNotAtRevision(k, _) => Some(k)
                case KeyNotAbsent(k) => Some(k)
                case ke: KeyAlreadyExists => Some(ke.key)
                case _ => None
              key match
                case Some(k) if k == slot.key => again(backOffFirst = false)
                case Some(k) if locked.contains(k) => throw lockFailure(k, e)
                case _ => throw e

    val entries = puts.size + deletes.size
    translated(s"Committing $entries entries and ${locks.size} locks"):
      val attempts =
        if entries == 0 && locks.isEmpty then 0
        else
          val slot = borrowSlot()
          try attempt(slot, 1)
          finally freeSlots.add(slot)
      new CommitStats(entries, locks.size, attempts, (System.nanoTime() - started) / 1000000)

  /** Removes every entry of the tree, writer slots included, leaving it empty and usable. Meant for when nothing else
    * writes the graph: it deletes node by node, not atomically. Other `GraphTree` instances of the graph go on
    * working: a commit finding its writer slot gone makes it again.
    */
  @throws[BackendException]
  def clear(): Unit =
    translated("Clearing the graph"):
      await(root.getTree().flatMap(_.deleteTree(None)))

  /** True if the tree holds no graph data. Writer slots, under their own prefix, are not graph data. */
  @throws[BackendException]
  def isEmpty: Boolean =
    def firstKeyFrom(from: Key): Option[Key] =
      var first: Option[Key] = None
      await(root.getTree().flatMap: tree =>
        tree.foreachFrom(from,
          (_, k, _) =>
            if first.isEmpty then first = Some(k)
            Future.unit,
          () => first.isDefined))
      first

    translated("Checking whether the graph is empty"):
      firstKeyFrom(Key.AbsoluteMinimum) match
        case None => true
        case Some(k) if !k.bytes.startsWith(SlotPrefix) => false
        case Some(_) => firstKeyFrom(Key(SlotPrefixEnd)).isEmpty

  /** The entries with `start <= key < endExclusive`, in ascending unsigned-byte order, read lazily in pages of at most
    * `pageSize` entries (never fewer than one). Each page is a fresh walk from the page's first key, so the scan
    * sees the tree as it is when each page is read: entries committed meanwhile may or may not show up, but keys come
    * strictly ascending without repeats. A page failing to read throws a `JanusGraphException` from `hasNext`/`next`.
    */
  @throws[BackendException]
  def scan(start: Array[Byte], endExclusive: Array[Byte], pageSize: Int): java.util.Iterator[Entry] =
    val limit = math.max(pageSize, 1)
    val end = Key(endExclusive)

    def readPage(from: Array[Byte]): ArrayBuffer[Entry] =
      val page = new ArrayBuffer[Entry](limit)
      var pastEnd = false
      translated("Scanning a range"):
        await(root.getTree().flatMap: tree =>
          tree.foreachFrom(Key(from),
            (_, k, vs) =>
              if ByteArrayKeyOrdering.compare(k, end) >= 0 then pastEnd = true
              else if page.size < limit then page += new Entry(k.bytes, vs.value.bytes)
              Future.unit,
            () => pastEnd || page.size >= limit))
      page

    new java.util.Iterator[Entry]:
      private var nextStart: Array[Byte] = start
      private var page: Iterator[Entry] = Iterator.empty
      private var lastPageFull = true

      private def fill(): Unit =
        while !page.hasNext && lastPageFull && ByteArrayKeyOrdering.compare(Key(nextStart), end) < 0 do
          val entries =
            try readPage(nextStart)
            catch case e: BackendException => throw new JanusGraphException(e.getMessage, e)
          lastPageFull = entries.size >= limit // a short page ran into the end or the tree's last key
          if entries.nonEmpty then nextStart = entries.last.key :+ 0.toByte
          page = entries.iterator

      override def hasNext: Boolean =
        fill()
        page.hasNext

      override def next(): Entry =
        fill()
        if !page.hasNext then throw new NoSuchElementException()
        page.next()
