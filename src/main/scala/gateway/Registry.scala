package gateway

import com.example.grpc.*
import io.grpc.Status
import java.util.concurrent.atomic.LongAdder
import scala.collection.mutable
import scala.concurrent.{Future, Promise}

case class Topic(id: String, partitions: Int)
case class Interest(topic: Topic, fromStart: Boolean)
class Counters:
  val dropped, stale, restarts, bytes, records = new LongAdder
  @volatile var ageMs = 0L

// One lock makes replay cutover atomic with publication. No Kafka I/O under it.
class Registry(val settings: Settings):
  val stats = new Counters
  private var catalog = Map.empty[String, Topic]
  private val sessions = mutable.Set.empty[Session]
  private val hubs = mutable.Map.empty[String, Hub]
  private var initialized = false
  var startReplay: (Session, Entry) => Unit = (_, _) => throw IllegalStateException("Replay unavailable")

  final class Hub(val name: String, val interest: Interest):
    val listeners = mutable.Set.empty[Session]
    val next = mutable.Map.empty[Int, Long]
    var expires = Long.MaxValue

  final class Entry(val name: String, val checkpoints: Map[Int, Checkpoint]):
    var hub = Option.empty[Hub]
    var waiting = false
    var pendingSent = false
    var recovering = false
    val accepted = mutable.Map.empty[Int,Long]

  def topics: Seq[String] = synchronized(catalog.keys.toList.sorted)
  def interests: Map[String,Interest] = synchronized {
    val now = System.nanoTime()
    hubs.filterInPlace((_, h) => h.listeners.nonEmpty || h.expires > now)
    hubs.iterator.map((n,h) => n -> h.interest).toMap
  }
  def counts: (Int,Int) = synchronized((sessions.size,hubs.size))
  def position(name: String, interest: Interest, partition: Int, initial: Long): Long = synchronized {
    hubs.get(name).filter(_.interest eq interest).map { h =>
      val wasReady = h.next.size == interest.topic.partitions
      val offset = h.next.getOrElseUpdate(partition,initial)
      if !wasReady && h.next.size == interest.topic.partitions then
        h.listeners.toList.foreach { s =>
          if !s.entries(name).recovering then s.status(name,"LIVE")
        }
      offset
    }.getOrElse(initial)
  }
  def update(found: Map[String,Topic]): Unit = synchronized {
    catalog = found
    initialized = true
    hubs.filterInPlace((name,h) => found.get(name).contains(h.interest.topic))
    sessions.toList.foreach { session =>
      session.entries.values.toList.foreach { e =>
        if e.hub.exists(h => !hubs.get(e.name).contains(h)) then
          val old = e.hub.get.interest.topic
          e.hub = None
          if found.get(e.name).exists(_.id == old.id) then
            session.fail(Status.UNAVAILABLE.withDescription("Partition count changed. Reconnect."))
          else
            session.clearTopic(e.name)
            e.accepted.clear()
            e.waiting = true
            session.status(e.name, "RESET")
        if e.hub.isEmpty && !session.closed then attach(session,e)
      }
    }
  }

  private def attach(s: Session, e: Entry): Unit =
    catalog.get(e.name) match
      case None =>
        if !e.pendingSent then s.status(e.name,"PENDING")
        e.pendingSent = true
        e.waiting = initialized
      case Some(t) =>
        e.pendingSent = false
        val h = hubs.getOrElseUpdate(e.name, new Hub(e.name, Interest(t,e.waiting)))
        e.hub = Some(h)
        h.listeners += s
        e.recovering = e.checkpoints.nonEmpty && e.checkpoints.values.forall(_.topicGeneration == t.id)
        if e.recovering then
          s.status(e.name,"REPLAY")
          startReplay(s,e)
        else
          if e.checkpoints.nonEmpty then s.status(e.name,"GENERATION_CHANGED")
          if h.next.size == t.partitions then s.status(e.name,"LIVE")

  def publish(interest: Interest, r: RawDataChunk): Unit = synchronized {
    hubs.get(r.topic).filter(_.interest eq interest).foreach { h =>
      if h.next.getOrElse(r.partition,0L) <= r.offset then
        h.next(r.partition) = r.offset + 1
        stats.records.increment()
        stats.bytes.add(r.payload.size.toLong)
        stats.ageMs = math.max(0L,System.currentTimeMillis() - r.timestamp)
        h.listeners.toList.foreach(_.live(r))
      else stats.stale.increment()
    }
  }

  def open(): Session = synchronized {
    val s = new Session
    sessions += s
    s
  }
  def shutdown(): Unit = synchronized {
    sessions.toList.foreach(_.fail(Status.UNAVAILABLE.withDescription("Gateway stopping")))
  }

  class Session:
    val entries = mutable.Map.empty[String,Entry]
    var closed = false
    private val queue = mutable.ArrayBuffer.empty[StreamEvent]
    private var pending = Option.empty[Promise[Option[StreamEvent]]]
    private var error = Option.empty[Throwable]
    private val capacity = settings.buffer

    def next(): Future[Option[StreamEvent]] = Registry.this.synchronized {
      if queue.nonEmpty then
        val event = queue.remove(0)
        Registry.this.notifyAll()
        Future.successful(Some(event))
      else if closed then error.fold(Future.successful(Option.empty[StreamEvent]))(Future.failed)
      else
        val p = Promise[Option[StreamEvent]]()
        pending = Some(p)
        p.future
    }

    private def send(event: StreamEvent): Unit =
      pending match
        case Some(p) =>
          pending = None
          p.success(Some(event))
        case None => queue += event

    def status(name: String, text: String): Unit =
      if queue.size >= capacity + 256 then fail(Status.RESOURCE_EXHAUSTED.withDescription("Control queue full"))
      else if !closed then send(StreamEvent(name,text))

    def clearTopic(name: String): Unit = queue.filterInPlace(_.topic != name)
    private def detach(e: Entry): Unit =
      e.hub.foreach { h =>
        h.listeners -= this
        if h.listeners.isEmpty then h.expires = System.nanoTime() + settings.idleMs.toLong * 1000000
      }
      clearTopic(e.name)
      Registry.this.notifyAll()

    def command(c: SubscriptionCommand): Unit = Registry.this.synchronized {
      if !closed then
        if !settings.valid(c.topic) || c.checkpoints.exists(p =>
            p.partition < 0 || p.lastApplied < -1 || p.lastApplied == Long.MaxValue || p.topicGeneration.isEmpty) ||
            c.checkpoints.map(_.partition).distinct.size != c.checkpoints.size then
          fail(Status.INVALID_ARGUMENT.withDescription("Invalid topic or checkpoints"))
        else if c.remove then
          entries.remove(c.topic).foreach(detach)
          status(c.topic,"REMOVED")
        else if !entries.contains(c.topic) && entries.size >= 4096 then
          fail(Status.RESOURCE_EXHAUSTED.withDescription("Topic limit per stream reached"))
        else if !entries.contains(c.topic) then
          val e = new Entry(c.topic,c.checkpoints.map(p => p.partition -> p).toMap)
          entries(c.topic) = e
          attach(this,e)
    }

    def live(r: RawDataChunk): Unit =
      entries.get(r.topic).filterNot(_.recovering).foreach { e =>
        if e.accepted.getOrElse(r.partition,-1L) >= r.offset then stats.stale.increment()
        else
          if queue.size >= capacity then
            val same = queue.indexWhere(x => x.status == "DATA" && x.record.exists(old =>
              old.topic == r.topic && old.key == r.key && old.partition == r.partition))
            val victim = if same >= 0 then same else queue.indexWhere(_.status == "DATA")
            stats.dropped.increment()
            if victim >= 0 then queue.remove(victim)
          if queue.size < capacity then
            send(StreamEvent(r.topic,"DATA",Some(r)))
            e.accepted(r.partition) = r.offset
      }

    def active(e: Entry,h: Hub): Boolean = Registry.this.synchronized {
      !closed && entries.get(e.name).contains(e) && e.hub.contains(h) && e.recovering
    }
    def replay(e: Entry,h: Hub,r: RawDataChunk): Unit = Registry.this.synchronized {
      while active(e,h) && queue.size >= capacity do Registry.this.wait(500)
      if active(e,h) then
        send(StreamEvent(e.name,"HISTORY",Some(r)))
        e.accepted(r.partition) = r.offset
    }
    def cutover(e: Entry,h: Hub,positions: Map[Int,Long]): Boolean = Registry.this.synchronized {
      if !active(e,h) then true
      else if h.next.size < h.interest.topic.partitions ||
          h.next.exists((p,n) => positions.getOrElse(p,-1L) < n) then false
      else
        positions.foreach((p,n) => e.accepted(p) = n - 1)
        e.recovering = false
        status(e.name,"LIVE")
        true
    }
    def fail(status: Status): Unit = close(Some(status.asRuntimeException()))
    def close(cause: Option[Throwable] = None): Unit = Registry.this.synchronized {
      if !closed then
        closed = true
        error = cause
        entries.values.foreach(detach)
        entries.clear()
        queue.clear()
        sessions -= this
        pending.foreach(p => cause.fold(p.trySuccess(None))(p.tryFailure))
        pending = None
    }

