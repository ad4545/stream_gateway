package gateway

import com.example.grpc.RawDataChunk
import com.google.protobuf.ByteString
import io.grpc.Status
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.consumer.*
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.{ByteArrayDeserializer, StringDeserializer}
import org.slf4j.LoggerFactory
import java.time.Duration
import java.util.concurrent.*
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

class KafkaRuntime(val registry: Registry) extends AutoCloseable:
  private val cfg = registry.settings
  private val log = LoggerFactory.getLogger(getClass)
  private val pool = Executors.newFixedThreadPool(cfg.workers + 1)
  private val replayPool = new ThreadPoolExecutor(cfg.replays,cfg.replays,0L,TimeUnit.MILLISECONDS,
    new ArrayBlockingQueue[Runnable](256))
  private val live = ConcurrentHashMap.newKeySet[Int]()
  private val lag = new ConcurrentHashMap[Int,Long]()
  @volatile private var stopping = false
  @volatile private var refreshed = 0L
  def ready: Boolean = !stopping && refreshed > 0 && live.size == cfg.workers &&
    System.currentTimeMillis() - refreshed < math.max(20000L, cfg.refreshMs * 3L)
  def metrics: String =
    val (sessions,hubs) = registry.counts
    val s = registry.stats
    Map("sessions" -> sessions.toLong,"topics" -> hubs.toLong,"ready" -> (if ready then 1L else 0L),
      "replays" -> replayPool.getActiveCount.toLong,"queued_replays" -> replayPool.getQueue.size().toLong,
      "records_total" -> s.records.sum(),
      "payload_bytes_total" -> s.bytes.sum(),"lag_records" -> lag.values.asScala.sum,
      "last_record_age_ms" -> s.ageMs,"dropped_total" -> s.dropped.sum(),
      "stale_total" -> s.stale.sum(),"restarts_total" -> s.restarts.sum())
      .map((name,value) => s"gateway_$name $value\n").mkString

  def start(): Unit =
    registry.startReplay = (s,e) =>
      val h = e.hub.get
      try replayPool.execute(() =>
        try
          if s.active(e,h) then replay(s,e,h)
        catch
          case ex: OffsetOutOfRangeException =>
            if s.active(e,h) then s.fail(Status.OUT_OF_RANGE.withDescription("Kafka history expired"))
          case NonFatal(ex) =>
            log.warn("Replay failed for {}",e.name,ex)
            if s.active(e,h) then s.fail(Status.UNAVAILABLE.withDescription("Replay interrupted"))
      )
      catch case _: RejectedExecutionException =>
        s.fail(Status.RESOURCE_EXHAUSTED.withDescription("Retry replay later"))
    pool.execute(() => supervise(-1)(discover()))
    (0 until cfg.workers).foreach(i => pool.execute(() => supervise(i)(consume(i))))

  private def supervise(worker: Int)(run: => Unit): Unit =
    var delay = 1000L
    while !stopping do
      val started = System.nanoTime()
      try run
      catch
        case _: InterruptedException => Thread.currentThread().interrupt(); return
        case NonFatal(ex) if !stopping =>
          live.remove(worker)
          registry.stats.restarts.increment()
          log.warn(s"Kafka worker $worker restarting",ex)
          if System.nanoTime() - started > 60000000000L then delay = 1000
          Thread.sleep(delay)
          delay = math.min(30000L,delay*2)
        case NonFatal(ex) => log.debug("Stopping worker",ex)

  private def discover(): Unit =
    val admin = Admin.create(cfg.config)
    try
      while !stopping do
        val names = admin.listTopics().names().get().asScala.filter(cfg.valid).toList
        val found = admin.describeTopics(names.asJava).allTopicNames().get().asScala
          .map((n,t) => n -> Topic(t.topicId().toString,t.partitions().size())).toMap
        registry.update(found)
        refreshed = System.currentTimeMillis()
        Thread.sleep(cfg.refreshMs)
    finally admin.close(Duration.ofSeconds(2))

  private type Reader = KafkaConsumer[String,Array[Byte]]
  private def reader(grouped: Boolean): Reader =
    val p = cfg.config
    p.setProperty("enable.auto.commit","false")
    p.setProperty("allow.auto.create.topics","false")
    p.setProperty("auto.offset.reset","none")
    p.setProperty("fetch.max.wait.ms","10")
    if grouped then p.setProperty("group.id",cfg.group) else p.remove("group.id")
    new KafkaConsumer(p,new StringDeserializer,new ByteArrayDeserializer)

  private def chunk(r: ConsumerRecord[String,Array[Byte]], generation: String) =
    RawDataChunk(r.topic(),Option(r.key()).getOrElse(""),
      Option(r.value()).fold(ByteString.EMPTY)(v => ByteString.copyFrom(v)),
      r.partition(),r.offset(),r.timestamp(),generation)

  private def consume(i: Int): Unit =
    val c = reader(true)
    try
      var current = Map.empty[String,Interest]
      var refresh = 0L
      val listener = new ConsumerRebalanceListener:
        override def onPartitionsRevoked(parts: java.util.Collection[TopicPartition]): Unit = ()
        override def onPartitionsAssigned(parts: java.util.Collection[TopicPartition]): Unit =
          val starts = c.beginningOffsets(parts)
          val ends = c.endOffsets(parts)
          parts.asScala.foreach { tp =>
            current.get(tp.topic()).foreach { interest =>
              val begin = starts.get(tp).longValue
              val end = ends.get(tp).longValue
              val initial = if interest.fromStart then begin else end
              val offset = registry.position(tp.topic(),interest,tp.partition(),initial)
              c.seek(tp, math.max(begin,math.min(end,offset)))
            }
          }
      while !stopping do
        if System.nanoTime() >= refresh then
          val desired = registry.interests
          if desired.keySet != current.keySet || desired.exists((n,x) => !(x eq current(n))) then
            if desired.isEmpty || desired.exists((n,x) => current.get(n).exists(old => !(old eq x))) then
              c.unsubscribe()
            current = desired
            if current.nonEmpty then c.subscribe(current.keys.toList.asJava,listener)
          lag.put(i,c.assignment().asScala.map(tp => c.currentLag(tp).orElse(0L)).sum)
          refresh = System.nanoTime() + 250000000L
        if current.isEmpty then Thread.sleep(100)
        else
          c.poll(Duration.ofMillis(100)).iterator().asScala.foreach { r =>
            current.get(r.topic()).foreach(x => registry.publish(x,chunk(r,x.topic.id)))
          }
        live.add(i)
    finally
      live.remove(i)
      c.close(Duration.ofSeconds(2))

  // A separate assigned reader never changes ownership in the live group.
  private def replay(s: registry.Session,e: registry.Entry,h: registry.Hub): Unit =
    val c = reader(false)
    try
      val parts = (0 until h.interest.topic.partitions).map(i => new TopicPartition(e.name,i)).toList
      val assigned = parts.asJava
      c.assign(assigned)
      val begins = c.beginningOffsets(assigned)
      val ends = c.endOffsets(assigned)
      if e.checkpoints.keys.exists(_ >= parts.size) then
        s.fail(Status.INVALID_ARGUMENT.withDescription("Unknown partition"))
        return
      val offsets = parts.map(tp => tp -> e.checkpoints.get(tp.partition())
        .map(_.lastApplied + 1).getOrElse(begins.get(tp).longValue)).toMap
      if offsets.exists((tp,n) => n < begins.get(tp).longValue || n > ends.get(tp).longValue) then
        s.fail(Status.OUT_OF_RANGE.withDescription("Checkpoint outside retained history"))
        return
      offsets.foreach((tp,n) => c.seek(tp,n))
      while s.active(e,h) do
        val batch = c.poll(Duration.ofMillis(100))
        batch.iterator().asScala.foreach(r => s.replay(e,h,chunk(r,h.interest.topic.id)))
        val next = parts.map(tp => tp.partition() -> c.position(tp)).toMap
        if parts.forall(tp => next(tp.partition()) >= ends.get(tp).longValue) && s.cutover(e,h,next) then return
    finally c.close(Duration.ofSeconds(2))

  def close(): Unit =
    stopping = true
    registry.shutdown()
    pool.shutdown()
    replayPool.shutdown()
    Seq(pool,replayPool).foreach { executor =>
      if !executor.awaitTermination(4,TimeUnit.SECONDS) then executor.shutdownNow()
    }

