package gateway

import com.example.grpc.*
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.Await
import scala.concurrent.duration.*

class RegistrySpec extends AnyFunSuite:
  private val cfg = Settings("localhost:19092","test",buffer=2,idleMs=0)
  private val name = "amr.test"
  private val topic = Topic("v1",1)
  private def record(n: Long, key: String = "a") =
    RawDataChunk(topic=name,key=key,partition=0,offset=n,topicGeneration="v1")
  private def next(s: Registry#Session) = Await.result(s.next(),1.second).get
  private def assigned(r: Registry): Unit =
    r.position(name,r.interests(name),0,0L)

  test("a new topic activates pending subscriptions and the last removal releases it") {
    val r = new Registry(cfg)
    r.update(Map.empty)
    val s = r.open()
    s.command(SubscriptionCommand(name))
    assert(next(s).status == "PENDING")
    r.update(Map(name -> topic))
    assigned(r)
    assert(next(s).status == "LIVE")
    assert(r.interests(name).fromStart)
    s.command(SubscriptionCommand(name,remove=true))
    assert(next(s).status == "REMOVED")
    assert(r.interests.isEmpty)
    s.close()
    assert(r.counts == (0,0))
  }

  test("a slow consumer coalesces by key without blocking a fast one") {
    val r = new Registry(cfg)
    r.update(Map(name -> topic))
    val fast = r.open()
    val slow = r.open()
    Seq(fast,slow).foreach { s =>
      s.command(SubscriptionCommand(name))
      assigned(r)
      assert(next(s).status == "LIVE")
    }
    val i = r.interests(name)
    for msg <- Seq(record(1),record(2,"b"),record(3)) do
      r.publish(i,msg)
      assert(next(fast).record.contains(msg))
    assert(next(slow).record.get.offset == 2)
    assert(next(slow).record.get.offset == 3)
    assert(r.stats.dropped.sum() == 1)
    r.publish(i,record(2))
    assert(r.stats.stale.sum() == 1)
  }

  test("replay cannot cut over before live reader initialization or with a gap") {
    val r = new Registry(cfg)
    r.update(Map(name -> topic))
    val s = r.open()
    var started = false
    r.startReplay = (_,_) => started = true
    s.command(SubscriptionCommand(name, checkpoints=Seq(Checkpoint(0,0,"v1"))))
    assert(started && next(s).status == "REPLAY")
    val entry = s.entries(name)
    val hub = entry.hub.get
    assert(!s.cutover(entry,hub,Map(0 -> 1L)))
    r.publish(hub.interest,record(2))
    assert(!s.cutover(entry,hub,Map(0 -> 2L)))
    s.replay(entry,hub,record(2))
    assert(next(s).status == "HISTORY")
    assert(s.cutover(entry,hub,Map(0 -> 4L)))
    assert(next(s).status == "LIVE")
    r.publish(hub.interest,record(3))
    r.publish(hub.interest,record(4))
    assert(next(s).record.get.offset == 4)
  }

  test("topic recreation discards old queued data and stale worker output") {
    val r = new Registry(cfg)
    r.update(Map(name -> topic))
    val s = r.open()
    s.command(SubscriptionCommand(name))
    assigned(r)
    next(s)
    val previous = r.interests(name)
    r.publish(previous,record(99))
    r.update(Map(name -> Topic("v2",1)))
    assigned(r)
    assert(next(s).status == "RESET")
    assert(next(s).status == "LIVE")
    r.publish(previous,record(100))
    r.publish(r.interests(name),record(0).copy(topicGeneration="v2"))
    assert(next(s).record.get.offset == 0)
  }

  test("invalid topic and duplicate checkpoints fail a waiting client") {
    for c <- Seq(SubscriptionCommand("outside"),SubscriptionCommand(name,
        checkpoints=Seq.fill(2)(Checkpoint(0,1,"v1")))) do
      val s = new Registry(cfg).open()
      val pending = s.next()
      s.command(c)
      val ex = intercept[io.grpc.StatusRuntimeException](Await.result(pending,1.second))
      assert(ex.getStatus.getCode == io.grpc.Status.Code.INVALID_ARGUMENT)
  }

  test("session cleanup clears all topic references under churn") {
    val r = new Registry(cfg)
    r.update(Map(name -> topic))
    for _ <- 1 to 1000 do
      val s = r.open()
      s.command(SubscriptionCommand(name))
      s.close()
    assert(r.interests.isEmpty && r.counts == (0,0))
  }

  test("gateway settings validate startup configuration") {
    intercept[IllegalArgumentException](Settings.load(Map.empty))
    intercept[IllegalArgumentException](cfg.copy(workers=0))
    assert(Settings.load(Map("KAFKA_BOOTSTRAP" -> "localhost:19092")).workers == 4)
  }

