package gateway

import com.example.grpc.*
import _root_.grpc.health.v1.*
import org.apache.pekko.grpc.scaladsl.ServiceHandler
import org.apache.pekko.{Done,NotUsed}
import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.model.*
import org.apache.pekko.stream.KillSwitches
import org.apache.pekko.stream.scaladsl.{Keep,Sink,Source}
import scala.concurrent.{Await,Future}
import scala.concurrent.duration.*

class Gateway(val registry: Registry)(using system: ActorSystem[?]) extends StreamRouter:
  private given scala.concurrent.ExecutionContext = system.executionContext
  def listTopics(in: ListTopicsRequest): Future[TopicList] = Future.successful(TopicList(registry.topics))

  def subscribeToTopic(in: TopicStreamRequest): Source[RawDataChunk,NotUsed] =
    subscribe(Source.single(SubscriptionCommand(topic=in.topic))).mapConcat(_.record.toList)

  def subscribe(in: Source[SubscriptionCommand,NotUsed]): Source[StreamEvent,NotUsed] =
    Source.lazySource { () =>
      val session = registry.open()
      val (switch,done) = in.viaMat(KillSwitches.single)(Keep.right)
        .toMat(Sink.foreach(session.command))(Keep.both).run()
      done.failed.foreach(ex => session.close(Some(ex)))
      Source.unfoldAsync(())(_ => session.next().map(_.map(event => ((),event))))
        .watchTermination() { (_,finished) =>
          finished.onComplete { _ =>
            session.close()
            switch.shutdown()
          }
          NotUsed
        }
    }.keepAlive(30.seconds, () => StreamEvent(status="HEARTBEAT")).mapMaterializedValue(_ => NotUsed)

object Main:
  def main(args: Array[String]): Unit =
    val cfg = Settings.load()
    given system: ActorSystem[Nothing] = ActorSystem(Behaviors.empty,"stream-gateway")
    given scala.concurrent.ExecutionContext = system.executionContext
    val kafka = new KafkaRuntime(new Registry(cfg))
    val http = Http()
    def management(req: HttpRequest): HttpResponse =
      req.discardEntityBytes()
      if req.method != HttpMethods.GET then HttpResponse(StatusCodes.MethodNotAllowed)
      else req.uri.path.toString match
        case "/health" => HttpResponse(entity="ok")
        case "/ready" if kafka.ready => HttpResponse(entity="ready")
        case "/ready" => HttpResponse(StatusCodes.ServiceUnavailable)
        case "/metrics" => HttpResponse(entity=kafka.metrics)
        case _ => HttpResponse(StatusCodes.NotFound)
    try
      kafka.start()
      val health = new Health:
        def check(in: HealthCheckRequest): Future[HealthCheckResponse] =
          if kafka.ready then Future.successful(HealthCheckResponse(HealthCheckResponse.ServingStatus.SERVING))
          else Future.failed(io.grpc.Status.UNAVAILABLE.withDescription("Kafka unavailable").asRuntimeException())
      val service = ServiceHandler.concatOrNotFound(
        StreamRouterHandler.partial(new Gateway(kafka.registry)), HealthHandler.partial(health))
      val api = Await.result(http.newServerAt(cfg.bind,cfg.port).bind(service),20.seconds)
      val admin = Await.result(http.newServerAt(cfg.adminBind,cfg.adminPort).bindSync(management),20.seconds)
      val shutdown = org.apache.pekko.actor.CoordinatedShutdown(system)
      shutdown.addTask(org.apache.pekko.actor.CoordinatedShutdown.PhaseServiceUnbind,"drain") { () =>
        val closed = Seq(api,admin).map(_.terminate(8.seconds))
        kafka.close()
        Future.sequence(closed).map(_ => Done)
      }
      system.log.info(s"Gateway listening on ${cfg.bind}:${cfg.port}")
    catch
      case scala.util.control.NonFatal(ex) =>
        kafka.close()
        system.terminate()
        throw ex
    Await.result(system.whenTerminated,Duration.Inf)

