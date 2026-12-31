package gateway

import java.nio.file.{Files, Path}
import java.util.{Properties, UUID}
import scala.util.Using

case class Settings(
    bootstrap: String, group: String, prefix: String = "amr.",
    workers: Int = 4, refreshMs: Int = 5000, idleMs: Int = 60000,
    buffer: Int = 128, replays: Int = 4, port: Int = 8080, adminPort: Int = 9090,
    bind: String = "127.0.0.1", adminBind: String = "127.0.0.1",
    properties: Properties = new Properties
):
  require(bootstrap.trim.nonEmpty && group.matches("[A-Za-z0-9._-]+") && prefix.nonEmpty)
  require(workers > 0 && refreshMs >= 100 && idleMs >= 0 && buffer > 0 && replays > 0)
  require(port != adminPort && Seq(port, adminPort).forall(p => p > 0 && p <= 65535))
  def valid(name: String): Boolean =
    name.startsWith(prefix) && name.matches("[a-zA-Z0-9._-]{1,249}") && name != "." && name != ".."

  def config: Properties =
    val p = new Properties
    properties.stringPropertyNames.forEach(k => p.setProperty(k, properties.getProperty(k)))
    p.setProperty("bootstrap.servers", bootstrap)
    p.setProperty("default.api.timeout.ms", "15000")
    p.setProperty("request.timeout.ms", "10000")
    p

object Settings:
  def load(env: Map[String,String] = sys.env): Settings =
    def get(name: String, default: => String) = env.getOrElse(name, default)
    val props = new Properties
    env.get("KAFKA_PROPERTIES").foreach(path =>
      Using.resource(Files.newInputStream(Path.of(path)))(in => props.load(in)))
    Settings(get("KAFKA_BOOTSTRAP", throw IllegalArgumentException("Set KAFKA_BOOTSTRAP")),
      get("GATEWAY_GROUP", s"gateway-${UUID.randomUUID()}"), get("TOPIC_PREFIX","amr."),
      get("WORKERS","4").toInt, get("DISCOVERY_MS","5000").toInt, get("IDLE_MS","60000").toInt,
      get("BUFFER_RECORDS","128").toInt, get("MAX_REPLAYS","4").toInt, get("GRPC_PORT","8080").toInt,
      get("ADMIN_PORT","9090").toInt, get("GRPC_BIND","127.0.0.1"), get("ADMIN_BIND","127.0.0.1"), props)

