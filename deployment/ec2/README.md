# EC2 installation

Build the zip with `sbt Universal/packageBin` on JDK 21. Deploy the same zip to every instance. Use private subnets and a dedicated non-login Linux user and group named `stream-gateway`. Install Java 21 and unzip on the host.

1. Extract the versioned directory from `target/universal/stream-gateway-0.1.0.zip` under `/opt/stream-gateway`. Set the `current` symlink to that directory. Keep binaries root-owned and readable by the service.
2. Copy `.env.example` to `/etc/stream-gateway/gateway.env`. Set private broker addresses, the allowed topic prefix and GRPC_BIND to the instance private address or 0.0.0.0 behind restricted security groups. Keep management on loopback unless a private monitoring collector requires access. Omit GATEWAY_GROUP for a unique ID on every process start. Duplicate IDs split partitions between gateways.
3. For protected brokers point KAFKA_PROPERTIES to a Kafka Java properties file. Configure security.protocol, TLS trust and SASL settings as required. Use root ownership and group stream-gateway read access only. Grant read and describe access to eligible topics and access to the gateway consumer group prefix. Supply sensitive files from the deployment secret store.
4. Install the supplied unit under `/etc/systemd/system/`. Run `systemctl daemon-reload` and `systemctl enable --now stream-gateway`. Check `journalctl -u stream-gateway` and `curl -f http://127.0.0.1:9090/ready`.

## Network and health

Use an internal Application Load Balancer with an HTTPS listener, trusted certificate and HTTP target group on 8080 using protocol version gRPC. The gateway serves plaintext HTTP/2 inside the trusted network. Restrict its ingress to the ALB security group. Check `/grpc.health.v1.Health/Check` with success code 0. Set an idle timeout above 30 seconds. Legacy streams without activity can still time out. Use TLS to the ALB from clients. This application has no built-in subscriber authentication or per-topic authorization. Limit access to trusted microservices permitted to read the configured prefix.

Start with two instances across availability zones. Scale for active streams, network utilization, lag and CPU. New streams distribute across healthy instances. Existing streams stay attached. Deregister and drain before replacing an instance. Allow clients time to reconnect. Roll back by restoring the previous symlink and restarting the service.

## Operations

- GET /health checks the process. GET /ready requires a recently successful catalog refresh and initialized workers. It does not assert that every partition has data.
- GET /metrics exposes Prometheus text. Track gateway_sessions, gateway_topics, gateway_lag_records, gateway_replays, gateway_queued_replays, gateway_stale_total, gateway_dropped_total and gateway_restarts_total. Lag uses the consumer's cached estimate and treats unknown values as zero. gateway_last_record_age_ms is the last live record's age at gateway receipt. Measure user-facing latency at subscribers.
- Seeing an empty stream? Check readiness, prefix, consumer group uniqueness, ACLs and whether new records arrived after LIVE.
- Rising age with drops? Compare per-partition input rate, client capacity and broker egress. Larger queues increase memory and can increase latency.
- Frequent replay failures? Inspect retention and subscriber throughput before raising MAX_REPLAYS. Each replay opens a separate Kafka reader.
