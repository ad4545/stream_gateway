# Stream Gateway

Download the [interactive architecture comparison](docs/stream-comparison.html) and open it in a browser to compare the original stack, direct Kafka consumers and this gateway.

Run one Scala application on each EC2 instance. Each gateway reads the Kafka topics requested by its own gRPC subscribers and distributes records locally. No gateway discovery or Pekko cluster is needed.

```mermaid
flowchart TD
 K[(Kafka)] -->|group 1| A[EC2 gateway 1]
 K -->|group 2| B[EC2 gateway 2]
 A -->|local fan-out| L[Internal ALB]
 B -->|local fan-out| L
 L --> N[Navigation]
 L --> M[Monitoring]
```

A gateway subscribes once per topic across its workers. Every interested gateway reads an independent copy. Budget Kafka network capacity for that duplication and additional replay traffic. Each ordered partition has one live reader per interested gateway.

## Build and run

Use JDK 21 and sbt with the pinned project version. The reference client uses Node 22 or newer.

```sh
sbt test stage Universal/packageBin
npm ci --ignore-scripts --prefix examples/grpc-client
KAFKA_BOOTSTRAP=127.0.0.1:19092 target/universal/stage/bin/stream-gateway
```

Supply a reachable Kafka broker with topic ID support. The test broker can run in a separate terminal with `bash integration/broker.sh`. Stop it before running the automated suite. The gateway never creates topics.

```sh
curl -f http://127.0.0.1:9090/ready
PLAINTEXT=1 GATEWAY=127.0.0.1:8080 node examples/grpc-client/client.mjs amr.robot-1 amr.robot-2
```

The reference client logs base64 payloads and stores the last applied offset per partition in `client.checkpoint`. Give each subscriber its own writable `CHECKPOINT_FILE` on persistent storage. Use the same file after reconnecting or moving instances. The example assumes one writer. For production, update the checkpoint atomically with application state or use an idempotent handler. A crash between processing and persistence can cause a duplicate.

## Connecting a microservice

Follow the [microservice guide](docs/microservice-guide.md) to start a feed, add or remove individual topics, stop all delivery and resume from saved offsets.

## Subscription contract

[Protobuf](src/main/protobuf/stream_router.proto) · [EC2 runbook](deployment/ec2/README.md) · [Delivery and migration](docs/delivery.md) · [Configuration](.env.example)

| RPC | Behavior |
|---|---|
| ListTopics | Sorted Kafka catalog filtered by prefix. An empty result before readiness can mean discovery is still starting. |
| SubscribeToTopic | Existing server stream. Waits for a missing topic and delivers live records only. |
| Subscribe | Bidirectional stream. Send one command per topic, with optional checkpoints. Set remove to true to unsubscribe. |
| grpc.health.v1.Health/Check | Returns SERVING when ready and gRPC UNAVAILABLE otherwise. |

A duplicate add is ignored until removal. A stream supports up to 4,096 distinct interests. Cancel the RPC to release the entire session. A request half-close leaves its response stream open. A failure on one topic can terminate the entire RPC. Resend all interests and checkpoints when reconnecting.

## Verify locally

After the build and npm install, run `BENCHMARK=1 bash integration/run.sh` on an isolated development machine. It reserves loopback ports 19092–19093, 8080–8081 and 9090–9091. It starts a temporary KRaft broker, starts two staged gateways, tests gRPC and client recovery, stops one instance and the broker, checks HTTP 503, restarts them and repeats the suite. Logs go to `target/integration`. Kafka data remains in a temporary directory identified by `target/integration/config.path`.

The optional load test sends 3,000 small records over two partitions with a 10 ms pause every ten records. It measures producer timestamp to Node receipt on one host and checks monotonically increasing sequence numbers per partition. This is a smoke test. Before sizing EC2, repeat with representative payloads, client counts, partition skew and network placement. Compare Kafka outgoing bytes, process CPU and RSS, p99 record age, drops and recovery time against the existing deployment on a separate test cluster.
