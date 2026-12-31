#!/usr/bin/env bash
# Run from project root after sbt stage and npm ci --prefix examples/grpc-client.
set -euo pipefail
mkdir -p target/integration
export KAFKA_BOOTSTRAP=127.0.0.1:19092 DISCOVERY_MS=500 IDLE_MS=1500 WORKERS=2
export GRPC_BIND=127.0.0.1 ADMIN_BIND=127.0.0.1 TOPIC_PREFIX=amr.
unset KAFKA_PROPERTIES GATEWAY_GROUP
pids=()
cleanup() {
  for pid in "${pids[@]}"; do
    if kill -0 "$pid" 2>/dev/null; then kill -TERM "$pid"; fi
  done
  wait
}
trap cleanup EXIT
export BROKER_CP=${BROKER_CP:-$(sbt -batch 'export broker/Runtime/fullClasspath' | tail -1)}
bash integration/broker.sh >target/integration/broker.log 2>&1 &
pids+=("$!")
start_gateway() {
  GRPC_PORT="$1" ADMIN_PORT="$2" target/universal/stage/bin/stream-gateway >"target/integration/$1.log" 2>&1 &
  pids+=("$!")
}
start_gateway 8080 9090
start_gateway 8081 9091
for port in 9090 9091; do
  for _ in {1..90}; do
    if curl -fs "http://127.0.0.1:$port/ready" >/dev/null; then break; fi
    sleep 1
  done
  curl -fsS "http://127.0.0.1:$port/ready"
done
for pid in "${pids[@]}"; do kill -0 "$pid"; done
npm test --prefix examples/grpc-client
curl -fsS http://127.0.0.1:9091/metrics
if [[ "${BENCHMARK:-0}" == 1 ]]; then node examples/grpc-client/benchmark.mjs; fi
kill -TERM "${pids[1]}"
wait "${pids[1]}" || test "$?" = 143
curl -fsS http://127.0.0.1:9091/ready
kill -TERM "${pids[0]}"
wait "${pids[0]}" || test "$?" = 143
for _ in {1..35}; do
  if ! curl -fs http://127.0.0.1:9091/ready >/dev/null; then break; fi
  sleep 1
done
test "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:9091/ready)" = 503
java -Xmx512m -cp "$BROKER_CP" kafka.Kafka "$(cat target/integration/config.path)" >target/integration/restart.log 2>&1 &
pids+=("$!")
start_gateway 8080 9090
for port in 9091 9090; do
  curl -fsS --retry 20 --retry-connrefused --retry-delay 2 "http://127.0.0.1:$port/ready"
done
npm test --prefix examples/grpc-client

