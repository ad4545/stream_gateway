#!/usr/bin/env bash
set -euo pipefail
# Run from the project root. Use a fresh local KRaft data directory.
cp=${BROKER_CP:-$(sbt -batch 'export broker/Runtime/fullClasspath' | tail -1)}
dir=$(mktemp -d "${TMPDIR:-/tmp}/gateway-test.XXXXXXXX")
cat > "$dir/server.properties" <<EOF
node.id=1
process.roles=broker,controller
controller.quorum.voters=1@127.0.0.1:19093
listeners=PLAINTEXT://127.0.0.1:19092,CONTROLLER://127.0.0.1:19093
advertised.listeners=PLAINTEXT://127.0.0.1:19092
controller.listener.names=CONTROLLER
log.dirs=$dir/data
auto.create.topics.enable=false
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
EOF
mkdir -p target/integration
echo "$dir/server.properties" >target/integration/config.path
id=$(java -cp "$cp" kafka.tools.StorageTool random-uuid)
java -cp "$cp" kafka.tools.StorageTool format -t "$id" -c "$dir/server.properties"
exec java -Xmx512m -cp "$cp" kafka.Kafka "$dir/server.properties"

