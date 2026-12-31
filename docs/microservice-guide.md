# Microservice guide · Start and stop data

Your service needs the gateway address and its list of topics. The gateway manages Kafka connections. Use **one bidirectional Subscribe stream** to change the list while your service runs.

| What your service wants | What to do | What to expect |
|---|---|---|
| Start receiving a topic | Send one command with its name | LIVE when ready, or PENDING while the topic is missing |
| Start another topic | Send its name on the same stream | Both feeds arrive with their topic names |
| Stop just one topic | Send its name with `remove: true` | REMOVED for that topic. Other feeds continue |
| Stop everything | Disable reconnect and cancel the RPC | This subscriber disconnects. Other subscribers continue |
| Resume after downtime | Open a stream and resend each wanted topic with saved positions | REPLAY and HISTORY, then LIVE and DATA |

## Try it from a terminal

Use Node.js 22 or newer. Run from the repository root with a running gateway and a producer publishing to your topics. Replace the example names with yours.

```sh
npm ci --ignore-scripts --prefix examples/grpc-client
GATEWAY=127.0.0.1:8080 PLAINTEXT=1 CHECKPOINT_FILE=nav.checkpoint \
  node examples/grpc-client/client.mjs amr.robot-1 amr.robot-2
```

For the internal TLS load balancer, set `GATEWAY` to its DNS name and port, such as `gateway.internal.example.com:443`, and omit `PLAINTEXT=1`. Use the address without a URL scheme.

The [reference client](../examples/grpc-client/client.mjs) prints statuses to stderr and records as JSON to stdout. It encodes payload bytes as base64. Wait for LIVE before publishing a test update to an existing topic. Earlier records may be skipped on the first connection.

**Press Ctrl+C to stop the terminal client.** Run the same command with the same checkpoint file to resume. To restart with only robot 2, omit robot 1 from the command. The terminal client reads its topic list at startup. Use the API below to change it without restarting.

## Change topics from a running service

The [protobuf contract](../src/main/protobuf/stream_router.proto) works with any gRPC language. This Node.js example uses the repository's [connection helper](../examples/grpc-client/connection.mjs). Run it as an ES module beside that helper. It demonstrates live control only. Use the reference client's checkpoint and retry logic for recovery.

```js
import { connect } from './connection.mjs'

const client = connect(process.env.GATEWAY, process.env.PLAINTEXT !== '1')
const stream = client.subscribe()
const wanted = new Set()
let stopped = false

function startTopic(topic, checkpoints = []) {
  if (stopped || wanted.has(topic)) return
  wanted.add(topic)
  stream.write({ topic, checkpoints })
}

function stopTopic(topic) {
  if (!wanted.delete(topic)) return
  stream.write({ topic, remove: true })
}

function stopAll() {
  if (stopped) return
  stopped = true
  wanted.clear()
  stream.cancel()
  client.close()
}

stream.on('data', ({ topic, status, record }) => {
  if (status === 'HEARTBEAT') return
  if (!record) {
    console.error(topic, status)
    return
  }
  if (!wanted.has(topic)) return
  console.log(topic, record.partition, record.offset, record.payload)
})
stream.on('error', error => {
  if (!stopped) console.error('Gateway stream failed', error)
})
process.once('SIGTERM', stopAll)
process.once('SIGINT', stopAll)
startTopic('amr.robot-1')
startTopic('amr.robot-2')
```

Call `stopTopic('amr.robot-1')` from your configuration change handler. The local filter immediately ignores robot 1 records already in transit. Wait for its REMOVED event before adding it again. Robot 2 continues throughout. A record already being processed may still finish.

Call `stopAll()` on shutdown. **Calling `stream.end()` alone leaves the response stream open.** If your application reconnects automatically, stop its retry loop first. Only close the gRPC client when no other RPC uses it.

Removing a topic affects this stream only. When the last local subscriber leaves, the gateway keeps the Kafka reader interested for a default 60-second grace period. The removed subscriber stops receiving records immediately after REMOVED.

## Choose where to resume

Suppose Navigation applied offset 100 on partition 0, disconnected, and Kafka advanced to 150.

- **Catch up** by passing the saved checkpoint to `startTopic`. The gateway requests offset 101 onward and transitions to live delivery when caught up.
- **Skip the gap** by adding the existing topic without checkpoints. This joins the current live feed. Clear the corresponding stored positions too if future reconnects should forget them.

For recovery, save `partition`, `lastApplied` from `record.offset`, and `topicGeneration` from the record after successful processing. Supply one checkpoint per partition. Keep 64-bit offsets as decimal strings in Node.js. Order is per topic generation and partition. Serialize asynchronous processing within each partition and reject previously applied offsets.

Give each independent subscriber its own persistent checkpoint file. Persist the desired topic list separately and resend only active topics after a failure. On RESET or GENERATION_CHANGED, discard positions for that topic. OUT_OF_RANGE means the saved position is unavailable and requires a recovery decision. See [delivery and recovery](delivery.md) for retention limits, retries and status codes.

## Existing single-topic clients

Clients using `SubscribeToTopic` can cancel the individual RPC to stop its feed. Open a new call to subscribe again. This legacy API is live-only. Use `ListTopics` to see the current catalog, or subscribe directly to an allowed topic name and wait for it to appear.
