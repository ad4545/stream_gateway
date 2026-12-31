# Delivery, recovery and migration

## How the live path works

Every five seconds by default the gateway refreshes the Kafka catalog. Requests for missing topics remain pending. A bounded pool of live Kafka consumers shares the local union of topic interests, reconciled every 250 ms. The first local subscriber creates a hub. The last disconnect arms a 60-second grace period.

An existing topic starts at the live edge when the first reader is assigned. A topic discovered after a pending request starts at its earliest available offset. Waiting for LIVE is important for a new live subscription. A second local subscriber joins the feed in progress. The application tracks the next live offset in memory through worker reassignment. It uses explicit seeks and disables auto-commit. A cold gateway restart requires client checkpoints for replay.

The local hub uses a synchronized registry and a bounded queue per gRPC session. No Kafka I/O runs under the registry lock. Under congestion an incoming live snapshot replaces an older queued snapshot with the same topic, partition and key if possible. Otherwise the oldest eligible live record is evicted. When only control and replay records are buffered, new live data can be dropped. Size buffers for the number of hot keys and maximum payload size. A single global registry lock and queue scans under congestion can constrain throughput. Measure before scaling.

Use complete snapshots. Incremental deltas can produce invalid state when intermediate messages are lost. The legacy payload treats null values and empty byte arrays alike. Broker records use UTF-8 string keys. No global ordering exists across partitions. Keep keys in one partition or include an application sequence for entities that move.

## Resume on another EC2 instance

```mermaid
sequenceDiagram
  participant S as Subscriber
  participant G as Gateway 2
  participant K as Kafka
  S->>G: Add topic with last applied 100 on P0
  G->>S: REPLAY
  G->>K: Assign replay reader and seek P0 to 101
  K->>G: Retained history
  G->>S: HISTORY records
  G->>G: Compare replay position with current live position
  G->>S: LIVE
  G->>S: DATA above last applied offset
```

The replay reader takes an end-offset snapshot. It keeps reading until it covers both that boundary and the current local live position for every partition. The registry switches modes under the same lock used by live publication. Overlap is suppressed. The replay queue waits for demand. A slow reader can remain in replay indefinitely if it cannot catch up. Four readers run by default and 256 jobs can wait. Exhaustion returns RESOURCE_EXHAUSTED. Back off and retry.

| Event or error | Action |
|---|---|
| PENDING | Keep the stream open while discovery runs. |
| REPLAY / HISTORY | Process retained history and persist progress after applying each record. Partitions missing from a partial checkpoint start at their earliest retained offset. |
| LIVE / DATA | Apply increasing offsets within the current topic generation and partition. Gaps are allowed. |
| RESET / GENERATION_CHANGED | Discard positions from the previous topic ID. A recreated topic can restart at zero. |
| REMOVED | The session has stopped tracking that topic. |
| HEARTBEAT | Ignore. The multi-topic stream sends this after 30 seconds of inactivity. |
| OUT_OF_RANGE | Stop and reconcile state. Resume without checkpoints only when skipping expired history is acceptable. |
| UNAVAILABLE | Reconnect with backoff and send the last saved positions. A partition-count change also requests reconnection. |
| INVALID_ARGUMENT | Check topic prefix, duplicate partition entries and checkpoint bounds. |

Kafka retention and compaction determine what remains replayable. A gap dropped before a later checkpoint is not recovered automatically. A new client with no saved data starts live on existing topics. For strict recovery from the first record, supply valid initial positions or initialize the client from a snapshot.

## Cutover

1. Run gateways alongside the original services using independent group IDs and an isolated test consumer. Compare the same per-partition updates using producer sequences.
2. Move a small set of legacy clients to the internal endpoint. Test pending topics, disconnects and service restarts. Existing applications must reconnect themselves.
3. Upgrade consumers requiring replay to the bidirectional RPC. Persist the checkpoint outside ephemeral instance storage.
4. Monitor broker load, lag, record age and drops. Drain old connections only after validating the new path. To roll back, route compatible clients to the previous endpoint and retain their checkpoints. Legacy subscribers cannot request replay.
