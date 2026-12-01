---
title: "Storage & Replication"
weight: 40
description: "Netsy data storage and replication system design"
---

# Object Storage & Multi-Node Replication

Netsy is designed to be straightforward to operate. A good litmus test of this is: if any or all Netsy servers in a Cluster are accidentially deleted or restarted, the goal of Netsy is that it won't lose data, auto-scaling can quickly recover the Cluster by starting fresh VMs which auto-recover, and downtime is minimised throughout this process.

To achieve this, Netsy aims to use object storage as the system-of-record. However, doing this comes with a trade-off: latency vs data loss. The goal is to not have data loss, so what can you do to minimise latency? Run multiple Nodes (ideally 3+).

If Netsy has enough Healthy Replicas to meet the configured quorum threshold, the Primary will commit a transaction once those Replicas have confirmed receipt of the data, otherwise it will fallback to synchronous writes to object storage - and Netsy automatically tracks and adjusts the approach based on the Health State of all Nodes in a Cluster to make it straightforward for the operator and to minimise the chance of data loss.

## Object Storage Write Model

Records uploaded to object storage are first stored in Chunk files, and later compacted into Snapshot files (at which point the Chunk files are removed). See [Netsy Data Files](data-files.md) for the file format specification.

For asynchronous object storage writes (Quorum Transactions), records are accumulated in a Chunk Buffer in memory before being flushed as a single Chunk File upload. This amortises the cost of object storage writes across multiple records. The Chunk Buffer is flushed when it reaches a size threshold, after a time interval, immediately when the Primary transitions to `Draining`, or as part of the next synchronous Object Storage Transaction. If the Chunk Buffer is full and cannot be flushed, the Primary transitions to `Draining`.

For synchronous object storage writes (Object Storage Transactions), each record is written as a Chunk File upload immediately. If the Chunk Buffer still holds records from earlier Quorum Transactions, they are included in the same Chunk File, so falling back to synchronous writes makes them durable with no extra upload.

## The Lifecycle of Transactions

To keep the implementation logic simple, during a transaction, there are two code paths which can be followed.

1. Object Storage Transactions - where the Primary commits a transaction once the Record has been flushed/written to object storage. Also known as __synchronous__ object storage writes.

2. Quorum Transactions - where the Primary commits a transaction once the configured quorum threshold of Replicas have receipted the transaction themselves. Also known as __asynchronous__ object storage writes.

To determine which to follow for any given transaction, the Netsy Primary keeps track of all Nodes, and only follows path 2 for Quorum Transactions when there are enough healthy Replicas to meet the configured quorum threshold (see [Quorum Configuration](#quorum-configuration)).

### 1. Object Storage Transaction Logic

1. Lock leaderTxnMutex
2. Parse request, assign revision
3. Begin SQLite transaction
4. Insert record into SQLite (not committed)
5. Write chunk and flush to object storage (synchronous). If the upload fails, it is retried once immediately. The retry succeeds if the Chunk File already exists with identical contents, since a failed upload may still have been stored.
    - The chunk also includes any records still in the Chunk Buffer from earlier Quorum Transactions, unless a Chunk Buffer flush is already uploading them. This makes them durable as soon as the Primary falls back to this path, rather than after the Chunk Buffer's time threshold, and lets Replicas catching up find them in object storage. They leave the Chunk Buffer only once the upload succeeds. If a flush that was already uploading them fails, they stay in the Chunk Buffer and join the next synchronous chunk or Chunk Buffer flush. If the Primary stops first, the next Primary's preflight uploads them from SQLite. Object storage may then briefly hold a later revision than the earliest missing one, but a Node restoring from object storage only trusts the consecutive revisions it can confirm.
6. Object storage fails after retry -> rollback SQLite transaction, return error to client.
        - The Primary transitions to `Draining` and stops accepting new writes. The failed upload continues to be retried with exponential backoff, using the same Chunk File contents, since a failed upload may still have been stored. Once the upload succeeds, the Primary gives up leadership and restarts as a Replica (per normal Draining behavior), allowing a fresh Primary election.

   OR
   Object storage succeeds (first attempt or retry) -> commit SQLite transaction.
        - Increment Revision counter, advance `committed_revision`
        - Send record to any connected Replicas asynchronously
            - note: asynchronously means do not wait for Receipt, though it is still tracked for health
        - Send updated `committed_revision` to Replicas as a logical Commit message on the replication stream

8. Respond to client

### 2. Quorum Transaction Logic

1. Lock leaderTxnMutex
2. Parse request, assign revision
3. Begin SQLite transaction
4. Insert record into SQLite (not committed)
5. Send record to all connected Replicas
    - this includes Loading or Degraded Replicas — all benefit from receiving live records to stay current.
    - only Receipts from healthy, previously-receipted Replicas count toward quorum.
6. Wait for >= quorum threshold durable Receipts (with timeout, e.g. 1s).
    - note: "durable Receipt" means the Replica has committed the record to its own SQLite database (with `synchronous=FULL`, ensuring fsync to disk) before sending the Receipt. See [Requirements](overview.md#requirements) for SQLite durability configuration.
7. Quorum threshold Receipts received:
    - Commit SQLite transaction
    - Increment Revision counter
    - Advance `committed_revision` to this Revision
    - Buffer record for async object storage write
    - Send updated `committed_revision` to Replicas as a logical Commit message on the replication stream (before responding to the client, so Replicas can serve the record immediately upon client read-after-write)
    - Respond to client
8. Timeout / insufficient Receipts:
    - Mark timed-out Replicas as `Degraded`
    - a Replica that misses the quorum receipt deadline is considered not healthy enough for quorum at the configured latency budget, even if it is still sending Heartbeats
    - recovery can therefore be quick for a Replica that is otherwise healthy: if the Heartbeat cadence/degradation threshold is longer than the quorum timeout, the next successful Heartbeat or Receipt can restore the Replica before heartbeat-based degradation would have fired on its own
    - Rollback SQLite transaction (the failed record is discarded and will not be included in any subsequent object storage flush)
    - `committed_revision` is NOT advanced — Replicas that stored this record treat it as tentative and will not serve it to clients
    - Immediately trigger buffer flush to object storage of any previously buffered records (separate goroutine)
    - Return error to client
    - The next write at the reused revision follows Path 1 even if quorum health has recovered: a late Receipt for the discarded record must never commit its replacement.
    - When the client retries via Path 1 (sync object storage), the same revision number is reused. Replicas that stored the tentative record will overwrite it when they receive the new record from the Primary, since records above `committed_revision` can be overwritten

### Switching Between Paths

Path 1 -> Path 2:

- when a Replica's Receipt count reaches 1 (first successful Receipt = healthy), and the total healthy Replicas meets or exceeds the configured quorum threshold

Path 2 -> Path 1:

- immediately on Receipt timeout, stream drop, or heartbeat timeout — any event that drops healthy count below the quorum threshold

## Quorum Configuration

The quorum threshold is configurable and determines the number of Replica Receipts required before a transaction can be committed without a synchronous object storage write.

For a positive integer quorum, the configuration value represents the exact number of Replica Receipts needed. For majority quorum (`-1`), the Primary's own durable SQLite commit counts as one participant toward the majority, so the required Replica Receipts are derived from the total registered Nodes including the Primary.

- __`-1`__ (default): dynamically calculate the quorum as a raft-style majority based on the number of registered Nodes: `floor(N/2)` Replica Receipts needed, where N is the total number of registered Nodes (including the Primary). This means the Primary's own durable SQLite commit counts as one durable participant in the majority, while any two majorities of N still overlap and allow the Elector to find the latest data during leader election. For example:
  - 7 registered Nodes -> 3 Replica Receipts needed
  - 5 registered Nodes -> 2 Replica Receipts needed
  - 4 registered Nodes -> 2 Replica Receipts needed
  - 3 registered Nodes -> 1 Replica Receipt needed
  - 2 registered Nodes -> 1 Replica Receipt needed
  - A single-node cluster has no Replica to receipt, so the Primary follows synchronous Object Storage Transactions (Path 1)
- __Positive integer__ (e.g. `2`): a static number of Replica Receipts required. This is similar to PostgreSQL's synchronous replication, optimised for performance in larger clusters where a full majority is not required. When using a static value less than a majority, the Elector must contact all registered Nodes during leader election (not just a majority) to ensure the Node with the highest revision can be found and elected. Leader election will block until all Nodes are contactable, or until unavailable Nodes are deregistered.
- __`0`__: disable quorum transactions entirely. All writes use synchronous Object Storage Transactions (Path 1). Useful for single-node deployments or when latency is not a concern.

If the number of healthy Replicas is below the value (static or dynamically calculated threshold), the Primary automatically falls back to synchronous Object Storage Transactions (Path 1). This means writes continue to succeed with higher latency rather than failing, and the system self-heals once enough Replicas become healthy again.

### Tracking Replicas for Quorum

The Primary holds a map of the Health State of each Replica and when it last successfully receipted a transaction, and when it last received a Heartbeat (either standalone or embedded in a Receipt). Since every Receipt embeds a Heartbeat, the Primary processes both using the same code path to update this map.

Each entry for a Replica in this map uses atomic fields, so their data can be updated independently without locks. And when a new transaction needs to be written, the Primary can iterate through the list to determine whether or not there are enough healthy replicas.

A Replica that reports a `Degraded` Health State (e.g. because it can no longer reach the Elector) will not be counted as healthy for quorum. This is critical for partition safety: a Replica that self-degrades due to Elector connectivity loss causes the Primary to fall back to synchronous object storage writes, ensuring all committed data is durably in object storage before a response is sent to the client.

Likewise, a Replica that misses a quorum receipt timeout is immediately considered `Degraded` by the Primary, because `Healthy` for quorum means both reachable and able to durably Receipt within the configured quorum timeout.

This immediate degradation is intentionally more aggressive than heartbeat-based degradation. When the heartbeat window (`replication.heartbeat_interval` × `replication.degradation_count`) is longer than the quorum timeout, a slow Replica can be excluded from quorum immediately so the client's retry uses Path 1, then quickly return to `Healthy` on a subsequent Heartbeat or Receipt.

For additional safety, a Primary will not count a Replica as healthy for quorum transactions until it has successfully receipted at least once. This protects against cases where a new Replica could have a bug or issue in its code preventing successful transactions from being committed to disk.

## Replica Catch-Up

During [Node Loading](loading-startup.md#health-from-loading-to-healthy), the Replica backfills from object storage so the Primary only needs to replay newer records. The Replica opens `Follow` with the last consecutive revision confirmed by object storage in the `netsy-resume-after` header, or zero if none was confirmed. On reconnect, it uses its last confirmed revision without repeating the backfill.

When a `Follow` stream reconnects and the Primary has committed past the `committed_revision` the Replica last served, the Replica's local records in between are unconfirmed: some may be tentative records the Primary rolled back and then replaced at the same revision, for example after a quorum rollback. They are not deleted, because the Primary may have committed one of them on this Replica's Receipt, and deleting it would leave the write on fewer Nodes than quorum promised. Instead the Replica keeps serving reads at its last trusted `committed_revision`, which may be stale, until the Primary confirms or replaces those records during replay.

The Primary replays committed records in revision order, starting with the revision after the Replica's last confirmed one. Live updates for that Replica wait in a queue until the Primary sends `Initial` to mark the end of replay. Every replayed record is committed, so the Replica confirms each one as it arrives. If the queue fills or the Replica receives a revision out of sequence, the stream ends and the Replica reconnects from its last confirmed revision, so an evicted replay resumes where it stopped instead of starting over.

During replay, the Primary sends records from SQLite, so the Replica need not wait for a Chunk to be uploaded or restart if its Chunk files have been cleaned up. The Replica inserts missing records and overwrites unconfirmed records with the Primary's copy. It sends Receipts only for live records, so replay alone does not make it eligible for quorum.

If compaction removed a watch event, the Replica closes existing watch streams rather than skipping it.

During a rolling upgrade, an updated Replica needs a Primary that echoes the replay header. An older Replica omits the header and receives live updates without replay.

A Healthy Replica that has a remote Primary but has not been caught up on a `Follow` stream for 3 consecutive Heartbeat cadences self-degrades, for example when its stream keeps failing or the Primary is behind it. A self-degraded Replica returns to `Healthy` once every Heartbeat in a cadence succeeds, it has an active `Follow` stream, and it holds every record up to the `committed_revision` with none left unconfirmed.
