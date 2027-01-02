---
title: "Overview"
weight: 10
description: "Overview of Netsy terminology, requirements, leader election, and startup process"
---

# Netsy System Design Overview

## Terminology

- __Record__: a single key-value data entry, also known as an "etcd record", which has a revision integer, key string, value blob, and other metadata. Unique on revision, as each revision produces exactly one Record.
- __KV Data__: the collection of Records, also known as "etcd records".
- __Node__: a single Netsy process. Each node has an identifier or "Node ID". The Node ID must be lowercase alphanumeric characters and hyphens only, with no leading, trailing, or consecutive hyphens, and a maximum of 32 characters.
- __Cluster__: a collection of Nodes for a given KV Data store. Each Cluster has a "Cluster ID" following the same naming/validation rules as Node ID.
- __Primary__: the Node that holds the Cluster's [s3lect](https://s3lect.dev) lease. It checks for missing writes while `Starting` and accepts writes only when `Active`.
- __Replica__: all Cluster Nodes except for the Primary. Must proxy any transaction request (write operation) to the Primary.
- __Client__: a consumer of the etcd API subset in the Netsy API, also known as an "etcd client" e.g. `kube-apiserver` or `etcdctl`.
- __Peer__: a consumer of the Netsy API which is a Node.
- __Heartbeat__: a Replica's report to the Primary of Health State, Primary State, and latest Revision. A Receipt replaces a standalone Heartbeat for that cadence.
- __Receipt__: a message sent by a Replica to the Primary confirming that a Record has been durably committed to the Replica's local SQLite database. Every Receipt embeds a Heartbeat.
- __Revision__: a monotonically increasing integer assigned by the Primary to each Record. Every write operation (create, update, delete) produces a new Record at the next revision number.
- __Committed Revision__: the highest Revision that has been confirmed committed by the Primary (quorum met or written to object storage).
- __CaughtUp__: a message the Primary sends after any missed Records and before live updates on a `Follow` stream. It tells the Replica which Committed Revision it has caught up to and gives the Compaction Revision.
- __Commit__: a logical message sent by the Primary to Replicas on the replication stream, advancing the Committed Revision and allowing Replicas to serve Records up to that Revision to Clients and Watches.
- __Compact__: a logical message sent by the Primary to Replicas on the replication stream, confirming the current Compaction Revision for watch-admission gating and per-Node compaction execution.
- __Watch__: a long-lived subscription to key/key-range changes that streams ordered updates (puts/deletes) in real time as they are committed (at or below the `committed_revision`).
- __Bind Address__: a host+port string used for binding a gRPC server to a given IP or hostname and port e.g. `0.0.0.0:2378`
- __Advertise Address__: a host+port string used for a Client or Peer to connect to the Node or Cluster e.g. `172.16.0.1:2378` or `etcd.example.com:2378`
- __Service Discovery__: how Nodes find each other and learn which Advertise Addresses to use for Peer connections.
- __Member ID__: a stable numeric etcd-compatible member identifier assigned by the Primary and stored in object storage separately from active Node registrations.

## Cluster State

Cluster State identifies the Primary, its term and its last reported state. It also includes the number of registered Nodes used to calculate majority quorum.

## Node States

Each __Node__ has two state fields which can be read via the __Peer__ API:

1. __Health State__:

    - `Loading` during its initial startup and database backfill process.

    - `Healthy` when it has completed `Loading` and is not `Degraded`.

    - `Degraded` if the Replica can't deliver a Receipt or Heartbeat after one retry, or falls behind on `Follow` for three Heartbeat intervals. By default, the Primary also marks a Replica `Degraded` after two missed Heartbeats.

      A successful Heartbeat can restore a Replica to `Healthy` while the Primary is `Starting`. Once the Primary is ready, the Replica must also catch up on its current `Follow` stream.

    A Node should be considered "unhealthy" if it has been in the `Loading` or `Degraded` state after a timeout.

2. __Primary State__:

    - `Replica`: the Node does not hold the Primary lease.

    - `Starting`: the Primary reconnects existing Nodes, receives Heartbeats, and checks Revisions. It can't admit new Nodes or accept writes yet.

    - `Active`: able to accept writes (provided its Chunk Buffer is not full).

    - `Draining`: needing to shutdown or consistently failing to write data (or Chunk Buffer is full). Must not accept new writes while in this state.

    After draining, the Primary resigns and prefers a caught-up Replica as its successor.

## Requirements

- Every __Node__ stores a copy of all __KV Data__ in a local SQLite database. SQLite must be configured for durability to ensure that a committed transaction is actually persisted to disk before a Receipt is sent (to guarantee quorum transactions). The required configuration is:
    - `PRAGMA journal_mode=WAL` — WAL (Write-Ahead Logging) for concurrent read/write performance. Must be set once when the database is opened.
    - `PRAGMA synchronous=FULL` — ensures WAL writes are fsynced to disk before reporting commit success. This is critical: without it, a crash after commit but before fsync could lose data that was already receipted.
- __Replicas__ can answer range (read) requests directly, but proxy any transaction (write) requests to the __Primary__.
    - Replicas must only serve records up to the `committed_revision` received from the Primary. Records above this revision are tentative (from in-progress or rolled-back transactions) and must not be visible to clients.
    - If a __Replica__ Health State is `Degraded`, it must continue to serve range (read) requests, which may return stale data. If stricter read consistency guarantees are required in the future, a Replica in `Degraded` state may instead reject or proxy read requests.
    - An active __Primary__ cannot be in a `Degraded` state — if a Primary degrades, it transitions to `Draining`, gives up leadership, and restarts as a `Replica` (see [Graceful Shutdown](./loading-startup.md#graceful-shutdown-signal-handling)).
- Each __Node__ serves etcd-compatible unencrypted HTTP health endpoints, `/health`, `/livez` and `/readyz`, with etcd's checks, query parameters and responses, for systems like Kubernetes or ASGs. Netsy's Primary stands in for etcd's leader, and a Node that isn't Healthy reports etcd's CORRUPT alarm. See [Operations](../deployment/operations.md#health-checks).
- The __Primary__ writes data to its SQLite database, object storage, and all __Replicas__.
    - In a __Cluster__ without enough `Healthy` __Replicas__ to meet the configured quorum threshold, writes are synchronous to the object storage bucket, and therefore it is the canonical system-of-record.
    - Where there are enough `Healthy` __Replicas__ to meet the quorum threshold, a transaction can be committed when those __Replicas__ confirm Receipt of the Record, and writes to object storage are asynchronous/buffered. See [Quorum Configuration](./storage-replication.md#quorum-configuration) for details.
    - The __Primary__ sends any missed Records, then `CaughtUp` with the Committed Revision and Compaction Revision. During live replication, `record` carries a Record, `commit` advances the __Committed Revision__, and `compact` advances the Compaction Revision. Records above the __Committed Revision__ are tentative and, if a rollback occurs, will be overwritten by a new transaction from the same __Primary__.
    - Data is sent to __Replicas__ via gRPC streams, and is stored in object storage using a custom [Netsy Data File](./data-files.md) format.
    - Replicas open `Follow` only for a ready Primary and the current `PrimaryTerm`.
- If a `Healthy` Replica has a newer Revision, the Primary steps aside before accepting writes.
- Mutual TLS (mTLS) is used for authenticating/authorising connections to __Node__ gRPC servers.
    - All TLS certificates in a __Cluster__ share a single CA.
    - __Peer__ certificates must contain `OU=peer`, `CN=node_id`, and `O=cluster_id`. Node ID's are embedded into client ceritifcates to prevent impersonation.
    - __Client__ certificates must contain `OU=client`, `CN=client_id`, and `O=cluster_id`.
    - During the authentication flow, the server verifies `O` matches its own Cluster ID, preventing cross-cluster connections if a CA is re-used across clusters.
- Each __Node__ has:
    - A server certificate (used on __Client__ and __Peer__ gRPC servers) and a client certificate (used for outbound __Peer__ connections).
    - The `CN` (Node ID) is validated during loading/startup to ensure it matches the Node configuration.
    - The server certificate SANs are validated during loading/startup to ensure they cover the configured Client, Peer, and election advertise addresses.
    - A __Bind__ address and an __Advertise__ address for __Client__ Node/Cluster connections and __Peer__ Node connections.
- For __Service Discovery__, the __Primary__ stores each registered Node's Advertise Addresses under `nodes/` in object storage.
    - `members.json` stores the Cluster ID and maps each `node_id` to a stable etcd `member_id` for APIs such as `MemberList`.

## Further Reading

- [Leader Election](leader-election.md) - How Nodes choose a Primary and check for missing writes.
- [Netsy Data Files](data-files.md) – Netsy (.netsy) data file format/specification.
- [Storage & Replication](storage-replication.md) – Netsy data storage and replication system design.
- [Loading, Startup, & Shutdown](loading-startup.md) - Outline of how Node Loading, Primary Startup, and graceful Node Shutdown works.
- [Failure Scenarios](failure-scenarios.md) – Data integrity and safety analysis across quorum configurations and cluster sizes.
- [Watches & Compaction](watches-compaction.md) – Watch support & Compaction system design.
- [Compatibility With etcd](etcd-compatibility.md) – Supported etcd RPCs, unsupported RPCs, and notes on compatibility differences.
- [Observability](observability.md) – Metrics, structured logging, and debugging for Netsy clusters.
