---
title: "Leader Election"
weight: 20
description: "How Netsy chooses a Primary and protects recent writes during failover"
---

# Primary Election

Unlike etcd, Netsy doesn't run Raft or another consensus algorithm among its Nodes. Its replication model is more like PostgreSQL's synchronous streaming replication.

A Cluster has at most one Primary. It handles all etcd transactions (write operations) and serializes all writes.

Netsy chooses the Primary through leader election. Getting this right is critical to data integrity: the first Node to claim the lease might be a few writes behind.

## Prerequisites for Replication

Before accepting writes, the new Primary must check enough Nodes to avoid losing writes the previous Primary acknowledged. It counts its own Revision in SQLite. How many other Nodes it needs to hear from depends on the [Quorum Configuration](storage-replication.md#quorum-configuration):

- __Disabled quorum__ (`0`): every acknowledged write is already in object storage, so the Primary doesn't need to ask Replicas for their Revisions. It uses recent Heartbeats to choose the `Healthy` Node with the highest known Revision. It still [checks the previous Primary](#revision-audit-and-handoff).
- __Static quorum__ (positive integer): the Primary must check all registered Nodes. A static quorum can be smaller than a majority, so a minority of Nodes may hold the only copies of an acknowledged Record. Writes stay paused until every registered Replica responds. The `Starting` Primary can't remove unreachable Nodes.
- __Majority quorum__ (`-1`, the default): the Primary needs Revisions from a majority of registered Nodes, including itself (2 of 3, or 3 of 5). With unchanged membership, any two majorities overlap. At least one Node in the election majority must therefore have each write acknowledged by a majority.

Imagine a Cluster of three Nodes using majority quorum. Primary A confirms a write to the Client after both A and Replica B save it. Then A crashes before the write reaches Replica C or object storage. If C tries to take over first, it checks with B, sees that B has newer data and steps aside.

## How Nodes claim the lease

Netsy uses [s3lect](https://s3lect.dev) to elect one Primary. By default, Nodes share a single lockfile in object storage, `leader/primary.json`. They can also [store the lease in DynamoDB or Firestore](../deployment/config.md#election-backends). While `Starting`, the Primary checks for missing writes. Only an `Active` Primary can accept writes or change Cluster membership.

The Primary renews its lease every 5 seconds using the last version it wrote. If the backend rejects that version, the Primary steps down immediately. For other errors, it can retry until 15 seconds after its last successful renewal began. Uploads already in progress can still finish after the lease expires.

After a crash, other Nodes wait 23 seconds from the last renewal: 15 for the lease, 3 for shutdown, and 5 for [clock differences](../deployment/operations.md#keep-clocks-in-sync). The previous Primary can reclaim the lease immediately with the same Node ID and [saved token](../deployment/operations.md#primary-election). Every claim starts a new term (`PrimaryTerm`), so even a returning Primary repeats the checks below.

## Revision Audit and Handoff

The new Primary checks whether the previous Primary is still active, even with synchronous writes. It contacts the previous Primary if it's still registered. If it doesn't know who was Primary, it checks all registered Peers in parallel.

- If the previous Primary reports `Active`, the election waits.
- If it's finishing pending writes, Netsy checks Revisions again afterwards.
- If it's unreachable, Netsy retries for 5 seconds or the time it takes to mark a Node `Degraded`, whichever is longer.

With quorum writes enabled, the Primary asks all registered Replicas for their latest Revision in parallel, even when it only needs a majority.

Only a `Healthy` Node can win. With quorum writes enabled, it must also have the highest reported Revision. If B is ahead of C but reports `Degraded`, C waits. Ties favour the current Primary, then the most recently started Replica.

While the checks fail, writes stay paused. In majority mode, the Primary steps aside once after 15 seconds so another Node can try to reach a majority.

### When another Node has newer data

In our example, C releases the lease and notifies B (`SendHandoverNotice`). B can try immediately. Other Nodes wait 7 seconds from resignation: one 5-second polling interval plus 2 seconds of grace. B still has to claim the lease and repeat the checks.

During [graceful shutdown](loading-startup.md#graceful-shutdown-signal-handling), the Primary stops accepting writes, uploads outstanding writes and gives the same head start to a `Healthy` Replica that's caught up, if one is available.

### When writes resume

The new Primary [checks SQLite against object storage](loading-startup.md#primary-from-starting-to-active), recovers missing Records and uploads newer local writes. In our example, B uploads the write that A acknowledged. Only then does B move from `Starting` to `Active` and accept new writes.

Once the Primary announces it is `Active`, Replicas open a `Follow` stream to [catch up](storage-replication.md#replica-catch-up). The Primary rejects older terms, so Replicas reconnect even if the same Node wins again.

## Service Discovery for Nodes

Netsy reads `nodes/{node_id}.json` to see who's registered and where to reach them. Registered Nodes can reconnect at the same addresses during an election. New Nodes wait for an `Active` Primary.

Each new registration gets a random `generation`, even if the Node ID and addresses are unchanged. A new Primary refreshes all registrations in parallel before the Revision audit. If any registration changes or disappears during the refresh, the Primary gives up the lease.

If `nodes/` is empty, the first Node to claim the lease registers itself. Otherwise, an unregistered Node must give up the lease. A separate file, `members.json`, keeps the Cluster ID and stable Member IDs. Netsy imports any [bootstrap snapshot](cluster-bootstrap.md) before creating it.

Nodes receive the [Cluster State](overview.md#cluster-state) when they register. They can request updates (`GetClusterState`) or receive them from the Primary (`PushClusterState`).

### Node Deregistration

Only an `Active` Primary can remove a Replica. Otherwise, a Node could win an election simply by waiting for unreachable Peers to time out.

The Primary removes a Replica on request or after 3 minutes of continuous degradation by default (`membership.deregistration_timeout`). Recovery resets the timer. Before adding or removing a Node, the Primary uploads buffered writes so the next election can safely use the new membership.

The Primary deletes only the version it wrote, using the S3 ETag or GCS object generation. If a Node rejoins before a delayed delete arrives, object storage rejects the old request.

The Primary closes the Replica's `Follow` stream and stops counting its Receipts. A returning Replica registers again on its next Heartbeat and keeps its Member ID.

## How Nodes check in

Each Replica sends a Heartbeat every second by default, either in a Receipt or on its own. The Primary tracks its own health locally.

By default, the Primary marks a Replica `Degraded` after two missed Heartbeats. A Replica marks itself `Degraded` if its Heartbeat fails even after one immediate retry. See [Storage & Replication](storage-replication.md) for how this affects writes.
