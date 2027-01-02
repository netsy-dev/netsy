---
title: "Startup and Shutdown"
weight: 50
description: "How Nodes recover data, start serving writes, and shut down safely"
---

# Startup and Shutdown

## Health: From Loading to Healthy

Every Node starts in `Loading`. Before serving Client requests, it:

1. Checks its certificates against the Node ID, Cluster ID and Advertise Addresses. It opens SQLite, creates the schema if needed and rejects an incompatible schema version.
2. [Registers with the Primary](leader-election.md#service-discovery-for-nodes), retrying if the Primary changes or isn't ready. The Primary registers itself locally.
3. Restores the latest snapshot and subsequent chunks, even if SQLite already contains Records. Clients see only consecutive, confirmed Revisions. The Node keeps later Records for the election because the previous Primary may have acknowledged them before uploading them.
4. If a remote Primary is ready, opens `Follow` and [catches up on missed Records](storage-replication.md#replica-catch-up). `CaughtUp` supplies the Committed Revision and Compaction Revision. The Node saves any nonzero Compaction Revision before serving Watches.

Without a ready remote Primary, the Node uses its local Compaction Revision. If the `compactions` table is empty, it derives that value from consecutive compacted rows.

The Node can now report `Healthy` and participate in the election. This lets the whole Cluster restart while the Primary is still collecting Revisions. A Replica passes `/readyz` only after it catches up on the current stream.

### Primary: From Starting to Active

While `Starting`, the Primary keeps membership fixed and accepts no writes. If a Replica wins the [Revision audit](leader-election.md#revision-audit-and-handoff), the Primary steps down. If the Primary wins, it runs these checks:

1. Compare SQLite with the latest snapshot and chunks. Recover missing Records and check for gaps.
2. Upload local Records beyond the last Revision in object storage. These can include writes the previous Primary acknowledged but never uploaded.
3. Set the Committed Revision to the latest local Revision. This can commit [tentative Records](failure-scenarios.md#scenario-8-primary-crashes-after-quorum-rollback-tentative-record) from a failed write.

Only then does the Primary become `Active` and accept writes and `Follow` streams.

## Graceful Shutdown (Signal Handling)

`SIGTERM` or `SIGINT` interrupts registration and catch-up during startup. Once the Node is serving, shutdown depends on its role. The server exits with code `0` only after confirming its registration is gone. Otherwise, [keep its disk for recovery](../deployment/operations.md#scale-down-to-zero).

### Replica Shutdown

The Replica stops following the Primary, marks itself `Degraded` and asks the Primary to remove its registration. It checks object storage even if the reply never arrives.

### Primary Shutdown

The `Active` Primary enters `Draining`, stops accepting writes and flushes buffered Records to object storage while renewing its lease. If the flush fails, it exits without removing its registration.

Only the Primary can remove a registration, so it checks its lease and deletes its own registration **before resigning**. Once the delete succeeds, the Primary marks itself `Degraded` and resigns. If a `Healthy` Replica has caught up, it gets a [head start](leader-election.md#revision-audit-and-handoff) in the election.

If the delete times out, the Primary exits with an error. A delayed delete can't remove a [registration the next Primary has refreshed](leader-election.md#node-deregistration).
