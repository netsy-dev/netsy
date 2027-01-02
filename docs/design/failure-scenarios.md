---
title: "Failure Scenarios"
weight: 60
description: "When writes resume and which copies of the data matter during recovery"
---

# Failure Scenarios & Data Integrity

Below you will find a list of failure scenarios at various cluster sizes with an explanation of how each quorum configuration handles them.

It serves as a reference for operators choosing a quorum setting, and as a validation of the system design.

## Quorum Configurations

- **`0` (Disabled)**: all writes synchronous to object storage. No quorum transactions.
- **`-1` (Majority - Default)**: Replica Receipts required = `floor(N/2)` where N = registered Nodes, with the Primary's own durable SQLite commit counting as one majority participant.
- **`2` (Static)**: exactly 2 Replica Receipts required regardless of cluster size.

See [Quorum Configuration](storage-replication.md#quorum-configuration) for full details.

During the [Revision audit](leader-election.md#revision-audit-and-handoff), the new Primary counts itself. Majority quorum requires a majority of registered Nodes to respond. Static quorum requires all of them, including the previous Primary. Only an `Active` Primary can [deregister a Node](leader-election.md#node-deregistration), so waiting for the deregistration timeout won't unblock an election.

---

## Scenario 1: Primary Crashes, All Replicas Healthy

The Primary process crashes unexpectedly. All Replicas are healthy and reachable.

Another Node can claim the lease 23 seconds after the last renewal. Writes resume once the new Primary completes the Revision audit, any necessary handoff, and preflight.

| | `0` (Disabled) | `-1` (Majority) | `2` (Static) |
|---|---|---|---|
| **3-node cluster** | All data in object storage. No Replica Receipts required. No data loss. | 1 Replica has receipted every committed quorum write alongside the Primary. Both surviving Nodes form a majority. No data loss. | Both Replicas have receipted every committed quorum write. Election blocks until the crashed Node recovers. No data loss. |
| **5-node cluster** | Same as above. No data loss. | 2 Replicas have receipted every committed quorum write. The audit needs 3 of the 4 surviving Nodes. No data loss. | 2 Replicas have receipted Records, others may not. Election blocks until the crashed Node recovers. No data loss. |
| **7-node cluster** | Same as above. No data loss. | 3 Replicas have receipted every committed quorum write. The audit needs 4 of the 6 surviving Nodes. No data loss. | Only 2 Replica Receipts required, compared with 3 for majority. Election blocks until the crashed Node recovers. No data loss. |
| **Operator action** | None | None | Restart the crashed Node with its original data. |

---

## Scenario 2: Primary Crashes, One Replica Partitioned

The Primary crashes. One Replica is network-partitioned from the remaining Replicas.

| | `0` (Disabled) | `-1` (Majority) | `2` (Static) |
|---|---|---|---|
| **3-node cluster** | Object storage has all data. No data loss. | Only 1 Node is reachable. Election blocks until a second Node responds. No data loss while the original majority is required. | Both Replicas receipted every committed quorum write. Election blocks until all registered Nodes respond. No data loss. |
| **5-node cluster** | Same as above. No data loss. | The 3 remaining reachable Replicas form a majority. No data loss. | 2 Replica Receipts were enough to commit a quorum write, but all 5 Nodes must respond during election. |
| **7-node cluster** | Same as above. No data loss. | 5 Replicas remain reachable. The audit needs 4. No data loss. | Same as above, but all 7 Nodes must respond during election. |
| **Operator action** | None | In a 3-node cluster, restore contact with a second Node. | Restore connectivity and restart the crashed Node. |

---

## Scenario 3: Primary + One Replica Crash Simultaneously

The Primary and one Replica both crash at the same time (e.g. shared rack failure).

| | `0` (Disabled) | `-1` (Majority) | `2` (Static) |
|---|---|---|---|
| **3-node cluster** | Object storage has all data. Sole surviving Node elected. No data loss. | Majority = 1 Replica Receipt. The two crashed Nodes may hold the only copies of the latest write. Election blocks until the crashed Replica or old Primary restarts. | Must contact all Nodes. Election blocks until both crashed Nodes restart. No data loss if they recover (durable SQLite). |
| **5-node cluster** | Same as above. No data loss. | Majority = 2 Replica Receipts. One crashed Replica may have been one of the two that receipted, but at least one receipted Replica remains reachable. The 3 surviving Nodes form a majority. No data loss. | Must contact all Nodes. Election blocks until both crashed Nodes restart. No data loss if they recover. |
| **Operator action** | None | 3-node: restart either crashed Node with its original data. 5-node: none. | Restart both crashed Nodes with their original data. |

---

## Scenario 4: Node's Disk Physically Destroyed

A Node's VM is terminated with ephemeral storage - all local data (SQLite) is permanently lost.

| | `0` (Disabled) | `-1` (Majority) | `2` (Static) |
|---|---|---|---|
| **3-node cluster** | Object storage has all data. No data loss. | If the destroyed Node was the single receipted Replica for the latest committed write, the Primary still has the data and the cluster can continue. No immediate data loss. | Both Replicas must receipt each quorum write. Losing one disk leaves two copies. No data loss. |
| **5-node cluster** | Same as above. No data loss. | If the destroyed Node was one of the 2 receipted Replicas, the other receipted Replica and the Primary still have the data. No data loss. | If the destroyed Node was one of only 2 that receipted, the other receipted Replica still has it. No data loss. |
| **Operator action** | Allow the Active Primary to deregister the lost Node. | Same as disabled quorum. | If the Primary is still Active, it can deregister the lost Replica. Otherwise, the missing Node blocks election. |

**Do not reuse a registered Node's ID with an empty disk during failover.** The audit assumes each returning Node kept its SQLite data.

---

## Scenario 5: Primary Partitioned from Replicas (But Has Object Storage Access)

The Primary loses connectivity to all Replicas, but can still reach object storage and the election backend.

As long as the Primary renews its lease, no other Node can replace it. Clients that can reach the Primary can still write.

| | `0` (Disabled) | `-1` (Majority) | `2` (Static) |
|---|---|---|---|
| **All cluster sizes** | The Primary continues synchronous writes to object storage. No data loss. | The Primary falls back to synchronous writes to object storage when it loses quorum. An in-flight quorum write may time out and need a retry. No data loss. | Same as majority quorum. No data loss. |
| **Operator action** | Restore connectivity if clients cannot reach the Primary. | Same as disabled quorum. | Same as disabled quorum. |

---

## Scenario 6: Scaling Down Without Graceful Shutdown

An operator or auto-scaler terminates a Node's VM without allowing graceful deregistration.

If the terminated Node was the Primary, see Scenario 1. If it was a Replica, the `Active` Primary flushes buffered writes before removing it after `membership.deregistration_timeout` (3 minutes by default).

| | `0` (Disabled) | `-1` (Majority) | `2` (Static) |
|---|---|---|---|
| **3-node cluster** | Object storage has all data. No data loss. | N drops from 3 to 2 after deregistration. Majority remains 1 Replica Receipt, and the remaining Replica is still enough for quorum writes. No data loss. | Only 1 Replica remains. The Primary falls back to synchronous writes to object storage. |
| **5-node cluster** | Same as above. No data loss. | After deregistration, N drops from 5 to 4, majority stays at 2 Replica Receipts. If 3 Replicas remain, quorum is still achievable. No data loss. | The 3 remaining Replicas can still provide 2 Receipts. |
| **Operator action** | Prefer [graceful shutdown](loading-startup.md#graceful-shutdown-signal-handling). | Same as disabled quorum. | If the Primary crashes before deregistration, the missing Replica blocks election. |

---

## Scenario 7: Primary Crashes + Two Replicas' Disks Destroyed

The Primary crashes and two Replicas have their VMs terminated with ephemeral storage (disks lost). If the Primary were still alive, it would hold all data in its own SQLite and no election would be needed — this scenario is only relevant when the Primary also fails (3 Nodes failing at once, including the Primary, is not likely).

| | `0` (Disabled) | `-1` (Majority) | `2` (Static) |
|---|---|---|---|
| **5-node cluster** | Object storage has all data (all writes were synchronous). No data loss. | Majority = 2 Replica Receipts. If the two destroyed Replicas were the only two that receipted the latest committed write and the Primary crashed before flushing to object storage, its disk holds the only copy. Only 2 Nodes remain reachable, so election blocks. | 2 Receipts required. Both destroyed Replicas could be the only 2 that receipted a Record. The Primary's disk may hold the only copy. Election blocks. |
| **7-node cluster** | Same as above. No data loss. | Majority = 3 Replica Receipts. Two destroyed Replicas may have been 2 of the 3 that receipted, but 1 receipted Replica is still alive with the data. The 4 surviving Nodes form a majority. No data loss. | Same as 5-node: 2 Receipts required, both destroyed Replicas could be the only 2 that receipted. Election blocks. |
| **Operator action** | None required for election. | 5-node: recover the Primary's disk and restart it. 7-node: none required for election. | Recover the Primary's disk. Restarting it alone cannot satisfy the audit while the two destroyed Nodes remain registered. |

If no copy survives and the write never reached object storage, the data is lost.

---

## Scenario 8: Primary Crashes After Quorum Rollback (Tentative Record)

The Primary sends a record to Replicas, but quorum is not met. The Primary rolls back the transaction, then crashes before retrying. One Replica has stored the tentative record (above `committed_revision`), the others have not.

Example: 3-node cluster, Primary A sends revision 57 to B and C. B commits revision 57 to SQLite, but its Receipt never reaches A. C does not commit it. Quorum is therefore not met from A's point of view. A rolls back, then crashes. B has revision 57 (tentative), C has revision 56. `committed_revision` remains at 56.

| | `0` (Disabled) | `-1` (Majority) | `2` (Static) |
|---|---|---|---|
| **3-node cluster** | N/A — quorum is disabled, all writes are synchronous to object storage. The Primary would not have sent a quorum transaction. | B has tentative revision 57, C has revision 56. Both must respond to form a majority. If both are Healthy, B wins. During preflight, B uploads revision 57 to object storage and sets `committed_revision` to 57. | Election waits for A to restart. If B is still Healthy and has the highest Revision, it can become Primary and commit the tentative Record. |
| **5-node cluster** | N/A | B has tentative revision 57. If B responds to the audit and is Healthy, it wins. If a majority responds without B, a Node at Revision 56 can win and later replace B's tentative Record during replication. | All registered Nodes must respond, including A and B. Same tentative-record outcome as in the 3-node cluster. |
| **7-node cluster** | N/A | Same as 5-node. A majority can form without B. | Same as 5-node. |
| **Operator action** | None | None | Restart the crashed Node. |

**A failed request can still take effect.** Check the stored value or use a conditional transaction before retrying a write that must happen only once.

---

## Summary

| Quorum | Safety | Availability During Failure | Operator Burden |
|---|---|---|---|
| `0` (Disabled) | Strongest - object storage has every committed write | Highest - no Replica Revisions needed for election | Lowest |
| `-1` (Majority) | Strong - write and election majorities overlap while registered Nodes retain their data | High - only needs majority of Nodes for election | Low - auto-deregistration handles most cases while the Primary is Active |
| Static (e.g. `2`) | Depends on value vs cluster size - data loss possible if the only Nodes with a record have disks destroyed | Lowest - requires all Nodes contactable for election | Restore contact with every registered Node before writes can resume after a Primary crash. |
