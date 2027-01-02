---
title: "Operations"
weight: 80
description: "Running a Netsy cluster with its guarantees and assumptions"
---

# Operations

## Change Cluster Settings

**Safe to change with a full Cluster restart:** `membership.*`, `replication.*`, `snapshot.*`, `compaction_interval`, `storage.class`, `storage.encryption` and `storage.kms_key_id`.

**Not safe to change in place:** `cluster_id`, `storage.provider`, `storage.bucket_name`, `storage.key_prefix`, the storage endpoint or the [election backend](config.md#election-backends) and its location. If Nodes use different leases, they can elect two Primaries.

### Restart the Cluster

1. Validate the proposed file with `netsy --validate /etc/netsy/config.jsonc`. Separately, check that every Node can immediately read old and new objects. Keep access to any encryption keys they need.
2. Pause writes from Clients and automatic Node replacements. [Scale down to zero](#scale-down-to-zero) using the **old settings**. Keep the disks.
3. Confirm the final Primary logged `drain_completed` with `result=success` and no registrations remain. Otherwise, recover with the old settings. **Never change quorum to bypass a failed election.**
4. Install and validate the same config on every Node. Start one Node, wait for `/readyz`, then start the others. Check `MemberList` and each Node's `/readyz` before resuming traffic and automation.

### Change one Node

For debug logging, Bind Addresses, or renewed certificates under the same CA, restart one Node at a time and wait for `/readyz` before continuing. Keep the same Node ID, SQLite data and private server token. If the data directory moves, move the entire directory while the Node is stopped.

Before changing Advertise Addresses, stop the Node gracefully and confirm its registration is gone. Update DNS, Clients and certificate SANs as needed. A replacement with an empty disk must use a new Node ID and matching certificates while the old ID is still registered.

## Scale Down to Zero

Stop one Node at a time. On graceful shutdown, the Netsy server exits with code `0` only after it confirms its registration is gone from `nodes/`. The Primary flushes outstanding writes before removing a registration. You can then discard that Node's local data.

Check the server process's exit status, not just whether `systemctl stop` succeeded. Wait for an `Active` Primary before stopping the next Node. After the last Node stops, confirm no registrations remain.

If a shutdown fails, keep the disks and recover with the original Nodes. Don't delete registrations to force an election or restore an individual SQLite backup into a running or recovering Cluster.

## Upgrade from v1

**Stop every v1 Node before starting any v2 Node.** The two versions use different elections. Install the v2 binary and validate the updated [configuration](config.md) on every Node. For Helm, follow the [Kubernetes upgrade steps](kubernetes.md#upgrade-from-v1).

Replace `elector` with `membership`. Move `heartbeat_interval` into it, keep `deregistration_timeout`, and choose one `degradation_count` for both membership and replication. Remove `replication.degradation_count` and `primary_prior_timeout`. If you used the example values, you can omit `membership` entirely.

## Primary Election

Netsy uses [s3lect](https://github.com/podplane/s3lect) to elect one Primary. Nodes check the Primary's health over HTTPS.

Set `NETSY_SERVER_TOKEN_PATH` to let a restarted Primary reclaim its lease immediately. **Never share the token between running instances.** The Helm chart uses `emptyDir` so the token survives a container restart but disappears when Kubernetes replaces the pod.

Every Primary [checks for missing writes](../design/leader-election.md#revision-audit-and-handoff) before accepting new ones. If a `Healthy` Replica has newer data, the Primary steps down and gives that Replica a seven-second head start.

## Keep Clocks in Sync

Netsy uses timestamps in the Primary lease to decide when another Node can take over. If a Node's clock runs too far ahead, it could take over while the previous Primary still considers its lease valid. Rejecting stale terms doesn't prevent this overlap.

Run Network Time Protocol (NTP) on every Node and use the same kind of time source throughout the Cluster. AWS and Google spread leap seconds over a day, while most public NTP servers jump by a second. Mixing the two can put otherwise synchronized clocks half a second apart.

Synchronized clocks are normally within milliseconds of each other. [s3lect assumes they're at most two seconds apart](https://github.com/podplane/s3lect#clock-synchronization). Alert when a Node loses sync or drifts more than a few hundred milliseconds.

Start Netsy only after the clock has synchronized. On systemd, use `After=time-sync.target` and enable a service that waits for synchronization, such as `systemd-time-wait-sync.service` for systemd-timesyncd or `chrony-wait.service` for chrony. The target alone doesn't wait for the clock to sync.

The Primary renews its 15-second lease every 5 seconds. After a crash, other Nodes wait 23 seconds from the last renewal: 15 for the lease, 3 for shutdown, and 5 for clock skew.

## Health Checks

Each Node serves etcd-compatible health endpoints, unencrypted, on `NETSY_BIND_HEALTH` (`:8080` by default):

- `/livez` passes while the Node can read its local database. Use it for liveness probes and auto-scaling group health checks.
- `/readyz` also requires a `Healthy` Node and an `Active` Primary. A Replica must catch up on its current `Follow` stream. Use this endpoint to decide whether a Node gets Client traffic.
- `/health` returns etcd's JSON and fails like `/readyz`. `/health?serializable=true` skips the Primary check, like `/livez`.

Add `?verbose` to `/livez` or `/readyz` to list each check, or `?exclude=<check>` to skip one. Don't point liveness or instance health checks at `/readyz` or plain `/health`: every Node fails them while the cluster elects a new Primary, so all of them would be restarted at once.

## Never Delete the Primary Lockfile While Running

Netsy stores the Primary lease at `leader/primary.json` in the bucket (under `key_prefix`, if set) or in the configured DynamoDB table or Firestore collection.

Each new Primary gets a higher term from that record. Deleting it resets the term counter and could let another Node acquire the lock while the previous Primary still holds a valid lease.

If you need to delete it, stop every Node first.

At startup, Netsy uses a separate key, `leader/primary.json.check`, to verify that the bucket and any separate election backend enforce conditional writes. This check leaves the Primary lease untouched.
