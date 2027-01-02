---
title: "Cluster State Bootstrap"
weight: 35
description: "Starting a new Cluster from a bootstrap.netsy snapshot"
---

# Cluster State Bootstrap

To start a new Cluster with existing data, put a Netsy snapshot named `bootstrap.netsy` in object storage before starting the first Node.

## When Netsy Uses It

The Primary looks for `bootstrap.netsy` only if `members.json` is missing. Once `members.json` exists, the Cluster is initialised and Netsy ignores `bootstrap.netsy`.

## Promotion Before Cluster Initialisation

Before any Node imports the snapshot into SQLite, the first Primary:

1. reads `bootstrap.netsy` if present;
2. validates it as a `KIND_SNAPSHOT` Netsy data file;
3. checks the CRCs for each Record and the file footer;
4. checks that Revisions start at `1` and have no gaps;
5. checks that Revision `1` contains Netsy's internal `_netsy` Record;
6. refuses to continue if normal durable history already exists under `chunks/` or under a different `snapshots/<revision>.netsy` key;
7. saves the snapshot under its last Revision:

   ```text
   snapshots/<zero-padded-last-revision>.netsy
   ```

8. only after that snapshot exists, writes `members.json`.

Only the Primary reads `bootstrap.netsy`. During [startup](loading-startup.md), both the Primary and Replicas load the latest snapshot from `snapshots/` into SQLite and replay any subsequent Chunks.

The `Starting` Primary completes bootstrap before the [Revision audit](leader-election.md#revision-audit-and-handoff) and preflight. If the Primary crashes during startup, what happens next depends on which files it wrote:

- If it hadn't saved the snapshot yet, the next Primary starts again from `bootstrap.netsy`.
- If it saved the snapshot but hadn't written `members.json`, the next Primary reuses the snapshot only if it matches `bootstrap.netsy` exactly.
- If it wrote `members.json`, the Cluster is initialised. Netsy ignores `bootstrap.netsy` and loads `snapshots/` and `chunks/` as usual.

## Where to Put the Bootstrap Snapshot

Before starting the first Node, upload `bootstrap.netsy` to the root of the new Cluster's bucket or under its configured `storage.key_prefix`. For example, if the prefix is `my-cluster/`, upload it as `my-cluster/bootstrap.netsy`.

Choose a location with no existing Netsy data. If `members.json` already exists, Netsy ignores `bootstrap.netsy`. If `members.json` is missing but Netsy finds Chunks or a conflicting snapshot, it refuses to import the file.
