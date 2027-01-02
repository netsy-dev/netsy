---
title: "Configuration"
weight: 10
description: "Netsy configuration reference — environment variables and cluster config file"
---

# Configuration

Netsy configuration is split into three tiers:

- **Per-node settings** are unique to each Node (identity, addresses, TLS cert paths). Set via environment variables only.
- **Per-cluster settings** are identical across all Nodes (cluster behaviour, storage, thresholds). Set via a shared config file, pointed at by the `NETSY_CONFIG` env var or `--config` flag.
- **Object storage connectivity** may additionally be configured via SDK-specific environment variables. These follow the standard conventions of the cloud provider SDK.

### Validating a Config File

Use `--validate` to check a config file without starting the server:

```bash
netsy --validate /etc/netsy/config.jsonc
```

Exits with code `0` and a success message if valid, or code `1` with error details if invalid.

## Validation Rules

- Both `cluster_id` and `node_id` must be lowercase alphanumeric characters and hyphens only, with no leading, trailing, or consecutive hyphens, and a maximum of 32 characters.
- `membership` is optional. Omitted or zero values use the defaults below. The Heartbeat interval cannot exceed `5s`. The Primary renews its lease separately.
- `replication.chunk_buffer.threshold_age` must be a positive duration, such as `"1m"`, when `replication.quorum` is not `0` — without a time-based flush, a low-write cluster could hold unflushed data in memory indefinitely

## Per-Node Settings (environment variables)

Unique to each Node — identity, network addresses, TLS certificate paths, and data directory.

| Env Var | Default | Description |
|---|---|---|
| `NETSY_CONFIG` | — | Path to cluster config file (required unless `--config` is specified) |
| `NETSY_NODE_ID` | — | Node identifier (must match CN in TLS certificates) |
| `NETSY_BIND_CLIENT` | `:2378` | Bind Address for the Client API |
| `NETSY_ADVERTISE_CLIENT` | — | Advertise Address for the Client API |
| `NETSY_BIND_PEER` | `:2381` | Bind Address for the Peer API |
| `NETSY_ADVERTISE_PEER` | — | Advertise Address for the Peer API |
| `NETSY_BIND_ELECTION` | `:8443` | Bind Address for s3lect's HTTPS server |
| `NETSY_ADVERTISE_ELECTION` | — | Advertise Address for s3lect's HTTPS server |
| `NETSY_BIND_HEALTH` | `:8080` | Bind Address for the HTTP health endpoint |
| `NETSY_TLS_CA_CERT` | — | CA certificate path (single CA for all cluster TLS certs) |
| `NETSY_TLS_SERVER_CERT` | — | Server TLS certificate path |
| `NETSY_TLS_SERVER_KEY` | — | Server TLS private key path |
| `NETSY_TLS_CLIENT_CERT` | — | Client TLS certificate path |
| `NETSY_TLS_CLIENT_KEY` | — | Client TLS private key path |
| `NETSY_DATA_DIR` | `/var/lib/netsy` | Data directory path |
| `NETSY_SERVER_TOKEN_PATH` | — | Token file for immediate lease recovery after a restart. Netsy creates it if missing. Keep it private to one instance. If unset, each process gets a fresh token. |
| `NETSY_DEBUG` | `false` | Enable verbose output |

## Per-Cluster Settings (config file)

All Nodes in a Cluster must use the same config file. **Rolling changes to Cluster settings are unsupported.** Follow the [safe change procedure](operations.md#change-cluster-settings), especially before changing quorum or storage settings.

### Per-Node Address Example

Choose Advertise Addresses that other Nodes and Clients can reach.

IPv4 example:

```bash
export NETSY_ADVERTISE_CLIENT="172.16.0.1:2378"
export NETSY_ADVERTISE_PEER="172.16.0.1:2381"
export NETSY_ADVERTISE_ELECTION="172.16.0.1:8443"
```

IPv6 example:

```bash
export NETSY_ADVERTISE_CLIENT="[2001:db8::10]:2378"
export NETSY_ADVERTISE_PEER="[2001:db8::10]:2381"
export NETSY_ADVERTISE_ELECTION="[2001:db8::10]:8443"
```

### Config File Format

The config file uses [JSONC](https://jsonc.org) (JSON with Comments). Point Netsy at it with:

```bash
export NETSY_CONFIG=/etc/netsy/config.jsonc
# or
netsy --config /etc/netsy/config.jsonc
```

### Config File Example

```jsonc
{
  // Cluster identity — must match the Organization (O) field in TLS certificates
  "cluster_id": "my-cluster",

  // Object storage configuration
  "storage": {
    "provider": "s3",       // "s3" or "gcs"
    "bucket_name": "my-netsy-bucket",
    "key_prefix": "",       // optional prefix for all object storage keys
    "class": "STANDARD",    // S3: STANDARD, STANDARD_IA, or INTELLIGENT_TIERING; GCS: STANDARD only
    "encryption": "provider-managed" // or "customer-managed"
    // "kms_key_id": ""     // only needed when using customer-managed encryption
  },

  // Data store used for leader election (optional)
  "election": {
    "backend": "object-storage" // or "aws-dynamodb" or "google-firestore"
  },

  // Node health and membership (optional, defaults shown)
  "membership": {
    "heartbeat_interval": "1s",       // how often each Replica sends a Heartbeat to the Primary
    "degradation_count": 2,           // consecutive missed Heartbeats before the Primary marks a Node Degraded
    "deregistration_timeout": "3m"    // how long a Node must stay Degraded before the Primary deregisters it
  },

  // Replication stream between Primary and Replicas
  "replication": {
    "quorum": -1,                     // -1 = majority, 0 = disabled (sync to object storage), positive int = static
    // Buffer for async object storage writes
    "chunk_buffer": {
      "threshold_size_mb": 4,         // flush chunk buffer to object storage when it exceeds this size
      "threshold_age": "1m"           // flush chunk buffer to object storage after this duration
    }
  },

  // Snapshot creation thresholds
  "snapshot": {
    "threshold_records": 10000,       // create snapshot after N records since last snapshot
    "threshold_size_mb": 10000,       // create snapshot when chunks exceed N MB
    "threshold_age_minutes": 0,       // create snapshot after N minutes since last snapshot (0 = disabled)
    "cleanup_batch_size": 250,        // chunk objects deleted per cleanup batch after a snapshot
    "cleanup_batch_interval": "1s",   // pause between cleanup batches
    "cleanup_retry_interval": "1m",   // wait before retrying a cleanup run that failed
    "cleanup_strategy": "auto"        // how cleanup finds chunks to delete: auto, list, or direct
  },

  // How often the Primary schedules compaction across all Nodes
  "compaction_interval": "5m"
}
```

GCS example:

```jsonc
{
  "cluster_id": "my-cluster",
  "storage": {
    "provider": "gcs",
    "bucket_name": "my-netsy-bucket",
    "key_prefix": "",
    "class": "STANDARD",
    "encryption": "customer-managed",
    "kms_key_id": "projects/my-project/locations/global/keyRings/netsy/cryptoKeys/main"
  }
}
```

### Config File Reference

| Config Key | Default | Description |
|---|---|---|
| `cluster_id` | — | Cluster identifier; validated against TLS cert Organization (O) field |
| `storage.provider` | `s3` | Object storage provider (`s3` or `gcs`) |
| `storage.bucket_name` | — | Object storage bucket name |
| `storage.key_prefix` | — | Object storage key prefix |
| `storage.class` | `STANDARD` | Provider-specific storage class |
| `storage.encryption` | `provider-managed` | Encryption mode: `provider-managed` or `customer-managed` |
| `storage.kms_key_id` | — | KMS key identifier/resource when using `customer-managed` encryption |
| `election.backend` | `object-storage` | [Data store used for leader election](#election-backends) |
| `membership.heartbeat_interval` | `1s` | How often a Replica reports its health to the Primary. Maximum: `5s`. |
| `membership.degradation_count` | `2` | Consecutive missed Heartbeats before the Primary marks a Replica `Degraded` and excludes it from write quorum. |
| `membership.deregistration_timeout` | `3m` | How long a Node must stay Degraded before removal. Recovery resets the timer. |
| `replication.quorum` | `-1` | `-1` (majority), `0` (disabled), positive integer (static). Static quorum requires every registered Node to respond during elections. |
| `replication.chunk_buffer.threshold_size_mb` | — | Chunk Buffer size-based flush threshold |
| `replication.chunk_buffer.threshold_age` | — | Time before flushing the Chunk Buffer. Set a positive duration such as `1m` when `replication.quorum` is nonzero. |
| `snapshot.threshold_records` | `10000` | Snapshot after N records |
| `snapshot.threshold_size_mb` | `10000` | Snapshot when chunks exceed N MB |
| `snapshot.threshold_age_minutes` | `0` | Snapshot after N minutes (`0` = disabled) |
| `snapshot.cleanup_batch_size` | `250` | Chunk objects deleted per batch when cleaning up Chunk files covered by a Snapshot |
| `snapshot.cleanup_batch_interval` | `1s` | Pause between cleanup batches, to keep deletes from competing with Chunk writes |
| `snapshot.cleanup_retry_interval` | `1m` | Wait before retrying a cleanup run in which any delete failed, so it is retried even when no new Snapshot arrives |
| `snapshot.cleanup_strategy` | `auto` | `list` lists Chunk files before deleting them; `direct` deletes computed Chunk keys without listing; `auto` uses `direct` when the backend supports bulk delete, else `list`. Use `list` on versioned buckets, where deleting a missing key still creates a delete marker |
| `compaction_interval` | — | Compaction scheduling interval |

If a Replica misses a Receipt deadline, the Primary can exclude it from write quorum immediately, even if its Heartbeats are current. This alone doesn't start the deregistration timer.

### Election Backends

Omit `election` to keep the Primary lease in the Cluster's bucket (`leader/primary.json`). You can also store the lease in DynamoDB or Firestore. Everything else stays in the bucket.

**Every Node in a Cluster must use the same lease.** Switching backends during a rolling update or using a fallback can leave you with two Primaries.

| `election.backend` | Required settings | Optional settings |
|---|---|---|
| `object-storage` (default) | None beyond `storage` | None |
| [`aws-dynamodb`](aws.md#leader-election-with-dynamodb) | `aws_dynamodb.table` | `aws_dynamodb.region`, `aws_dynamodb.profile`, `aws_dynamodb.endpoint` |
| [`google-firestore`](gcp.md#leader-election-with-firestore) | `google_firestore.project`, `google_firestore.collection` | `google_firestore.database` |

Put these settings under `election`. Give each Cluster its own table or collection. `storage.key_prefix` applies only to the bucket.

### Object Storage Connectivity (env vars)

Additional to the cluster-wide object storage configuration, provider SDK environment variables may be used.

#### S3 / AWS

S3-compatible providers must enforce `If-Match` on both `PutObject` and `DeleteObject`, and `If-None-Match` on `PutObject`. Otherwise, a delayed delete can remove a [newer Node registration](../design/leader-election.md#node-deregistration).

| Env Var | Default | Description |
|---|---|---|
| `AWS_ENDPOINT_URL` | — | Custom endpoint for all AWS services. Use `AWS_ENDPOINT_URL_S3` for S3 alone. |
| `AWS_ACCESS_KEY_ID` | — | AWS access key ID |
| `AWS_SECRET_ACCESS_KEY` | — | AWS secret access key |
| `AWS_SESSION_TOKEN` | — | AWS session token |
| `AWS_DEFAULT_REGION` | — | AWS region if not set by `AWS_REGION` |
| `AWS_ROLE_ARN` | — | IAM role ARN Netsy assumes for S3 access |
| `AWS_ROLE_SESSION_NAME` | `netsy-session` | Session name for IAM role |
| `AWS_S3_USE_PATH_STYLE` | `false` | Path-style S3 addressing (for MinIO) |

#### GCS / GCP

Prefer Application Default Credentials (ADC). On GCE/GKE this usually means using the attached service account or workload identity. Outside GCP, point the SDK at a service-account JSON file.

| Env Var | Default | Description |
|---|---|---|
| `GOOGLE_APPLICATION_CREDENTIALS` | — | Path to a GCP service-account JSON credentials file |

### Provider Notes

- For `storage.provider = "s3"`, use `STANDARD`, `STANDARD_IA` or `INTELLIGENT_TIERING`. Set `storage.kms_key_id` to an AWS KMS key ID or ARN if you manage the key.
- For `storage.provider = "gcs"`, use `STANDARD`. Set `storage.kms_key_id` to the full Cloud KMS key resource if you manage the key.
- `storage.encryption = "provider-managed"` uses the cloud provider's default server-side encryption.
- `storage.encryption = "customer-managed"` requires `storage.kms_key_id`.
