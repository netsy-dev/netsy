// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/podplane/adapters/coordination/awsdynamodb"
	"github.com/podplane/adapters/coordination/googlefirestore"
	"github.com/tailscale/hujson"
)

// ClusterConfig holds per-cluster settings parsed from a JSONC config file.
type ClusterConfig struct {
	ClusterID          string            `json:"cluster_id"`
	Storage            StorageConfig     `json:"storage"`
	Election           ElectionConfig    `json:"election"`
	Membership         MembershipConfig  `json:"membership"`
	Replication        ReplicationConfig `json:"replication"`
	Snapshot           SnapshotConfig    `json:"snapshot"`
	CompactionInterval Duration          `json:"compaction_interval"`
}

const (
	ElectionObjectStorage   = "object-storage"
	ElectionAWSDynamoDB     = "aws-dynamodb"
	ElectionGoogleFirestore = "google-firestore"
)

// ElectionConfig selects the data store used for leader election. Each Cluster
// needs its own bucket prefix, table or collection because the lease key is fixed.
type ElectionConfig struct {
	Backend         string                 `json:"backend"`
	AWSDynamoDB     awsdynamodb.Config     `json:"aws_dynamodb"`
	GoogleFirestore googlefirestore.Config `json:"google_firestore"`
}

type StorageConfig struct {
	Provider   string `json:"provider"` // "s3" or "gcs", default "s3"
	BucketName string `json:"bucket_name"`
	KeyPrefix  string `json:"key_prefix"`
	Class      string `json:"class"`      // default "STANDARD"
	Encryption string `json:"encryption"` // default "provider-managed"
	KMSKeyID   string `json:"kms_key_id"`
}

// MembershipConfig controls Heartbeat frequency and when the Primary marks
// a Replica Degraded or removes it from the Cluster.
type MembershipConfig struct {
	HeartbeatInterval     Duration `json:"heartbeat_interval"`
	DegradationCount      int      `json:"degradation_count"`
	DeregistrationTimeout Duration `json:"deregistration_timeout"`
}

// DegradationWindow is how long membership and replication tolerate silence.
func (m MembershipConfig) DegradationWindow() time.Duration {
	return time.Duration(m.DegradationCount) * m.HeartbeatInterval.Duration
}

type ReplicationConfig struct {
	Quorum      *int              `json:"quorum"` // default -1; 0 = disabled, -1 = majority, positive = static
	ChunkBuffer ChunkBufferConfig `json:"chunk_buffer"`
}

type ChunkBufferConfig struct {
	ThresholdSizeMB int      `json:"threshold_size_mb"`
	ThresholdAge    Duration `json:"threshold_age"`
}

type SnapshotConfig struct {
	ThresholdRecords    int64 `json:"threshold_records"`     // default 10000
	ThresholdSizeMB     int64 `json:"threshold_size_mb"`     // default 10000
	ThresholdAgeMinutes int64 `json:"threshold_age_minutes"` // default 0

	CleanupBatchSize     int      `json:"cleanup_batch_size"`     // default 250
	CleanupBatchInterval Duration `json:"cleanup_batch_interval"` // default "1s"
	CleanupRetryInterval Duration `json:"cleanup_retry_interval"` // default "1m"

	// CleanupStrategy controls how chunk cleanup discovers keys to delete:
	//   "auto"   - direct deletion when the storage backend supports native
	//              bulk delete, otherwise list first (default)
	//   "list"   - always list existing chunk keys before deleting. Required
	//              for versioned S3 buckets, where deleting a nonexistent
	//              key still creates a delete marker.
	//   "direct" - compute and delete every revision key in range without
	//              listing first. Cheaper on backends where list costs more
	//              than delete (e.g. S3), at the cost of more delete calls
	//              under batched/async chunk writes.
	CleanupStrategy string `json:"cleanup_strategy"` // default "auto"
}

// LoadClusterConfig reads a JSONC config file, converts it to JSON, and unmarshals it.
func LoadClusterConfig(path string) (ClusterConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return ClusterConfig{}, fmt.Errorf("failed to read config file %s: %w", path, err)
	}

	data, err = hujson.Standardize(data)
	if err != nil {
		return ClusterConfig{}, fmt.Errorf("failed to parse config file %s: %w", path, err)
	}

	var cc ClusterConfig
	if err := json.Unmarshal(data, &cc); err != nil {
		return ClusterConfig{}, fmt.Errorf("failed to parse config file %s: %w", path, err)
	}

	// Apply defaults
	if cc.Election.Backend == "" {
		cc.Election.Backend = ElectionObjectStorage
	}
	if cc.Storage.Provider == "" {
		cc.Storage.Provider = "s3"
	}
	if cc.Storage.Class == "" {
		cc.Storage.Class = "STANDARD"
	}
	if cc.Storage.Encryption == "" {
		cc.Storage.Encryption = "provider-managed"
	}
	if cc.Membership.HeartbeatInterval.Duration == 0 {
		cc.Membership.HeartbeatInterval.Duration = time.Second
	}
	if cc.Membership.DegradationCount == 0 {
		cc.Membership.DegradationCount = 2
	}
	if cc.Membership.DeregistrationTimeout.Duration == 0 {
		cc.Membership.DeregistrationTimeout.Duration = 3 * time.Minute
	}
	if cc.Replication.Quorum == nil {
		defaultQuorum := -1
		cc.Replication.Quorum = &defaultQuorum
	}
	if cc.Snapshot.ThresholdRecords == 0 {
		cc.Snapshot.ThresholdRecords = 10000
	}
	if cc.Snapshot.ThresholdSizeMB == 0 {
		cc.Snapshot.ThresholdSizeMB = 10000
	}
	if cc.Snapshot.CleanupBatchSize == 0 {
		cc.Snapshot.CleanupBatchSize = 250
	}
	if cc.Snapshot.CleanupBatchInterval.Duration == 0 {
		cc.Snapshot.CleanupBatchInterval.Duration = time.Second
	}
	if cc.Snapshot.CleanupRetryInterval.Duration == 0 {
		cc.Snapshot.CleanupRetryInterval.Duration = time.Minute
	}
	if cc.Snapshot.CleanupStrategy == "" {
		cc.Snapshot.CleanupStrategy = "auto"
	}
	switch cc.Snapshot.CleanupStrategy {
	case "auto", "list", "direct":
	default:
		return ClusterConfig{}, fmt.Errorf("invalid snapshot.cleanup_strategy %q: must be auto, list, or direct", cc.Snapshot.CleanupStrategy)
	}

	return cc, nil
}
