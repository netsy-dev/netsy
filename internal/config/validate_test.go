// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"strings"
	"testing"
	"time"
)

// TestValidateHeartbeatInterval checks both bounds independently of the
// timeout for contacting the previous Primary.
func TestValidateHeartbeatInterval(t *testing.T) {
	var cfg Config
	cfg.NodeID, cfg.ClusterID = "node-a", "test-cluster"
	cfg.Storage.BucketName, cfg.Storage.Provider = "test-bucket", "s3"
	cfg.Storage.Class, cfg.Storage.Encryption = "STANDARD", "provider-managed"
	cfg.Replication.Quorum = new(int)
	cfg.Replication.DegradationCount = 2
	cfg.Elector.DegradationCount = 2
	cfg.Elector.PrimaryPriorTimeout.Duration = 15 * time.Second

	for _, tc := range []struct {
		interval time.Duration
		valid    bool
	}{
		{0, false},
		{time.Second, true},
		{5 * time.Second, true},
		{5*time.Second + time.Nanosecond, false},
	} {
		cfg.HeartbeatInterval.Duration = tc.interval
		err := cfg.Validate()
		if tc.valid && err != nil {
			t.Errorf("heartbeat_interval %s: %v", tc.interval, err)
		}
		if !tc.valid && (err == nil || !strings.Contains(err.Error(), "heartbeat_interval")) {
			t.Errorf("heartbeat_interval %s: want heartbeat_interval error, got %v", tc.interval, err)
		}
	}
}
