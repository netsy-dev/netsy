// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestLoadClusterConfigMembership checks membership defaults and overrides.
func TestLoadClusterConfigMembership(t *testing.T) {
	for _, tc := range []struct {
		data string
		want MembershipConfig
	}{
		{`{}`, MembershipConfig{Duration{time.Second}, 2, Duration{3 * time.Minute}}},
		{`{"membership":{"heartbeat_interval":"2s","degradation_count":3,"deregistration_timeout":"4m"}}`,
			MembershipConfig{Duration{2 * time.Second}, 3, Duration{4 * time.Minute}}},
	} {
		path := filepath.Join(t.TempDir(), "config.jsonc")
		if err := os.WriteFile(path, []byte(tc.data), 0o600); err != nil {
			t.Fatal(err)
		}
		cc, err := LoadClusterConfig(path)
		if err != nil {
			t.Fatal(err)
		}
		if cc.Membership != tc.want {
			t.Fatalf("%s: got %+v, want %+v", tc.data, cc.Membership, tc.want)
		}
	}
}

func TestLoadClusterConfigChunkBufferThresholdAge(t *testing.T) {
	tests := []struct {
		name        string
		chunkBuffer string
		want        time.Duration
	}{
		{name: "duration", chunkBuffer: `{"threshold_age": "1500ms"}`, want: 1500 * time.Millisecond},
		{name: "unset", chunkBuffer: `{}`, want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.jsonc")
			data := `{"replication": {"chunk_buffer": ` + tt.chunkBuffer + `}}`
			if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
				t.Fatalf("write config: %v", err)
			}

			cc, err := LoadClusterConfig(path)
			if err != nil {
				t.Fatalf("LoadClusterConfig() error = %v", err)
			}
			if got := cc.Replication.ChunkBuffer.ThresholdAge.Duration; got != tt.want {
				t.Fatalf("ThresholdAge = %s, want %s", got, tt.want)
			}
		})
	}
}
