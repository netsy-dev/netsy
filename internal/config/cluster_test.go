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

func TestLoadClusterConfigChunkBufferThresholdAge(t *testing.T) {
	tests := []struct {
		name        string
		chunkBuffer string
		want        time.Duration
		wantErr     bool
	}{
		{name: "duration", chunkBuffer: `{"threshold_age": "1500ms"}`, want: 1500 * time.Millisecond},
		{name: "deprecated minutes", chunkBuffer: `{"threshold_age_minutes": 2}`, want: 2 * time.Minute},
		{name: "both set", chunkBuffer: `{"threshold_age": "30s", "threshold_age_minutes": 1}`, wantErr: true},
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
			if tt.wantErr {
				if err == nil {
					t.Fatal("LoadClusterConfig() error = nil, want error")
				}
				return
			}
			if err != nil {
				t.Fatalf("LoadClusterConfig() error = %v", err)
			}
			if got := cc.Replication.ChunkBuffer.ThresholdAge.Duration; got != tt.want {
				t.Fatalf("ThresholdAge = %s, want %s", got, tt.want)
			}
		})
	}
}
