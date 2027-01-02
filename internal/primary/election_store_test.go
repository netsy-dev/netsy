// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/podplane/adapters/coordination"
	"github.com/podplane/adapters/storage"
	"github.com/podplane/adapters/storage/memory"

	"github.com/netsy-dev/netsy/v2/internal/config"
)

// TestOpenElectionStorePreservesLeaderRecord checks that the startup probe leaves the existing lease untouched.
func TestOpenElectionStorePreservesLeaderRecord(t *testing.T) {
	bucket := &memory.Bucket{}
	info, err := storage.PutBytes(t.Context(), bucket, "leader/primary.json", []byte("existing leader"))
	if err != nil {
		t.Fatal(err)
	}
	store, cleanup, err := OpenElectionStore(t.Context(), config.ElectionConfig{Backend: "object-storage"}, bucket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	if _, err := bucket.Head(t.Context(), "leader/primary.json.check"); err != nil {
		t.Fatalf("missing startup probe: %v", err)
	}
	record, err := store.Get(t.Context(), lockfileKey)
	if err != nil || string(record.Value) != "existing leader" || record.Version != coordination.Version(info.Version) {
		t.Fatalf("leader record after startup: %+v, %v", record, err)
	}
}

// unconditionalBucket simulates a provider that ignores write conditions.
type unconditionalBucket struct{ memory.Bucket }

// Put writes the object without checking preconditions.
func (b *unconditionalBucket) Put(ctx context.Context, key string, body io.Reader, size int64, _ ...storage.PutOption) (storage.ObjectInfo, error) {
	return b.Bucket.Put(ctx, key, body, size)
}

// TestOpenElectionStoreRejectsUnconditionalWrites checks that every election backend requires conditional writes on the bucket.
func TestOpenElectionStoreRejectsUnconditionalWrites(t *testing.T) {
	for _, backend := range []string{"object-storage", "aws-dynamodb", "google-firestore"} {
		_, _, err := OpenElectionStore(t.Context(), config.ElectionConfig{Backend: backend}, &unconditionalBucket{})
		if !errors.Is(err, coordination.ErrConditionalWritesUnsupported) {
			t.Fatalf("%s: expected unsupported conditional writes, got %v", backend, err)
		}
	}
}
