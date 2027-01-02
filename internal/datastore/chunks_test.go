// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"context"
	"errors"
	"testing"

	"github.com/podplane/adapters/storage"
	"github.com/podplane/adapters/storage/memory"
)

// pagedBucket returns one object per page to exercise multi-page listings.
type pagedBucket struct {
	memory.Bucket
	nextPageErr error
}

// List can fail after the first page to simulate an interrupted listing.
func (b *pagedBucket) List(ctx context.Context, prefix string, opts ...storage.ListOption) (storage.ListPage, error) {
	if b.nextPageErr != nil && storage.NewListOptions(opts...).PageToken != "" {
		return storage.ListPage{}, b.nextPageErr
	}
	return b.Bucket.List(ctx, prefix, append(opts, storage.Limit(1))...)
}

// newPagedBucket creates a bucket with the requested keys and object sizes.
func newPagedBucket(t *testing.T, objects []storage.ObjectInfo) *pagedBucket {
	t.Helper()
	b := &pagedBucket{}
	for _, obj := range objects {
		if _, err := storage.PutBytes(t.Context(), b, obj.Key, make([]byte, obj.Size)); err != nil {
			t.Fatal(err)
		}
	}
	return b
}

func TestListChunks(t *testing.T) {
	store := newPagedBucket(t, []storage.ObjectInfo{
		{Key: "chunks/0001/0000000000000000001.netsy", Size: 100},
		{Key: "chunks/0002/0000000000000000002.netsy", Size: 200},
		{Key: "chunks/0003/0000000000000000003.netsy", Size: 300},
		{Key: "chunks/0005/0000000000000000005.netsy", Size: 500},
		{Key: "chunks/0004/notvalid.txt", Size: 50},
	})

	chunks, err := ListChunks(context.Background(), store, 2)
	if err != nil {
		t.Fatalf("ListChunks: unexpected error: %v", err)
	}

	if len(chunks) != 2 {
		t.Fatalf("ListChunks: got %d chunks, want 2", len(chunks))
	}

	if chunks[0].Revision != 3 {
		t.Errorf("chunks[0].Revision = %d, want 3", chunks[0].Revision)
	}
	if chunks[1].Revision != 5 {
		t.Errorf("chunks[1].Revision = %d, want 5", chunks[1].Revision)
	}
}

func TestListChunks_Empty(t *testing.T) {
	store := newPagedBucket(t, nil)

	chunks, err := ListChunks(context.Background(), store, 0)
	if err != nil {
		t.Fatalf("ListChunks: unexpected error: %v", err)
	}
	if len(chunks) != 0 {
		t.Fatalf("ListChunks: got %d chunks, want 0", len(chunks))
	}
}

func TestListChunks_ListError(t *testing.T) {
	store := newPagedBucket(t, []storage.ObjectInfo{{Key: ChunkKey(1)}, {Key: ChunkKey(2)}})
	store.nextPageErr = errors.New("connection refused")
	chunks, err := ListChunks(t.Context(), store, 0)
	if !errors.Is(err, store.nextPageErr) || chunks != nil {
		t.Fatalf("ListChunks returned %v, %v; want no partial listing and second-page error", chunks, err)
	}
}

func TestListChunksForCleanup(t *testing.T) {
	store := newPagedBucket(t, []storage.ObjectInfo{
		{Key: "chunks/0001/0000000000000000001.netsy", Size: 100},
		{Key: "chunks/0002/0000000000000000002.netsy", Size: 200},
		{Key: "chunks/0003/0000000000000000003.netsy", Size: 300},
		{Key: "chunks/0005/0000000000000000005.netsy", Size: 500},
	})

	chunks, err := ListChunksForCleanup(context.Background(), store, 3)
	if err != nil {
		t.Fatalf("ListChunksForCleanup: unexpected error: %v", err)
	}

	if len(chunks) != 3 {
		t.Fatalf("ListChunksForCleanup: got %d chunks, want 3", len(chunks))
	}

	// Should be sorted oldest first
	if chunks[0].Revision != 1 || chunks[1].Revision != 2 || chunks[2].Revision != 3 {
		t.Errorf("ListChunksForCleanup: unexpected order: %v", chunks)
	}
}
