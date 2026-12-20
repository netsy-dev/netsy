// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package storage

import "testing"

// TestPutIfMatchETag checks chained conditional writes through both wrappers.
func TestPutIfMatchETag(t *testing.T) {
	ctx := t.Context()
	inner := NewMemoryStore()
	store := NewFailingStore(newScopedStorage(inner, "cluster"))
	store.SetFailGet(true)
	if tag, err := store.PutIfMatchETag(ctx, "lease", nil, contentETag(nil)); err != ErrPrecondition || tag != "" {
		t.Fatalf("match on absent key: got %q, %v", tag, err)
	}
	first, err := store.PutIfMatchETag(ctx, "lease", []byte("one"), "")
	if err != nil || first == "" {
		t.Fatalf("create: got %q, %v", first, err)
	}
	second, err := store.PutIfMatchETag(ctx, "lease", []byte("two"), first)
	if err != nil || second == "" || second == first {
		t.Fatalf("renew: got %q, %v", second, err)
	}
	for _, match := range []string{"", first} {
		if tag, err := store.PutIfMatchETag(ctx, "lease", nil, match); err != ErrPrecondition || tag != "" {
			t.Fatalf("match %q: got %q, %v", match, tag, err)
		}
	}
	store.SetFailPut(true)
	if tag, err := store.PutIfMatchETag(ctx, "lease", nil, second); err == nil || tag != "" {
		t.Fatalf("simulated failure: got %q, %v", tag, err)
	}
	data, tag, err := inner.Get(ctx, "cluster/lease")
	if err != nil || tag != second || string(data) != "two" {
		t.Fatalf("stored lease: got %q, %q, %v", data, tag, err)
	}
}
