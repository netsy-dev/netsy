// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package discovery

import (
	"context"
	"errors"
	"testing"

	"github.com/podplane/adapters/storage"
	"github.com/podplane/adapters/storage/memory"
)

func TestNodePath(t *testing.T) {
	got := NodePath("node-1")
	want := "nodes/node-1.json"
	if got != want {
		t.Errorf("NodePath(\"node-1\") = %q, want %q", got, want)
	}
}

func TestWriteNodeRegistration_New(t *testing.T) {
	store := &memory.Bucket{}
	reg := NodeRegistration{
		NodeID:                 "node-1",
		ClientAdvertiseAddress: "https://client:2379",
		PeerAdvertiseAddress:   "https://peer:2380",
	}

	if err := WriteNodeRegistration(context.Background(), store, &reg); err != nil {
		t.Fatalf("WriteNodeRegistration() error = %v", err)
	}

	got, err := ReadNodeRegistration(context.Background(), store, "node-1")
	if err != nil {
		t.Fatalf("ReadNodeRegistration() error = %v", err)
	}
	if got != reg || got.Generation == "" || got.Version == "" {
		t.Fatalf("ReadNodeRegistration() = %+v, want %+v", got, reg)
	}
}

// TestWriteNodeRegistration_StaleVersion checks that an old version cannot
// overwrite or delete a renewed registration at the same address.
func TestWriteNodeRegistration_StaleVersion(t *testing.T) {
	store := &memory.Bucket{}
	reg := NodeRegistration{
		NodeID:                 "node-1",
		ClientAdvertiseAddress: "https://client:2379",
		PeerAdvertiseAddress:   "https://peer:2380",
	}

	if err := WriteNodeRegistration(context.Background(), store, &reg); err != nil {
		t.Fatalf("first write error = %v", err)
	}

	old := reg
	if err := WriteNodeRegistration(t.Context(), store, &reg); err != nil {
		t.Fatal(err)
	}
	if err := WriteNodeRegistration(t.Context(), store, &old); !errors.Is(err, storage.ErrPreconditionFailed) {
		t.Fatalf("stale takeover: %v", err)
	}
	if err := DeleteNodeRegistration(t.Context(), store, old.NodeID, old.Version); !errors.Is(err, storage.ErrPreconditionFailed) {
		t.Fatalf("stale delete: %v", err)
	}
}

func TestWriteNodeRegistration_DifferentAddresses(t *testing.T) {
	store := &memory.Bucket{}
	reg := NodeRegistration{
		NodeID:                 "node-1",
		ClientAdvertiseAddress: "https://client:2379",
		PeerAdvertiseAddress:   "https://peer:2380",
	}

	other := reg
	if err := WriteNodeRegistration(context.Background(), store, &reg); err != nil {
		t.Fatalf("first write error = %v", err)
	}

	other.ClientAdvertiseAddress = "https://different:2379"
	err := WriteNodeRegistration(context.Background(), store, &other)
	if err == nil {
		t.Fatal("expected error when writing registration with different addresses")
	}
}

func TestReadNodeRegistration_NotFound(t *testing.T) {
	store := &memory.Bucket{}

	_, err := ReadNodeRegistration(context.Background(), store, "missing")
	if !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestListNodeRegistrations(t *testing.T) {
	store := &memory.Bucket{}

	reg1 := NodeRegistration{NodeID: "node-1", ClientAdvertiseAddress: "a", PeerAdvertiseAddress: "b"}
	reg2 := NodeRegistration{NodeID: "node-2", ClientAdvertiseAddress: "c", PeerAdvertiseAddress: "d"}

	if err := WriteNodeRegistration(context.Background(), store, &reg1); err != nil {
		t.Fatal(err)
	}
	if err := WriteNodeRegistration(context.Background(), store, &reg2); err != nil {
		t.Fatal(err)
	}

	regs, err := ListNodeRegistrations(context.Background(), store)
	if err != nil {
		t.Fatalf("ListNodeRegistrations() error = %v", err)
	}
	if len(regs) != 2 {
		t.Fatalf("expected 2 registrations, got %d", len(regs))
	}
	if _, err := storage.PutBytes(t.Context(), store, "nodes/bad.json", []byte("not json")); err != nil {
		t.Fatal(err)
	}
	if _, err := ListNodeRegistrations(t.Context(), store); err == nil {
		t.Fatal("accepted partial membership")
	}
}

// TestDeleteNodeRegistration verifies that a delete without a version fails
// and that the current version allows the registration to be removed.
func TestDeleteNodeRegistration(t *testing.T) {
	store := &memory.Bucket{}
	reg := NodeRegistration{NodeID: "node-1", ClientAdvertiseAddress: "a", PeerAdvertiseAddress: "b"}

	if err := WriteNodeRegistration(context.Background(), store, &reg); err != nil {
		t.Fatal(err)
	}
	if err := DeleteNodeRegistration(t.Context(), store, reg.NodeID, ""); err == nil {
		t.Fatal("accepted an unconditional delete")
	}
	if err := DeleteNodeRegistration(context.Background(), store, "node-1", reg.Version); err != nil {
		t.Fatal(err)
	}
	_, err := ReadNodeRegistration(context.Background(), store, "node-1")
	if !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
}
