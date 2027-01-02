// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/podplane/adapters/storage"
	"github.com/podplane/adapters/storage/memory"

	"github.com/netsy-dev/netsy/v2/internal/config"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/peerclient"
)

// heldLease returns a test lease that never expires.
func heldLease() *writeLease {
	l := &writeLease{}
	l.bind(context.Background(), func() bool { return true })
	return l
}

// newTermServer prepares a Starting Primary for lease tests.
func newTermServer(t *testing.T, store storage.Bucket) *Server {
	t.Helper()
	state := nodestate.New(slog.Default())
	if err := state.SetPrimary(nodestate.PrimaryStarting); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{NodeConfig: config.NodeConfig{NodeID: "p"}}
	state.SetClusterState(nodestate.ClusterState{Primary: nodestate.NodeInfo{NodeID: cfg.NodeID}, PrimaryTerm: 1, PrimaryState: nodestate.PrimaryStarting})
	peers := peerclient.NewManager(slog.Default(), cfg.NodeID, nil, state)
	t.Cleanup(peers.Close)
	s, err := NewServer(slog.Default(), cfg, openPrimaryTestDB(t), nil, store, state, peers, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	s.holdsTerm = func(term uint64) bool { return term == 1 }
	t.Cleanup(s.stopTerm)
	return s
}

// TestTermLifecycle checks that the write lease stays valid through drain until the term ends.
func TestTermLifecycle(t *testing.T) {
	s := newTermServer(t, &memory.Bucket{})
	s.startTerm(t.Context(), func() bool { return false })
	if s.CheckWriteLease() == nil {
		t.Fatal("denied term admitted writes")
	}
	s.startTerm(t.Context(), func() bool { return true })
	s.startTerm(t.Context(), func() bool { return false })
	deadline := time.Now().Add(5 * time.Second)
	for s.state.ClusterState().PrimaryState != nodestate.PrimaryActive {
		if time.Now().After(deadline) {
			t.Fatal("preflight never activated")
		}
		time.Sleep(time.Millisecond)
	}
	if s.state.Primary() != nodestate.PrimaryActive || s.state.Committed() != 1 {
		t.Fatal("Primary announced it was Active before preflight")
	}
	if err := s.GracefulDrain(t.Context()); err != nil || s.CheckWriteLease() != nil {
		t.Fatalf("drain released term: %v", err)
	}
	s.stopTerm()
	if s.CheckWriteLease() == nil {
		t.Fatal("write lease still valid after the term ended")
	}
}

// TestLostTermDuringPreflight checks that a Primary cannot become Active after losing its lease.
func TestLostTermDuringPreflight(t *testing.T) {
	store := &blockingPutStore{entered: make(chan struct{}), release: make(chan struct{})}
	s := newTermServer(t, store)
	var lost atomic.Bool
	s.startTerm(t.Context(), func() bool { return !lost.Load() })
	select {
	case <-store.entered:
	case <-time.After(5 * time.Second):
		close(store.release)
		t.Fatal("no preflight upload")
	}
	lost.Store(true)
	close(store.release)
	select {
	case <-s.writeLease.term.Load().ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("late upload did not close gate")
	}
	s.stopTerm()
	if s.state.ClusterState().PrimaryState == nodestate.PrimaryActive || s.state.Primary() == nodestate.PrimaryActive || s.state.Committed() != 0 {
		t.Fatal("preflight published a late write")
	}
}

// latePutStore simulates a failed upload that finishes after the lease expires.
type latePutStore struct {
	memory.Bucket
	attempts int
	err      error
}

// Put counts upload attempts and returns the configured error.
func (s *latePutStore) Put(context.Context, string, io.Reader, int64, ...storage.PutOption) (storage.ObjectInfo, error) {
	s.attempts++
	return storage.ObjectInfo{}, s.err
}

// TestWriteChunkDoesNotRetryAfterLeaseExpiry checks that a late upload
// response cannot trigger another attempt after the lease expires.
func TestWriteChunkDoesNotRetryAfterLeaseExpiry(t *testing.T) {
	for _, result := range []error{nil, errors.New("upload failed")} {
		store := &latePutStore{err: result}
		s := &Server{logger: slog.Default(), storageClient: store, writeLease: &writeLease{}}
		attempted, err := s.writeChunk(t.Context(), "chunk", []byte("data"))
		if attempted || !errors.Is(err, errWriteLeaseExpired) || store.attempts != 0 {
			t.Fatalf("without grant: attempted=%t, err=%v, puts=%d", attempted, err, store.attempts)
		}
		s.writeLease.bind(t.Context(), func() bool { return store.attempts == 0 })
		attempted, err = s.writeChunk(t.Context(), "chunk", []byte("data"))
		if !attempted || !errors.Is(err, errWriteLeaseExpired) || store.attempts != 1 {
			t.Fatalf("after expiry: attempted=%t, err=%v, puts=%d", attempted, err, store.attempts)
		}
	}
}
