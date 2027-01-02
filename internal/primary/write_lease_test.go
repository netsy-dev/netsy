// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/netsy-dev/netsy/v2/internal/config"
	"github.com/netsy-dev/netsy/v2/internal/discovery"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/peerclient"
	"github.com/netsy-dev/netsy/v2/internal/proto"
	"github.com/podplane/adapters/storage"
	"github.com/podplane/adapters/storage/memory"
)

type nominationElector struct {
	proto.UnimplementedElectorServer
	state nodestate.ClusterState
	err   error
	calls int
}

// GetClusterState reports the Elector's view when the nominee confirms its claim.
func (e *nominationElector) GetClusterState(context.Context, *emptypb.Empty) (*proto.ClusterState, error) {
	e.calls++
	if e.err != nil {
		return nil, e.err
	}
	return nodestate.ClusterStateToProto(e.state), nil
}

// nominatedServer prepares a pending nomination, without starting services.
func nominatedServer(t *testing.T) (*Server, nodestate.ClusterState, *nominationElector) {
	t.Helper()
	store := &memory.Bucket{}
	s := &Server{
		config: &config.Config{}, storageClient: store,
		logger: slog.Default(), state: nodestate.New(slog.Default()),
		writeLease: &writeLease{}, releaseLease: make(chan context.Context),
	}
	s.config.NodeID = "p"
	cs := nodestate.ClusterState{
		Elector: nodestate.NodeInfo{NodeID: "p"}, ElectorTerm: 2,
		Primary: nodestate.NodeInfo{NodeID: "p"}, PrimaryTerm: 7,
	}
	e := &nominationElector{state: cs}
	s.peerClients = peerclient.NewManager(s.logger, s.config.NodeID, nil, s.state)
	s.peerClients.SetLocalElectorServer(e)
	if err := s.peerClients.ConnectElector(cs.Elector.NodeID, ""); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.peerClients.Close)
	l := discovery.PrimaryLease{NodeID: "p", ElectorTerm: 2, PrimaryTerm: 7}
	if err := l.Store(t.Context(), store); err != nil {
		t.Fatal(err)
	}
	return s, cs, e
}

// TestStaleNomination checks that a stale push cannot claim a newer nomination.
func TestStaleNomination(t *testing.T) {
	s, cs, e := nominatedServer(t)
	cs.PrimaryTerm--
	if _, err := s.acquireLease(t.Context(), cs); err == nil || e.calls != 0 {
		t.Fatal("expected stale Primary term to fail before confirmation")
	}
}

// TestUnconfirmedNomination checks that a failed confirmation releases the claim before preflight.
func TestUnconfirmedNomination(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*nominationElector)
	}{
		{"elector ID", func(e *nominationElector) { e.state.Elector.NodeID = "other" }},
		{"elector term", func(e *nominationElector) { e.state.ElectorTerm++ }},
		{"primary ID", func(e *nominationElector) { e.state.Primary.NodeID = "other" }},
		{"primary term", func(e *nominationElector) { e.state.PrimaryTerm++ }},
		{"RPC failure", func(e *nominationElector) { e.err = errors.New("not the elector") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, cs, e := nominatedServer(t)
			tc.change(e)
			if _, err := s.acquireLease(t.Context(), cs); err == nil || e.calls != 1 {
				t.Fatalf("confirmation: %v, calls: %d", err, e.calls)
			}
			l, err := discovery.ReadPrimaryLease(t.Context(), s.storageClient)
			if err != nil || l.NodeID != "" || l.PrimaryTerm != 7 {
				t.Fatalf("failed claim left a reservation: %+v, %v", l, err)
			}
		})
	}
}

// TestWriteLease verifies renewal without an Elector and conditional release.
func TestWriteLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, cs, e := nominatedServer(t)
		done := make(chan error, 1)
		go func() { done <- s.runLease(t.Context(), cs) }()
		synctest.Wait()
		e.err = errors.New("elector unavailable")
		time.Sleep(21 * time.Second)
		synctest.Wait()
		if e.calls != 1 {
			t.Fatalf("GetClusterState called %d times, want once at acquisition", e.calls)
		}
		l, err := discovery.ReadPrimaryLease(t.Context(), s.storageClient)
		if err != nil || l.PrimaryTerm != 7 || time.Since(l.LastUpdated) != time.Second || s.CheckWriteLease() != nil {
			t.Fatalf("lease after Elector loss: %+v, %v", l, err)
		}
		s.releaseLease <- t.Context()
		if err := <-done; err != nil || s.CheckWriteLease() == nil {
			t.Fatalf("release: %v", err)
		}
		released, err := discovery.ReadPrimaryLease(t.Context(), s.storageClient)
		if err != nil || released.NodeID != "" || released.PrimaryTerm != 7 {
			t.Fatalf("released record: %+v, %v", released, err)
		}
		if err := l.Store(t.Context(), s.storageClient); !errors.Is(err, storage.ErrPreconditionFailed) {
			t.Fatalf("stale renewal: %v", err)
		}
	})
}

type renewalStore struct {
	storage.Bucket
	puts    int
	failure error
}

// Put lets the claim succeed, then fails or delays renewals.
func (s *renewalStore) Put(ctx context.Context, key string, body io.Reader, size int64, opts ...storage.PutOption) (storage.ObjectInfo, error) {
	s.puts++
	if s.puts > 1 {
		if s.failure != nil {
			return storage.ObjectInfo{}, s.failure
		}
		time.Sleep(11 * time.Second)
	}
	return s.Bucket.Put(ctx, key, body, size, opts...)
}

// TestLeaseLoss distinguishes lost ownership from a retryable outage and
// checks that a successful response after expiry cannot reopen writes.
func TestLeaseLoss(t *testing.T) {
	for _, tc := range []struct {
		name    string
		failure error
		stop    time.Duration
	}{
		{"conflict", storage.ErrPreconditionFailed, 5 * time.Second},
		{"outage", errors.New("unavailable"), 15 * time.Second},
		{"late success", nil, 16 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, cs, _ := nominatedServer(t)
				s.storageClient = &renewalStore{Bucket: s.storageClient, failure: tc.failure}
				start := time.Now()
				done := make(chan error, 1)
				go func() { done <- s.runLease(t.Context(), cs) }()
				time.Sleep(min(tc.stop, 15*time.Second) - time.Millisecond)
				if err := s.CheckWriteLease(); err != nil {
					t.Fatal("lost lease too early", err)
				}
				if err := <-done; !errors.Is(err, errWriteLeaseExpired) || time.Since(start) != tc.stop || s.CheckWriteLease() == nil {
					t.Fatalf("renewal stopped after %v: %v", time.Since(start), err)
				}
			})
		})
	}
}

type slowFailedPutStore struct {
	memory.Bucket
	attempts int
}

// Put delays the failure until the test lease has expired.
func (s *slowFailedPutStore) Put(context.Context, string, io.Reader, int64, ...storage.PutOption) (storage.ObjectInfo, error) {
	s.attempts++
	time.Sleep(2 * time.Second)
	return storage.ObjectInfo{}, errors.New("upload failed")
}

// TestWriteChunkDoesNotRetryAfterLeaseExpiry bounds retries by the lease.
func TestWriteChunkDoesNotRetryAfterLeaseExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &slowFailedPutStore{}
		srv := &Server{logger: slog.Default(), storageClient: store, writeLease: &writeLease{}}
		attempted, err := srv.writeChunk(t.Context(), "chunk", []byte("data"))
		if attempted || !errors.Is(err, errWriteLeaseExpired) || store.attempts != 0 {
			t.Fatalf("without grant: attempted=%t, err=%v, puts=%d", attempted, err, store.attempts)
		}
		srv.writeLease.setDeadline(time.Now().Add(time.Second))
		attempted, err = srv.writeChunk(t.Context(), "chunk", []byte("data"))
		if !attempted || !errors.Is(err, errWriteLeaseExpired) || store.attempts != 1 {
			t.Fatalf("after expiry: attempted=%t, err=%v, puts=%d", attempted, err, store.attempts)
		}
	})
}

// heldLease returns a write lease that doesn't run out during a test.
func heldLease() *writeLease {
	l := &writeLease{}
	l.setDeadline(time.Now().Add(time.Hour))
	return l
}
