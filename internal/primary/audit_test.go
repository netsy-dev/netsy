// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/podplane/adapters/storage"

	"github.com/netsy-dev/netsy/v2/internal/discovery"
	"github.com/netsy-dev/netsy/v2/internal/localdb"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/proto"
)

// revisionSource simulates a local database read during an election.
type revisionSource struct {
	localdb.Database
	revision int64
	err      error
}

// LatestRevision returns the configured Revision or read error.
func (r revisionSource) LatestRevision() (int64, error) { return r.revision, r.err }

// TestAuditFreezesMembership keeps new and previously removed Nodes from
// replacing the two unavailable members that may hold the last write.
func TestAuditFreezesMembership(t *testing.T) {
	s := newElectionTestServer(t, "c")
	*s.config.Replication.Quorum = -1
	s.db = revisionSource{revision: 10}
	mf := discovery.MembersFile{ClusterID: s.config.ClusterID, Members: map[string]uint64{"a": 1, "b": 2, "c": 3, "d": 4}}
	if err := discovery.WriteMembersFile(t.Context(), s.storageClient, mf); err != nil {
		t.Fatal(err)
	}
	reg := func(id string) discovery.NodeRegistration {
		return discovery.NodeRegistration{NodeID: id, ClientAdvertiseAddress: id, PeerAdvertiseAddress: id}
	}
	previous := make([]discovery.NodeRegistration, 0, 3)
	for _, id := range []string{"a", "b", "c"} {
		r := reg(id)
		if err := discovery.WriteNodeRegistration(t.Context(), s.storageClient, &r); err != nil {
			t.Fatal(err)
		}
		previous = append(previous, r)
	}
	removed := newElectionTestServer(t, "d")
	removed.storageClient = s.storageClient
	if err := removed.bootstrap(t.Context(), reg("d")); err == nil {
		t.Fatal("removed holder admitted itself")
	}
	if err := s.bootstrap(t.Context(), reg("c")); err != nil {
		t.Fatal(err)
	}
	for _, r := range previous {
		if err := discovery.DeleteNodeRegistration(t.Context(), s.storageClient, r.NodeID, r.Version); !errors.Is(err, storage.ErrPreconditionFailed) {
			t.Fatalf("previous Primary's delete of %s: %v", r.NodeID, err)
		}
	}
	for _, id := range []string{"d", "e"} {
		if _, err := s.RegisterNode(t.Context(), &proto.RegisterNodeRequest{NodeId: id, ClientAdvertiseAddress: id, PeerAdvertiseAddress: id}); err == nil {
			t.Fatalf("admitted %s during recovery", id)
		}
	}
	if _, err := s.DeregisterNode(t.Context(), &proto.DeregisterNodeRequest{NodeId: "a"}); err == nil {
		t.Fatal("removed a member during recovery")
	}
	resp, err := s.RegisterNode(t.Context(), &proto.RegisterNodeRequest{NodeId: "b", ClientAdvertiseAddress: "b", PeerAdvertiseAddress: "b"})
	if err != nil || resp.GetMemberId() != 2 {
		t.Fatalf("returning member: %v, %v", resp, err)
	}
	regs, err := discovery.ListNodeRegistrations(t.Context(), s.storageClient)
	if err != nil || len(regs) != 3 || s.nodeMap.Count() != 3 {
		t.Fatalf("membership changed: %v, %v", regs, err)
	}
	if err := s.state.SetHealth(nodestate.HealthHealthy); err != nil {
		t.Fatal(err)
	}
	if _, err := s.electPrimaryOnce(t.Context()); err == nil {
		t.Fatal("elected without a second original member")
	}
}

// TestUnreachablePreviousPrimary checks how long each quorum mode waits and whether the election can proceed.
func TestUnreachablePreviousPrimary(t *testing.T) {
	for _, tc := range []struct {
		name   string
		quorum int
		window time.Duration
		wait   time.Duration
	}{
		{"synchronous storage", 0, 2 * time.Second, 5 * time.Second},
		{"majority", -1, 6 * time.Second, 6 * time.Second},
		{"static", 1, time.Second, 5 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := newElectionTestServer(t, "a")
				s.db = revisionSource{revision: 42}
				*s.config.Replication.Quorum, s.degradationWindow = tc.quorum, tc.window
				s.previousPrimary = "b"
				s.nodeMap.Add(nodeEntry{NodeID: "a"})
				s.nodeMap.Add(nodeEntry{NodeID: "b", HealthState: nodestate.HealthDegraded})
				if err := s.state.SetHealth(nodestate.HealthHealthy); err != nil {
					t.Fatal(err)
				}
				start := time.Now()
				winner, err := s.electPrimaryOnce(t.Context())
				if elapsed := time.Since(start); elapsed != tc.wait {
					t.Fatalf("waited %s, want %s", elapsed, tc.wait)
				}
				if tc.quorum == 0 && (err != nil || winner.NodeID != "a") {
					t.Fatalf("expected a to win, got %+v, %v", winner, err)
				}
				if tc.quorum != 0 && err == nil {
					t.Fatal("unreachable predecessor counted toward quorum")
				}
			})
		})
	}
}

// TestElectionRejectsUnreadableLocalRevision checks that a cached Heartbeat cannot mask a database error.
func TestElectionRejectsUnreadableLocalRevision(t *testing.T) {
	srv := newElectionTestServer(t, "node-a")
	failure := errors.New("read failure")
	srv.db = revisionSource{err: failure}
	srv.nodeMap.Add(nodeEntry{NodeID: "node-a", LatestRevision: 100})
	for _, quorum := range []int{0, -1, 1} {
		*srv.config.Replication.Quorum = quorum
		if _, err := srv.electPrimaryOnce(t.Context()); !errors.Is(err, failure) {
			t.Fatalf("quorum %d: got %v, want local read failure", quorum, err)
		}
	}
}

// TestElectPrimaryOnce covers candidate selection, ties and competing Primaries.
func TestElectPrimaryOnce(t *testing.T) {
	peer := nodeEntry{NodeID: "b", MemberID: 2, HealthState: nodestate.HealthHealthy, PrimaryState: nodestate.PrimaryReplica, LatestRevision: 20, StartTime: 2}
	newer := peer
	newer.NodeID, newer.MemberID, newer.StartTime = "c", 3, 3
	active, starting := peer, peer
	active.PrimaryState = nodestate.PrimaryActive
	starting.PrimaryState = nodestate.PrimaryStarting
	degraded := starting
	degraded.HealthState = nodestate.HealthDegraded

	for _, tc := range []struct {
		name  string
		local int64
		peers []nodeEntry
		want  string // empty means the audit must fail
	}{
		{"single holder", 10, nil, "a"},
		{"fresher peer", 10, []nodeEntry{peer}, "b"},
		{"equally fresh holder", 20, []nodeEntry{peer}, "a"},
		{"most recently started peer", 10, []nodeEntry{peer, newer}, "c"},
		{"active peer vetoes election", 30, []nodeEntry{active}, ""},
		{"starting peer vetoes election", 20, []nodeEntry{starting}, ""},
		{"degraded peer cannot veto or win", 10, []nodeEntry{degraded}, "a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newElectionTestServer(t, "a")
			if err := srv.state.SetHealth(nodestate.HealthHealthy); err != nil {
				t.Fatal(err)
			}
			srv.db = revisionSource{revision: tc.local}
			srv.localStartTime = 1
			// The local DB, not the cached heartbeat, decides freshness.
			srv.nodeMap.Add(nodeEntry{NodeID: "a", MemberID: 1, LatestRevision: 99})
			for _, p := range tc.peers {
				srv.nodeMap.Add(p)
			}
			got, err := srv.electPrimaryOnce(t.Context())
			if tc.want == "" {
				if err == nil {
					t.Fatalf("unexpected winner: %+v", got)
				}
				return
			}
			if err != nil || got.NodeID != tc.want {
				t.Fatalf("got %+v, %v; want %s", got, err, tc.want)
			}
			entry, _ := srv.nodeMap.Get(tc.want)
			if got.MemberID != entry.MemberID {
				t.Fatalf("member ID = %d, want %d", got.MemberID, entry.MemberID)
			}
		})
	}
}

// TestElectionNeedsHealthyCandidate checks that the winner must be registered and healthy.
func TestElectionNeedsHealthyCandidate(t *testing.T) {
	srv := newElectionTestServer(t, "a")
	srv.db = revisionSource{revision: 10}
	if _, err := srv.electPrimaryOnce(t.Context()); err == nil {
		t.Fatal("elected without registered nodes")
	}
	srv.nodeMap.Add(nodeEntry{NodeID: "a"})
	if err := srv.state.SetHealth(nodestate.HealthDegraded); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.electPrimaryOnce(t.Context()); err == nil {
		t.Fatal("elected a degraded holder")
	}
}
