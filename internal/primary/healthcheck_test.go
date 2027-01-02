// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"testing"
	"time"

	"github.com/netsy-dev/netsy/v2/internal/discovery"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
)

// TestCheckNodeHealthMarksStaleNode checks that a delayed heartbeat degrades
// a remote node but does not evict the healthy local Primary after a pause.
func TestCheckNodeHealthMarksStaleNode(t *testing.T) {
	srv := newElectionTestServer(t, "test-node")
	srv.nodeMap.SetReady()
	if err := srv.state.SetHealth(nodestate.HealthHealthy); err != nil {
		t.Fatal(err)
	}
	srv.state.SetClusterState(nodestate.ClusterState{Primary: nodestate.NodeInfo{NodeID: srv.config.NodeID}, PrimaryTerm: 1})
	last := time.Now().Add(-200 * time.Millisecond)
	for _, id := range []string{srv.config.NodeID, "node-a"} {
		srv.nodeMap.Add(nodeEntry{NodeID: id, LastHeartbeat: last, HealthState: nodestate.HealthHealthy})
	}

	srv.checkNodeHealth(t.Context())

	if got := srv.state.ClusterState().Primary.NodeID; got != srv.config.NodeID {
		t.Fatalf("Primary = %q, want %q", got, srv.config.NodeID)
	}
	entry, ok := srv.nodeMap.Get("node-a")
	if !ok {
		t.Fatal("expected node-a to exist")
	}
	if entry.HealthState != nodestate.HealthDegraded {
		t.Fatalf("expected degraded, got %s", entry.HealthState)
	}
}

// TestCheckNodeHealthSkipsFreshNode keeps a node healthy within its heartbeat deadline.
func TestCheckNodeHealthSkipsFreshNode(t *testing.T) {
	srv := newElectionTestServer(t, "test-node")
	srv.nodeMap.SetReady()

	srv.nodeMap.Add(nodeEntry{
		NodeID:        "node-a",
		MemberID:      1,
		LastHeartbeat: time.Now(),
		HealthState:   nodestate.HealthHealthy,
	})

	srv.checkNodeHealth(context.Background())

	entry, ok := srv.nodeMap.Get("node-a")
	if !ok {
		t.Fatal("expected node-a to exist")
	}
	if entry.HealthState != nodestate.HealthHealthy {
		t.Fatalf("expected healthy, got %s", entry.HealthState)
	}
}

// TestCheckNodeHealthSkipsAlreadyDegraded checks that a stale node stays degraded.
func TestCheckNodeHealthSkipsAlreadyDegraded(t *testing.T) {
	srv := newElectionTestServer(t, "test-node")
	srv.nodeMap.SetReady()

	srv.nodeMap.Add(nodeEntry{
		NodeID:        "node-a",
		MemberID:      1,
		LastHeartbeat: time.Now().Add(-time.Hour),
		HealthState:   nodestate.HealthDegraded,
	})

	srv.checkNodeHealth(context.Background())

	entry, ok := srv.nodeMap.Get("node-a")
	if !ok {
		t.Fatal("expected node-a to exist")
	}
	if entry.HealthState != nodestate.HealthDegraded {
		t.Fatalf("expected degraded, got %s", entry.HealthState)
	}
}

// TestCheckNodeHealthNotReadySkips prevents degradation during bootstrap.
func TestCheckNodeHealthNotReadySkips(t *testing.T) {
	srv := newElectionTestServer(t, "test-node")

	srv.nodeMap.Add(nodeEntry{
		NodeID:        "node-a",
		MemberID:      1,
		LastHeartbeat: time.Now().Add(-time.Hour),
		HealthState:   nodestate.HealthHealthy,
	})

	srv.checkNodeHealth(context.Background())

	entry, ok := srv.nodeMap.Get("node-a")
	if !ok {
		t.Fatal("expected node-a to exist")
	}
	if entry.HealthState != nodestate.HealthHealthy {
		t.Fatalf("expected healthy (not ready, should skip), got %s", entry.HealthState)
	}
}

// TestCheckNodeHealthDeregistersAfterTimeout checks removal after prolonged degradation.
func TestCheckNodeHealthDeregistersAfterTimeout(t *testing.T) {
	srv := newElectionTestServer(t, "test-node")
	srv.config.Membership.DeregistrationTimeout.Duration = 100 * time.Millisecond
	srv.nodeMap.SetReady()

	reg := discovery.NodeRegistration{NodeID: "node-a"}
	if err := discovery.WriteNodeRegistration(t.Context(), srv.storageClient, &reg); err != nil {
		t.Fatal(err)
	}
	srv.nodeMap.Add(nodeEntry{
		NodeID:              reg.NodeID,
		RegistrationVersion: reg.Version,
		MemberID:            1,
		LastHeartbeat:       time.Now().Add(-time.Hour),
		DegradedAt:          time.Now().Add(-time.Hour),
		HealthState:         nodestate.HealthDegraded,
	})

	srv.checkNodeHealth(context.Background())

	if !srv.registered("node-a") {
		t.Fatal("timeout shrank the quorum before activation")
	}
	if err := srv.state.SetPrimary(nodestate.PrimaryActive); err != nil {
		t.Fatal(err)
	}
	srv.checkNodeHealth(t.Context())
	_, ok := srv.nodeMap.Get("node-a")
	if ok {
		t.Fatal("expected node-a to be deregistered")
	}
}

// TestReportedDegradationTimeout checks that only recovery resets the deregistration timer.
func TestReportedDegradationTimeout(t *testing.T) {
	srv := newElectionTestServer(t, "test-node")
	if err := srv.state.SetPrimary(nodestate.PrimaryActive); err != nil {
		t.Fatal(err)
	}
	srv.config.Membership.DeregistrationTimeout.Duration = time.Minute
	srv.nodeMap.SetReady()
	reg := discovery.NodeRegistration{NodeID: "a"}
	if err := discovery.WriteNodeRegistration(t.Context(), srv.storageClient, &reg); err != nil {
		t.Fatal(err)
	}
	srv.addNode(reg, 1)
	report := func(at time.Time, health nodestate.HealthState) {
		t.Helper()
		if !srv.nodeMap.UpdateHeartbeat("a", at, health, nodestate.PrimaryReplica, 1, 0) {
			t.Fatal("node removed too soon")
		}
	}
	now := time.Now()
	report(now.Add(-3*time.Minute), nodestate.HealthDegraded)
	report(now.Add(-2*time.Minute), nodestate.HealthHealthy)
	report(now.Add(-30*time.Second), nodestate.HealthDegraded)
	srv.checkNodeHealth(t.Context())
	entry, ok := srv.nodeMap.Get("a")
	if !ok || !entry.DegradedAt.Equal(now.Add(-30*time.Second)) {
		t.Fatalf("recovery did not reset the timer: %+v", entry)
	}
	srv.config.Membership.DeregistrationTimeout.Duration = 20 * time.Second
	report(now, nodestate.HealthDegraded)
	srv.checkNodeHealth(t.Context())
	if _, ok := srv.nodeMap.Get("a"); ok {
		t.Fatal("repeated Degraded heartbeat extended the timeout")
	}
}

// TestCheckNodeHealthKeepsDegradedBeforeTimeout preserves registration during the grace period.
func TestCheckNodeHealthKeepsDegradedBeforeTimeout(t *testing.T) {
	srv := newElectionTestServer(t, "test-node")
	srv.config.Membership.DeregistrationTimeout.Duration = time.Hour
	srv.nodeMap.SetReady()

	srv.nodeMap.Add(nodeEntry{
		NodeID:        "node-a",
		MemberID:      1,
		LastHeartbeat: time.Now().Add(-200 * time.Millisecond),
		DegradedAt:    time.Now(), // just became degraded
		HealthState:   nodestate.HealthDegraded,
	})

	srv.checkNodeHealth(context.Background())

	entry, ok := srv.nodeMap.Get("node-a")
	if !ok {
		t.Fatal("expected node-a to still exist")
	}
	if entry.HealthState != nodestate.HealthDegraded {
		t.Fatalf("expected degraded, got %s", entry.HealthState)
	}
}
