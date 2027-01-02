// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package heartbeat

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/peerclient"
	"github.com/netsy-dev/netsy/v2/internal/proto"
)

// stubDB implements RevisionSource for testing.
type stubDB struct {
	revision int64
}

// LatestRevision supplies the revision advertised in the heartbeat.
func (d *stubDB) LatestRevision() (int64, error) { return d.revision, nil }

// TestBuildNodeState checks the identity, health and revision sent to peers.
func TestBuildNodeState(t *testing.T) {
	state := nodestate.New(slog.Default())
	db := &stubDB{revision: 42}
	mgr := peerclient.NewManager(slog.Default(), "test-node", nil, state)

	s := NewSender(
		slog.Default(),
		&proto.RegisterNodeRequest{NodeId: "test-node"},
		state,
		mgr,
		db,
		12345,
		time.Second,
		nil,
	)

	ns := s.BuildNodeState()

	if ns.NodeId != "test-node" {
		t.Fatalf("expected node_id test-node, got %s", ns.NodeId)
	}
	if ns.LatestRevision != 42 {
		t.Fatalf("expected revision 42, got %d", ns.LatestRevision)
	}
	if ns.StartTime != 12345 {
		t.Fatalf("expected start_time 12345, got %d", ns.StartTime)
	}
	if ns.HealthState != proto.HealthState_HEALTH_LOADING {
		t.Fatalf("expected HEALTH_LOADING, got %v", ns.HealthState)
	}
}

// newTestSender constructs a sender without starting the heartbeat loop.
func newTestSender(nodeID string, state *nodestate.State) *Sender {
	mgr := peerclient.NewManager(slog.Default(), nodeID, nil, state)
	return NewSender(
		slog.Default(),
		&proto.RegisterNodeRequest{NodeId: nodeID},
		state,
		mgr,
		&stubDB{revision: 5},
		time.Now().Unix(),
		50*time.Millisecond,
		nil,
	)
}

// TestPrimaryChangeResetsLastReceipt ensures an old receipt cannot suppress
// the first heartbeat to a replacement Primary.
func TestPrimaryChangeResetsLastReceipt(t *testing.T) {
	state := nodestate.New(slog.Default())
	s := newTestSender("test-node", state)

	// Simulate a receipt to the old primary.
	s.MarkReceiptSent()
	if s.lastReceiptSent.Load() == 0 {
		t.Fatal("expected lastReceiptSent to be set")
	}

	// Change the primary in cluster state.
	state.SetClusterState(nodestate.ClusterState{Primary: nodestate.NodeInfo{NodeID: "new-primary"}, PrimaryTerm: 1})

	// The next sendToPrimaryIfNeeded call should detect the change
	// and clear lastReceiptSent.
	s.sendToPrimaryIfNeeded(context.Background())

	if s.lastReceiptSent.Load() != 0 {
		t.Fatal("expected lastReceiptSent to be cleared after primary change")
	}
}

// TestSendToPrimarySkippedWhenThisNodeIsPrimary checks that nodes skip self-dials.
func TestSendToPrimarySkippedWhenThisNodeIsPrimary(t *testing.T) {
	state := nodestate.New(slog.Default())
	s := newTestSender("this-node", state)

	state.SetClusterState(nodestate.ClusterState{
		Primary: nodestate.NodeInfo{NodeID: "this-node"},
	})

	if !s.sendToPrimaryIfNeeded(t.Context()) {
		t.Fatal("should skip the local Primary")
	}
}

// TestSendToPrimarySkippedWhenRecentReceipt checks that a receipt covers one cadence.
func TestSendToPrimarySkippedWhenRecentReceipt(t *testing.T) {
	state := nodestate.New(slog.Default())
	s := newTestSender("test-node", state)

	state.SetClusterState(nodestate.ClusterState{
		Primary: nodestate.NodeInfo{NodeID: "primary-node"},
	})

	// Mark a recent receipt — sendToPrimaryIfNeeded should skip due
	// to lastReceiptSent being within the replication interval.
	s.MarkReceiptSent()

	s.lastPrimaryNodeID = "primary-node"
	if !s.sendToPrimaryIfNeeded(t.Context()) {
		t.Fatal("recent receipt should satisfy the heartbeat")
	}
	state.SetClusterState(nodestate.ClusterState{Primary: nodestate.NodeInfo{NodeID: "primary-node"}, PrimaryTerm: 2})
	if s.sendToPrimaryIfNeeded(t.Context()) {
		t.Fatal("old term's receipt should not cover the new term")
	}
}

// TestDegradeSelfTransitionsHealth verifies explicit self-degradation updates
// the node health state.
func TestDegradeSelfTransitionsHealth(t *testing.T) {
	state := nodestate.New(slog.Default())
	if err := state.SetHealth(nodestate.HealthHealthy); err != nil {
		t.Fatalf("SetHealth(Healthy) error = %v", err)
	}

	s := newTestSender("test-node", state)
	s.degradeSelf("test failure", nil)

	if state.Health() != nodestate.HealthDegraded {
		t.Fatalf("Health() = %s, want %s", state.Health(), nodestate.HealthDegraded)
	}
}

// TestRecoverIfCaughtUp checks when a Degraded Replica can return to Healthy
// with a Starting or Active Primary.
func TestRecoverIfCaughtUp(t *testing.T) {
	tests := []struct {
		name        string
		enable      bool
		caughtUp    bool
		primary     bool
		noPrimary   bool
		starting    bool
		primaryDown bool
		wantHealth  nodestate.HealthState
	}{
		{name: "caught up replica recovers", enable: true, caughtUp: true, wantHealth: nodestate.HealthHealthy},
		{name: "replica still missing records", enable: true, caughtUp: false, wantHealth: nodestate.HealthDegraded},
		{name: "recovery not enabled during loading", enable: false, caughtUp: true, wantHealth: nodestate.HealthDegraded},
		{name: "primary does not recover", enable: true, caughtUp: true, primary: true, wantHealth: nodestate.HealthDegraded},
		{name: "primary heartbeat failed", enable: true, caughtUp: true, primaryDown: true, wantHealth: nodestate.HealthDegraded},
		{name: "no primary", enable: true, noPrimary: true, wantHealth: nodestate.HealthDegraded},
		{name: "starting primary does not require follow", enable: true, starting: true, wantHealth: nodestate.HealthHealthy},
		{name: "starting primary unreachable", enable: true, starting: true, primaryDown: true, wantHealth: nodestate.HealthDegraded},
		{name: "no primary during loading", enable: false, noPrimary: true, wantHealth: nodestate.HealthDegraded},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state := nodestate.New(slog.Default())
			if err := state.SetHealth(nodestate.HealthHealthy); err != nil {
				t.Fatal(err)
			}
			if tt.primary {
				if err := state.SetPrimary(nodestate.PrimaryStarting); err != nil {
					t.Fatal(err)
				}
			}
			primaryID := "other-node"
			if tt.noPrimary {
				primaryID = ""
			}
			role := nodestate.PrimaryActive
			if tt.starting {
				role = nodestate.PrimaryStarting
			}
			state.SetClusterState(nodestate.ClusterState{PrimaryState: role, Primary: nodestate.NodeInfo{NodeID: primaryID}})
			s := newTestSender("test-node", state)
			if err := state.SetHealth(nodestate.HealthDegraded); err != nil {
				t.Fatal(err)
			}
			if tt.enable {
				s.EnableRecovery(func() bool { return tt.caughtUp })
			}

			s.recoverIfCaughtUp(context.Background(), !tt.primaryDown)

			if got := state.Health(); got != tt.wantHealth {
				t.Fatalf("Health() = %s, want %s", got, tt.wantHealth)
			}
		})
	}
}

// TestSendHeartbeatsSkipsRecoveryWhenPrimaryUnreachable checks that a caught-up
// Replica stays Degraded until it can reach the Primary.
func TestSendHeartbeatsSkipsRecoveryWhenPrimaryUnreachable(t *testing.T) {
	state := nodestate.New(slog.Default())
	if err := state.SetHealth(nodestate.HealthHealthy); err != nil {
		t.Fatal(err)
	}
	s := newTestSender("test-node", state)
	s.degradeSelf("primary heartbeat failed after retry", nil)
	s.EnableRecovery(func() bool { return true })

	state.SetClusterState(nodestate.ClusterState{
		PrimaryState: nodestate.PrimaryActive,
		Primary:      nodestate.NodeInfo{NodeID: "other-node"},
	})

	s.sendHeartbeats(context.Background())

	if got := state.Health(); got != nodestate.HealthDegraded {
		t.Fatalf("Health() = %s, want %s", got, nodestate.HealthDegraded)
	}
}

// TestApplyFollowHealthDegradesLaggingReplica verifies that a Healthy Replica
// degrades only after followLagCadences behind a remote Primary.
func TestApplyFollowHealthDegradesLaggingReplica(t *testing.T) {
	tests := []struct {
		name       string
		primary    string
		wantHealth nodestate.HealthState
	}{
		{name: "behind remote primary", primary: "other-node", wantHealth: nodestate.HealthDegraded},
		{name: "no primary to follow", primary: "", wantHealth: nodestate.HealthHealthy},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state := nodestate.New(slog.Default())
			if err := state.SetHealth(nodestate.HealthHealthy); err != nil {
				t.Fatal(err)
			}
			state.SetClusterState(nodestate.ClusterState{PrimaryState: nodestate.PrimaryActive, Primary: nodestate.NodeInfo{NodeID: tt.primary}})
			s := newTestSender("test-node", state)
			s.EnableRecovery(func() bool { return false })

			for range followLagCadences - 1 {
				s.recoverIfCaughtUp(context.Background(), true)
			}
			if got := state.Health(); got != nodestate.HealthHealthy {
				t.Fatalf("Health() = %s before the grace period ended, want %s", got, nodestate.HealthHealthy)
			}
			s.recoverIfCaughtUp(context.Background(), true)
			if got := state.Health(); got != tt.wantHealth {
				t.Fatalf("Health() = %s, want %s", got, tt.wantHealth)
			}
		})
	}
}
