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
		"test-node",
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
		nodeID,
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
	state.SetClusterPrimary(nodestate.NodeInfo{NodeID: "new-primary"})

	// The next sendToPrimaryIfNeeded call should detect the change
	// and clear lastReceiptSent.
	s.sendToPrimaryIfNeeded(context.Background())

	if s.lastReceiptSent.Load() != 0 {
		t.Fatal("expected lastReceiptSent to be cleared after primary change")
	}
}

// TestSendToPrimarySkippedWhenElectorEqualsPrimary covers local forwarding.
func TestSendToPrimarySkippedWhenElectorEqualsPrimary(t *testing.T) {
	state := nodestate.New(slog.Default())
	s := newTestSender("test-node", state)

	// Set Elector == Primary.
	state.SetClusterState(nodestate.ClusterState{
		Elector: nodestate.NodeInfo{NodeID: "same-node"},
		Primary: nodestate.NodeInfo{NodeID: "same-node"},
	})

	// sendToPrimaryIfNeeded should skip (sameNode == true).
	// No panic or error expected — it just returns early.
	s.sendToPrimaryIfNeeded(context.Background())
}

// TestSendToPrimarySkippedWhenThisNodeIsPrimary checks that nodes skip self-dials.
func TestSendToPrimarySkippedWhenThisNodeIsPrimary(t *testing.T) {
	state := nodestate.New(slog.Default())
	s := newTestSender("this-node", state)

	state.SetClusterState(nodestate.ClusterState{
		Elector: nodestate.NodeInfo{NodeID: "elector-node"},
		Primary: nodestate.NodeInfo{NodeID: "this-node"},
	})

	// sendToPrimaryIfNeeded should skip (isPrimary == true).
	s.sendToPrimaryIfNeeded(context.Background())
}

// TestSendToPrimarySkippedWhenRecentReceipt checks that a receipt covers one cadence.
func TestSendToPrimarySkippedWhenRecentReceipt(t *testing.T) {
	state := nodestate.New(slog.Default())
	s := newTestSender("test-node", state)

	state.SetClusterState(nodestate.ClusterState{
		Elector: nodestate.NodeInfo{NodeID: "elector-node"},
		Primary: nodestate.NodeInfo{NodeID: "primary-node"},
	})

	// Mark a recent receipt — sendToPrimaryIfNeeded should skip due
	// to lastReceiptSent being within the replication interval.
	s.MarkReceiptSent()

	// Initialize lastPrimaryNodeID so the primary change detection
	// doesn't clear lastReceiptSent.
	s.lastPrimaryMu.Lock()
	s.lastPrimaryNodeID = "primary-node"
	s.lastPrimaryMu.Unlock()

	s.sendToPrimaryIfNeeded(context.Background())

	// lastReceiptSent should still be set (not cleared).
	if s.lastReceiptSent.Load() == 0 {
		t.Fatal("expected lastReceiptSent to remain set when recent receipt exists")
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

// TestElectorLossKeepsPrimaryHealthy exercises failed local heartbeat RPCs
// after a node holding both roles loses Elector leadership.
func TestElectorLossKeepsPrimaryHealthy(t *testing.T) {
	state := nodestate.New(slog.Default())
	if err := state.SetHealth(nodestate.HealthHealthy); err != nil {
		t.Fatal(err)
	}
	if err := state.SetPrimary(nodestate.PrimaryStarting); err != nil {
		t.Fatal(err)
	}
	if err := state.SetPrimary(nodestate.PrimaryActive); err != nil {
		t.Fatal(err)
	}

	s := newTestSender("test-node", state)

	s.peers.SetLocalElectorServer(&proto.UnimplementedElectorServer{})
	if err := s.peers.ConnectElector("test-node", ""); err != nil {
		t.Fatal(err)
	}
	if s.sendToElector(t.Context()) || state.Health() != nodestate.HealthHealthy {
		t.Fatal("expected failed heartbeat and a healthy Primary")
	}
}

// TestRecoverIfCaughtUp verifies that a self-degraded Replica returns to
// Healthy only when recovery is enabled, it is not the Primary, and either
// it is caught up with a Primary it can reach, or there is no Primary and
// it can reach the Elector.
func TestRecoverIfCaughtUp(t *testing.T) {
	tests := []struct {
		name        string
		enable      bool
		caughtUp    bool
		primary     bool
		noPrimary   bool
		electorDown bool
		primaryDown bool
		wantHealth  nodestate.HealthState
	}{
		{name: "caught up replica recovers", enable: true, caughtUp: true, wantHealth: nodestate.HealthHealthy},
		{name: "replica still missing records", enable: true, caughtUp: false, wantHealth: nodestate.HealthDegraded},
		{name: "recovery not enabled during loading", enable: false, caughtUp: true, wantHealth: nodestate.HealthDegraded},
		{name: "primary does not recover", enable: true, caughtUp: true, primary: true, wantHealth: nodestate.HealthDegraded},
		{name: "primary heartbeat failed", enable: true, caughtUp: true, primaryDown: true, wantHealth: nodestate.HealthDegraded},
		{name: "no primary and elector reachable", enable: true, noPrimary: true, primaryDown: true, wantHealth: nodestate.HealthHealthy},
		{name: "no primary and elector unreachable", enable: true, noPrimary: true, electorDown: true, primaryDown: true, wantHealth: nodestate.HealthDegraded},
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
			state.SetClusterState(nodestate.ClusterState{Primary: nodestate.NodeInfo{NodeID: primaryID}})
			s := newTestSender("test-node", state)
			if err := state.SetHealth(nodestate.HealthDegraded); err != nil {
				t.Fatal(err)
			}
			if tt.enable {
				s.EnableRecovery(func() bool { return tt.caughtUp })
			}

			s.recoverIfCaughtUp(context.Background(), !tt.electorDown, !tt.primaryDown)

			if got := state.Health(); got != tt.wantHealth {
				t.Fatalf("Health() = %s, want %s", got, tt.wantHealth)
			}
		})
	}
}

// TestSendHeartbeatsSkipsRecoveryWhenElectorUnreachable verifies that a
// caught-up Replica stays Degraded when its Elector heartbeat cannot be
// delivered, so a Replica partitioned from the Elector never recovers.
func TestSendHeartbeatsSkipsRecoveryWhenElectorUnreachable(t *testing.T) {
	state := nodestate.New(slog.Default())
	if err := state.SetHealth(nodestate.HealthHealthy); err != nil {
		t.Fatal(err)
	}
	s := newTestSender("test-node", state)
	s.degradeSelf("elector heartbeat failed after retry", nil)
	s.EnableRecovery(func() bool { return true })

	// The Elector is also the Primary, so the Primary heartbeat is covered
	// and only the Elector being unreachable can block recovery.
	state.SetClusterState(nodestate.ClusterState{
		Elector: nodestate.NodeInfo{NodeID: "other-node"},
		Primary: nodestate.NodeInfo{NodeID: "other-node"},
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
			state.SetClusterState(nodestate.ClusterState{Primary: nodestate.NodeInfo{NodeID: tt.primary}})
			s := newTestSender("test-node", state)
			s.EnableRecovery(func() bool { return false })

			for range followLagCadences - 1 {
				s.recoverIfCaughtUp(context.Background(), true, true)
			}
			if got := state.Health(); got != nodestate.HealthHealthy {
				t.Fatalf("Health() = %s before the grace period ended, want %s", got, nodestate.HealthHealthy)
			}
			s.recoverIfCaughtUp(context.Background(), true, true)
			if got := state.Health(); got != tt.wantHealth {
				t.Fatalf("Health() = %s, want %s", got, tt.wantHealth)
			}
		})
	}
}
