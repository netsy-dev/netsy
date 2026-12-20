// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package elector

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/podplane/s3lect"

	"github.com/netsy-dev/netsy/v2/internal/discovery"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/peerclient"
	"github.com/netsy-dev/netsy/v2/internal/proto"
	"github.com/netsy-dev/netsy/v2/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestSendHeartbeatUpdatesNodeState checks the state recorded for election.
func TestSendHeartbeatUpdatesNodeState(t *testing.T) {
	state := nodestate.New(slog.Default())
	_ = state.SetElector(nodestate.ElectorLeader)

	srv := NewServer(
		slog.Default(),
		"test-cluster",
		storage.NewMemoryStore(),
		state,
		time.Second,
		0,
		2,
		"", 0, nil, 0, 0, nil, nil, nil,
	)
	srv.nodeMap.SetReady()
	srv.nodeMap.Add(NodeEntry{
		NodeID:        "node-a",
		MemberID:      1,
		LastHeartbeat: time.Now().Add(-time.Hour),
		HealthState:   nodestate.HealthLoading,
	})

	_, err := srv.SendHeartbeat(context.Background(), &proto.NodeState{
		NodeId:         "node-a",
		HealthState:    proto.HealthState_HEALTH_HEALTHY,
		PrimaryState:   proto.PrimaryState_PRIMARY_ACTIVE,
		LatestRevision: 42,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	entry, ok := srv.nodeMap.Get("node-a")
	if !ok {
		t.Fatal("expected node-a in map")
	}
	if entry.HealthState != nodestate.HealthHealthy {
		t.Fatalf("expected healthy, got %s", entry.HealthState)
	}
	if entry.PrimaryState != nodestate.PrimaryActive {
		t.Fatalf("expected active, got %s", entry.PrimaryState)
	}
	if entry.LatestRevision != 42 {
		t.Fatalf("expected revision 42, got %d", entry.LatestRevision)
	}
}

// TestSendHeartbeatRejectsNonLeader checks that only the Elector accepts heartbeats.
func TestSendHeartbeatRejectsNonLeader(t *testing.T) {
	state := nodestate.New(slog.Default())
	// state is Follower by default

	srv := NewServer(
		slog.Default(),
		"test-cluster",
		storage.NewMemoryStore(),
		state,
		time.Second,
		0,
		2,
		"", 0, nil, 0, 0, nil, nil, nil,
	)

	_, err := srv.SendHeartbeat(context.Background(), &proto.NodeState{
		NodeId: "node-a",
	})
	if err == nil {
		t.Fatal("expected error when not elector leader")
	}
}

// TestSendHeartbeatRejectsExpiredLease checks that an Elector whose s3lect
// lease has run out rejects heartbeats before s3lect updates its state.
func TestSendHeartbeatRejectsExpiredLease(t *testing.T) {
	state := nodestate.New(slog.Default())
	_ = state.SetElector(nodestate.ElectorLeader)
	srv := NewServer(slog.Default(), "test-cluster", storage.NewMemoryStore(), state,
		time.Second, 0, 2, "", 0, nil, 0, 0, nil, nil, nil)
	srv.leadership = func() *s3lect.LeadershipStatus { return &s3lect.LeadershipStatus{} }

	_, err := srv.SendHeartbeat(context.Background(), &proto.NodeState{NodeId: "node-a"})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("SendHeartbeat error = %v, want FailedPrecondition", err)
	}
}

// TestSendHeartbeatRejectsUnknownNode requires registration before heartbeats.
func TestSendHeartbeatRejectsUnknownNode(t *testing.T) {
	state := nodestate.New(slog.Default())
	_ = state.SetElector(nodestate.ElectorLeader)

	srv := NewServer(
		slog.Default(),
		"test-cluster",
		storage.NewMemoryStore(),
		state,
		time.Second,
		0,
		2,
		"", 0, nil, 0, 0, nil, nil, nil,
	)

	_, err := srv.SendHeartbeat(context.Background(), &proto.NodeState{
		NodeId: "node-unknown",
	})
	if err == nil {
		t.Fatal("expected error for unknown node")
	}
}

// TestStaleRegistrationReuseMemberID verifies that re-registering the same
// node_id after a simulated crash (without deregistration) reuses the
// previously allocated member_id.
func TestStaleRegistrationReuseMemberID(t *testing.T) {
	store := storage.NewMemoryStore()
	state := nodestate.New(slog.Default())
	_ = state.SetElector(nodestate.ElectorLeader)

	srv := NewServer(
		slog.Default(),
		"test-cluster",
		store,
		state,
		time.Second,
		0,
		2,
		"", 0, nil, 0, 0, nil, nil, nil,
	)
	srv.nodeMap.SetReady()

	// Seed an empty members.json so allocateOrReuseMemberID can read it.
	mf := discovery.MembersFile{
		ClusterID: "test-cluster",
		Members:   make(map[string]uint64),
	}
	if err := discovery.WriteMembersFile(context.Background(), store, mf); err != nil {
		t.Fatalf("seed members.json: %v", err)
	}

	// First registration.
	resp1, err := srv.RegisterNode(context.Background(), &proto.RegisterNodeRequest{
		NodeId:                 "node-a",
		ClientAdvertiseAddress: "https://node-a:2379",
		PeerAdvertiseAddress:   "https://node-a:2380",
	})
	if err != nil {
		t.Fatalf("first RegisterNode error = %v", err)
	}
	firstMemberID := resp1.GetMemberId()
	if firstMemberID == 0 {
		t.Fatal("first registration returned member_id 0")
	}

	// Simulate crash: do NOT call DeregisterNode.

	// Second registration with same node_id.
	resp2, err := srv.RegisterNode(context.Background(), &proto.RegisterNodeRequest{
		NodeId:                 "node-a",
		ClientAdvertiseAddress: "https://node-a:2379",
		PeerAdvertiseAddress:   "https://node-a:2380",
	})
	if err != nil {
		t.Fatalf("second RegisterNode error = %v", err)
	}

	if resp2.GetMemberId() != firstMemberID {
		t.Fatalf("member_id changed: first = %d, second = %d", firstMemberID, resp2.GetMemberId())
	}

	if srv.nodeMap.Count() != 1 {
		t.Fatalf("node map count = %d, want 1", srv.nodeMap.Count())
	}
}

// TestRegistrationUpdatesPrimaryNodeCount verifies that Nodes registering
// or deregistering after the Primary was elected update the Primary's
// NodeCount, which it uses to size majority quorum. Without this, a Primary
// elected before its Replicas registered keeps NodeCount 1 and never uses
// the quorum write path.
func TestRegistrationUpdatesPrimaryNodeCount(t *testing.T) {
	store := storage.NewMemoryStore()
	state := nodestate.New(slog.Default())
	_ = state.SetElector(nodestate.ElectorLeader)
	mgr := peerclient.NewManager(slog.Default(), "node-a", nil, state)

	srv := NewServer(
		slog.Default(),
		"test-cluster",
		store,
		state,
		time.Second,
		0,
		2,
		"node-a", 0, nil, -1, 0, mgr, nil, nil,
	)
	srv.nodeMap.SetReady()

	mf := discovery.MembersFile{ClusterID: "test-cluster", Members: make(map[string]uint64)}
	if err := discovery.WriteMembersFile(context.Background(), store, mf); err != nil {
		t.Fatalf("seed members.json: %v", err)
	}

	register := func(nodeID string) {
		t.Helper()
		if _, err := srv.RegisterNode(context.Background(), &proto.RegisterNodeRequest{
			NodeId:                 nodeID,
			ClientAdvertiseAddress: nodeID + ":2378",
			PeerAdvertiseAddress:   nodeID + ":2381",
		}); err != nil {
			t.Fatalf("RegisterNode(%s) error = %v", nodeID, err)
		}
	}

	// node-a, the Elector, registers and is elected Primary while alone.
	register("node-a")
	srv.pushClusterState(context.Background(), nodestate.NodeInfo{NodeID: "node-a", PeerAdvertiseAddr: "node-a:2381"}, 1)
	if got := state.ClusterState().NodeCount; got != 1 {
		t.Fatalf("NodeCount after election = %d, want 1", got)
	}

	register("node-b")
	register("node-c")
	if got := state.ClusterState().NodeCount; got != 3 {
		t.Fatalf("NodeCount after Replicas registered = %d, want 3", got)
	}

	// Re-registering a known Node leaves the count unchanged.
	register("node-c")
	if got := state.ClusterState().NodeCount; got != 3 {
		t.Fatalf("NodeCount after re-registration = %d, want 3", got)
	}

	if _, err := srv.DeregisterNode(context.Background(), &proto.DeregisterNodeRequest{NodeId: "node-c"}); err != nil {
		t.Fatalf("DeregisterNode error = %v", err)
	}
	if got := state.ClusterState().NodeCount; got != 2 {
		t.Fatalf("NodeCount after deregistration = %d, want 2", got)
	}
	if got := state.ClusterState().Primary.NodeID; got != "node-a" {
		t.Fatalf("Primary = %q, want node-a", got)
	}
}
