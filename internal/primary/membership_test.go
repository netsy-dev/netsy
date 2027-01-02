// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/podplane/adapters/storage"
	"github.com/podplane/adapters/storage/memory"

	"github.com/netsy-dev/netsy/v2/internal/discovery"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/peerclient"
	"github.com/netsy-dev/netsy/v2/internal/proto"
)

// newElectionTestServer creates a Starting Primary for membership and election tests.
func newElectionTestServer(t *testing.T, id string) *Server {
	t.Helper()
	state := nodestate.New(slog.Default())
	if err := state.SetPrimary(nodestate.PrimaryStarting); err != nil {
		t.Fatal(err)
	}
	peers := peerclient.NewManager(slog.Default(), id, nil, state)
	t.Cleanup(peers.Close)
	s := newTestServer(t, state, 100*time.Millisecond, 1)
	s.config.ClusterID = "test-cluster"
	s.config.NodeID = id
	s.config.Replication.Quorum = new(int)
	s.storageClient = &memory.Bucket{}
	s.peerClients = peers
	s.chunkBuffer = newChunkBuffer(s.logger, state, s.storageClient, id, 0, 0, nil, s.writeLease)
	return s
}

// conflictingMembersBucket simulates a concurrent update to the members file.
type conflictingMembersBucket struct {
	storage.Bucket
	conflicted bool
}

// Put rejects the first write and lets retries through.
func (b *conflictingMembersBucket) Put(ctx context.Context, key string, body io.Reader, size int64, opts ...storage.PutOption) (storage.ObjectInfo, error) {
	if !b.conflicted {
		b.conflicted = true
		return storage.ObjectInfo{}, storage.ErrConflict
	}
	return b.Bucket.Put(ctx, key, body, size, opts...)
}

// TestAllocateMemberIDRetriesConflict checks that allocation recovers from a concurrent update.
func TestAllocateMemberIDRetriesConflict(t *testing.T) {
	srv := newElectionTestServer(t, "node-a")
	mf := discovery.MembersFile{ClusterID: srv.config.ClusterID, Members: map[string]uint64{"node-a": 1}}
	if err := discovery.WriteMembersFile(t.Context(), srv.storageClient, mf); err != nil {
		t.Fatal(err)
	}
	srv.storageClient = &conflictingMembersBucket{Bucket: srv.storageClient}
	id, err := srv.allocateOrReuseMemberID(t.Context(), "node-b")
	if err != nil || id != 2 {
		t.Fatalf("allocate after conflict: id = %d, err = %v", id, err)
	}
	mf, err = discovery.ReadMembersFile(t.Context(), srv.storageClient)
	if err != nil || mf.Members["node-b"] != id {
		t.Fatalf("members after conflict: %+v, %v", mf, err)
	}
}

// TestSendHeartbeatUpdatesNodeState checks the state recorded for election.
func TestSendHeartbeatUpdatesNodeState(t *testing.T) {
	srv := newElectionTestServer(t, "test-node")
	srv.nodeMap.SetReady()
	srv.nodeMap.Add(nodeEntry{
		NodeID:        "node-a",
		MemberID:      1,
		LastHeartbeat: time.Now().Add(-time.Hour),
		HealthState:   nodestate.HealthLoading,
	})

	srv.observeHeartbeat(&proto.NodeState{
		NodeId:         "node-a",
		HealthState:    proto.HealthState_HEALTH_HEALTHY,
		PrimaryState:   proto.PrimaryState_PRIMARY_ACTIVE,
		LatestRevision: 42,
	})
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

// TestStaleRegistrationReuseMemberID verifies that a Node that crashes
// without deregistering gets the same member ID when it registers again.
func TestStaleRegistrationReuseMemberID(t *testing.T) {
	srv := newElectionTestServer(t, "test-node")
	store := srv.storageClient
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
	if err := srv.state.SetPrimary(nodestate.PrimaryActive); err != nil {
		t.Fatal(err)
	}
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

// TestRegistrationUpdatesPrimaryNodeCount verifies that registration and
// deregistration update the NodeCount used to calculate majority quorum.
// Otherwise, a Primary elected before its Replicas join would keep counting
// only itself and never use the quorum write path.
func TestRegistrationUpdatesPrimaryNodeCount(t *testing.T) {
	srv := newElectionTestServer(t, "node-a")
	*srv.config.Replication.Quorum = -1
	store, state := srv.storageClient, srv.state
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

	state.SetClusterState(nodestate.ClusterState{Primary: nodestate.NodeInfo{NodeID: "node-a", PeerAdvertiseAddr: "node-a:2381"}, PrimaryTerm: 1})
	if err := state.SetPrimary(nodestate.PrimaryActive); err != nil {
		t.Fatal(err)
	}
	register("node-a")
	srv.pushClusterState(context.Background())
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
