// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/podplane/adapters/storage/memory"

	"github.com/netsy-dev/netsy/v2/internal/config"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/proto"
)

// newTestServer builds a Primary with a granted lease and no background services.
func newTestServer(t *testing.T, state *nodestate.State, heartbeatInterval time.Duration, degradationCount int) *Server {
	t.Helper()
	return &Server{
		config:            &config.Config{},
		nodeMap:           newNodeMap(slog.Default()),
		holdsTerm:         func(uint64) bool { return true },
		writeLease:        heldLease(),
		logger:            slog.Default(),
		state:             state,
		replicas:          NewReplicas(),
		followStreams:     make(map[string]*followSession),
		leaderTxnGate:     make(chan struct{}, 1),
		degradationWindow: heartbeatInterval * time.Duration(degradationCount),
	}
}

// TestFailedFlushKeepsVoter protects writes that still depend on the Replica.
func TestFailedFlushKeepsVoter(t *testing.T) {
	store := &failingPutStore{err: context.DeadlineExceeded}
	s := newChunkBufferTestServer(t, store)
	s.nodeMap.Add(nodeEntry{NodeID: "replica"})
	s.addFollowStream("replica")
	if err := s.chunkBuffer.bufferRecord(t.Context(), testReplicatedRecord(42, nil)); err != nil {
		t.Fatal(err)
	}
	err := s.changeMembership(t.Context(), "replica", func() error {
		t.Fatal("changed membership after a failed flush")
		return nil
	})
	if err == nil || len(s.replicas.All()) != 1 || len(s.chunkBuffer.records) != 1 {
		t.Fatalf("failed flush: err=%v replicas=%v records=%d", err, s.replicas.All(), len(s.chunkBuffer.records))
	}
}

// TestRemoveVoter flushes the old quorum's writes before dropping the stream.
func TestRemoveVoter(t *testing.T) {
	store := &memory.Bucket{}
	s := newChunkBufferTestServer(t, store)
	s.nodeMap.Add(nodeEntry{NodeID: "replica"})
	session := s.addFollowStream("replica")
	if err := s.chunkBuffer.bufferRecord(t.Context(), testReplicatedRecord(42, nil)); err != nil {
		t.Fatal(err)
	}
	err := s.changeMembership(t.Context(), "replica", func() error {
		chunks, err := store.List(t.Context(), "chunks/")
		if err != nil || len(chunks.Objects) != 1 || chunks.NextPageToken != "" {
			t.Fatalf("removed voter before flush: %v, %v", chunks, err)
		}
		s.nodeMap.Remove("replica")
		return nil
	})
	if err != nil || len(s.replicas.All()) != 0 {
		t.Fatalf("removal: err=%v replicas=%v", err, s.replicas.All())
	}
	select {
	case <-session.done:
	default:
		t.Fatal("removed replica still has a Follow stream")
	}
}

// TestSendHeartbeatRequiresPrimary checks that replicas reject Primary heartbeats.
func TestSendHeartbeatRequiresPrimary(t *testing.T) {
	state := nodestate.New(slog.Default())
	srv := newTestServer(t, state, 100*time.Millisecond, 2)

	// State is PrimaryReplica by default, so SendHeartbeat should fail
	_, err := srv.SendHeartbeat(context.Background(), &proto.NodeState{
		NodeId:      "node-a",
		HealthState: proto.HealthState_HEALTH_HEALTHY,
	})
	if err == nil {
		t.Fatal("expected error when node is not primary")
	}
}

// TestSendHeartbeatSuccess checks that a Starting Primary tracks a known replica.
func TestSendHeartbeatSuccess(t *testing.T) {
	state := nodestate.New(slog.Default())
	srv := newTestServer(t, state, 100*time.Millisecond, 2)

	if err := state.SetPrimary(nodestate.PrimaryStarting); err != nil {
		t.Fatal(err)
	}

	srv.nodeMap.Add(nodeEntry{NodeID: "node-a"})
	srv.replicas.Add("node-a")

	_, err := srv.SendHeartbeat(context.Background(), &proto.NodeState{
		NodeId:         "node-a",
		HealthState:    proto.HealthState_HEALTH_HEALTHY,
		PrimaryState:   proto.PrimaryState_PRIMARY_REPLICA,
		LatestRevision: 10,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	entry, ok := srv.replicas.Get("node-a")
	if !ok {
		t.Fatal("expected node-a in replica map")
	}
	if entry.Health() != nodestate.HealthHealthy {
		t.Fatalf("expected healthy, got %s", entry.Health())
	}
	if entry.LatestRevision.Load() != 10 {
		t.Fatalf("expected revision 10, got %d", entry.LatestRevision.Load())
	}
}

// TestSendHeartbeatBeforeFollow updates membership without granting quorum eligibility.
func TestSendHeartbeatBeforeFollow(t *testing.T) {
	state := nodestate.New(slog.Default())
	srv := newTestServer(t, state, 100*time.Millisecond, 2)

	if err := state.SetPrimary(nodestate.PrimaryStarting); err != nil {
		t.Fatal(err)
	}

	srv.nodeMap.Add(nodeEntry{NodeID: "node-a"})
	_, err := srv.SendHeartbeat(context.Background(), &proto.NodeState{
		NodeId:      "node-a",
		HealthState: proto.HealthState_HEALTH_HEALTHY,
	})
	entry, ok := srv.nodeMap.Get("node-a")
	if err != nil || !ok || entry.HealthState != nodestate.HealthHealthy || len(srv.replicas.All()) != 0 {
		t.Fatalf("pre-Follow heartbeat: entry=%+v err=%v", entry, err)
	}
}

// TestDegradationCheck covers a healthy replica that missed its heartbeat deadline.
func TestDegradationCheck(t *testing.T) {
	state := nodestate.New(slog.Default())
	srv := newTestServer(t, state, 50*time.Millisecond, 2)

	if err := state.SetPrimary(nodestate.PrimaryStarting); err != nil {
		t.Fatal(err)
	}

	entry := srv.replicas.Add("node-a")
	entry.SetHealth(nodestate.HealthHealthy)
	entry.LastHeartbeat.Store(time.Now().Add(-200 * time.Millisecond).UnixNano())

	srv.checkDegradation()

	if entry.Health() != nodestate.HealthDegraded {
		t.Fatal("expected node-a to be marked degraded")
	}
}

// TestDegradationSkipsAlreadyDegraded checks that a stale replica stays degraded.
func TestDegradationSkipsAlreadyDegraded(t *testing.T) {
	state := nodestate.New(slog.Default())
	srv := newTestServer(t, state, 50*time.Millisecond, 2)

	entry := srv.replicas.Add("node-a")
	entry.SetHealth(nodestate.HealthDegraded)
	entry.LastHeartbeat.Store(time.Now().Add(-time.Hour).UnixNano())

	srv.checkDegradation()

	if entry.Health() != nodestate.HealthDegraded {
		t.Fatal("expected node-a to remain degraded")
	}
}

// TestGracefulDrainActivePrimary checks that draining flushes the last record.
func TestGracefulDrainActivePrimary(t *testing.T) {
	srv := newChunkBufferTestServer(t, &memory.Bucket{})

	// Buffer a record so the flush has work to do.
	record := &proto.Record{Revision: 1, Key: []byte("key"), Value: []byte("val")}
	srv.chunkBuffer.records = append(srv.chunkBuffer.records, record)
	srv.chunkBuffer.bytes = 10

	ctx := context.Background()
	if err := srv.GracefulDrain(ctx); err != nil {
		t.Fatalf("GracefulDrain error: %v", err)
	}

	if srv.state.Primary() != nodestate.PrimaryDraining {
		t.Fatalf("expected draining, got %s", srv.state.Primary())
	}

	// Verify chunk buffer was flushed.
	if len(srv.chunkBuffer.records) != 0 {
		t.Fatalf("expected chunk buffer empty, got %d records", len(srv.chunkBuffer.records))
	}
}

// TestGracefulDrainNoOpForReplica checks that replicas need no chunk buffer.
func TestGracefulDrainNoOpForReplica(t *testing.T) {
	srv := newTestServer(t, nodestate.New(slog.Default()), 0, 0)

	if err := srv.GracefulDrain(context.Background()); err != nil {
		t.Fatalf("GracefulDrain for replica should succeed: %v", err)
	}
}

// TestGracefulDrainFromStarting covers shutdown during preflight.
func TestGracefulDrainFromStarting(t *testing.T) {
	store := &memory.Bucket{}
	state := nodestate.New(slog.Default())
	if err := state.SetPrimary(nodestate.PrimaryStarting); err != nil {
		t.Fatal(err)
	}

	srv := newTestServer(t, state, 0, 0)
	srv.chunkBuffer = newChunkBuffer(srv.logger, state, store, "node-a", 0, 0, nil, srv.writeLease)

	if err := srv.GracefulDrain(context.Background()); err != nil {
		t.Fatalf("GracefulDrain error: %v", err)
	}

	if state.Primary() != nodestate.PrimaryDraining {
		t.Fatalf("expected draining, got %s", state.Primary())
	}
}

// TestResignLeadership checks that a drained Primary returns to Replica.
func TestResignLeadership(t *testing.T) {
	state := nodestate.New(slog.Default())
	if err := state.SetPrimary(nodestate.PrimaryStarting); err != nil {
		t.Fatal(err)
	}
	if err := state.SetPrimary(nodestate.PrimaryActive); err != nil {
		t.Fatal(err)
	}
	if err := state.SetPrimary(nodestate.PrimaryDraining); err != nil {
		t.Fatal(err)
	}

	srv := newTestServer(t, state, 0, 0)

	if err := srv.ResignLeadership(); err != nil {
		t.Fatalf("ResignLeadership error: %v", err)
	}

	if state.Primary() != nodestate.PrimaryReplica {
		t.Fatalf("expected replica, got %s", state.Primary())
	}
}

// TestResignLeadershipRequiresDraining prevents an Active Primary from skipping drain.
func TestResignLeadershipRequiresDraining(t *testing.T) {
	state := nodestate.New(slog.Default())
	if err := state.SetPrimary(nodestate.PrimaryStarting); err != nil {
		t.Fatal(err)
	}
	if err := state.SetPrimary(nodestate.PrimaryActive); err != nil {
		t.Fatal(err)
	}

	srv := newTestServer(t, state, 0, 0)

	if err := srv.ResignLeadership(); err == nil {
		t.Fatal("expected error when not draining")
	}
}
