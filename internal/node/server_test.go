// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package node

import (
	"context"
	"fmt"
	"log/slog"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/peerclient"
	"github.com/netsy-dev/netsy/v2/internal/proto"
)

type mockRevisionSource struct {
	revision int64
	err      error
}

func (m *mockRevisionSource) LatestRevision() (int64, error) {
	return m.revision, m.err
}

type mockWatchRevisionSource struct {
	minRevision int64
	floorErr    error
}

func (m *mockWatchRevisionSource) MinWatchRevision() int64 {
	return m.minRevision
}

func (m *mockWatchRevisionSource) SetWatchAdmissionFloor(_ int64) error {
	return m.floorErr
}

func newTestServer(revision int64) *Server {
	state := nodestate.New(slog.Default())
	_ = state.SetHealth(nodestate.HealthHealthy)

	mgr := peerclient.NewManager(slog.Default(), "node-a", nil, state)

	return NewServer(
		slog.Default(),
		"node-a",
		1000,
		state,
		&mockRevisionSource{revision: revision},
		mgr,
		&mockWatchRevisionSource{minRevision: -1},
	)
}

func TestGetNodeState(t *testing.T) {
	srv := newTestServer(42)

	resp, err := srv.GetNodeState(context.Background(), &emptypb.Empty{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if resp.GetNodeId() != "node-a" {
		t.Fatalf("expected node-a, got %s", resp.GetNodeId())
	}
	if resp.GetLatestRevision() != 42 {
		t.Fatalf("expected revision 42, got %d", resp.GetLatestRevision())
	}
	if resp.GetStartTime() != 1000 {
		t.Fatalf("expected start time 1000, got %d", resp.GetStartTime())
	}
	if resp.GetHealthState() != proto.HealthState_HEALTH_HEALTHY {
		t.Fatalf("expected healthy, got %v", resp.GetHealthState())
	}
	if resp.GetPrimaryState() != proto.PrimaryState_PRIMARY_REPLICA {
		t.Fatalf("expected replica, got %v", resp.GetPrimaryState())
	}
}

func TestGetMinWatchRevisionWithActiveWatches(t *testing.T) {
	state := nodestate.New(slog.Default())
	_ = state.SetHealth(nodestate.HealthHealthy)
	state.SetCommitted(100)

	mgr := peerclient.NewManager(slog.Default(), "node-a", nil, state)

	srv := NewServer(
		slog.Default(),
		"node-a",
		1000,
		state,
		&mockRevisionSource{revision: 100},
		mgr,
		&mockWatchRevisionSource{minRevision: 50},
	)

	resp, err := srv.GetMinWatchRevision(context.Background(), &emptypb.Empty{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetMinRevision() != 50 {
		t.Fatalf("expected min_revision 50, got %d", resp.GetMinRevision())
	}
}

func TestGetMinWatchRevisionNoWatches(t *testing.T) {
	state := nodestate.New(slog.Default())
	_ = state.SetHealth(nodestate.HealthHealthy)
	state.SetCommitted(100)

	mgr := peerclient.NewManager(slog.Default(), "node-a", nil, state)

	srv := NewServer(
		slog.Default(),
		"node-a",
		1000,
		state,
		&mockRevisionSource{revision: 100},
		mgr,
		&mockWatchRevisionSource{minRevision: -1},
	)

	resp, err := srv.GetMinWatchRevision(context.Background(), &emptypb.Empty{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetMinRevision() != 100 {
		t.Fatalf("expected min_revision 100 (committed_revision), got %d", resp.GetMinRevision())
	}
}

func TestSendCompactionNoticeAccepted(t *testing.T) {
	state := nodestate.New(slog.Default())
	_ = state.SetHealth(nodestate.HealthHealthy)

	mgr := peerclient.NewManager(slog.Default(), "node-a", nil, state)

	srv := NewServer(
		slog.Default(),
		"node-a",
		1000,
		state,
		&mockRevisionSource{revision: 100},
		mgr,
		&mockWatchRevisionSource{minRevision: 50, floorErr: nil},
	)

	resp, err := srv.SendCompactionNotice(context.Background(), &proto.CompactionNotice{
		CompactionRevision: 40,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !resp.GetConfirmed() {
		t.Fatal("expected confirmed=true")
	}
}

func TestSendCompactionNoticeRejected(t *testing.T) {
	state := nodestate.New(slog.Default())
	_ = state.SetHealth(nodestate.HealthHealthy)

	mgr := peerclient.NewManager(slog.Default(), "node-a", nil, state)

	srv := NewServer(
		slog.Default(),
		"node-a",
		1000,
		state,
		&mockRevisionSource{revision: 100},
		mgr,
		&mockWatchRevisionSource{minRevision: 50, floorErr: fmt.Errorf("active watch exists below proposed compaction revision")},
	)

	resp, err := srv.SendCompactionNotice(context.Background(), &proto.CompactionNotice{
		CompactionRevision: 60,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetConfirmed() {
		t.Fatal("expected confirmed=false")
	}
}

// TestPushClusterState checks that stale or conflicting updates leave Cluster State intact.
func TestPushClusterState(t *testing.T) {
	srv := newTestServer(0)
	t.Cleanup(srv.peers.Close)
	for _, tt := range []struct {
		id   string
		term uint64
		code codes.Code
	}{
		{"", 0, codes.InvalidArgument},
		{"node-a", 8, codes.FailedPrecondition},
		{"node-b", 5, codes.OK},
		{"node-b", 5, codes.OK},
		{"node-c", 5, codes.FailedPrecondition},
		{"node-c", 6, codes.OK},
		{"node-b", 5, codes.FailedPrecondition},
		{"node-c", 0, codes.FailedPrecondition},
		{"node-b", 7, codes.OK},
	} {
		before := srv.state.ClusterState()
		cs := nodestate.ClusterState{Primary: nodestate.NodeInfo{NodeID: tt.id, MemberID: 2}, PrimaryTerm: tt.term, PrimaryState: nodestate.PrimaryActive}
		_, err := srv.PushClusterState(t.Context(), nodestate.ClusterStateToProto(cs))
		if status.Code(err) != tt.code {
			t.Fatalf("push %+v: got %v, want %v", cs, err, tt.code)
		}
		want := before
		if err == nil {
			want = cs
		}
		if got := srv.state.ClusterState(); got != want || srv.state.Primary() != nodestate.PrimaryReplica {
			t.Fatalf("push %+v: got %+v (%s), want %+v (replica)", cs, got, srv.state.Primary(), want)
		}
	}
}

// TestSendHandoverNotice checks that a notice wakes the election loop once.
func TestSendHandoverNotice(t *testing.T) {
	srv := newTestServer(0)
	calls := 0
	srv.SetOnHandover(func() { calls++ })
	if _, err := srv.SendHandoverNotice(t.Context(), &emptypb.Empty{}); err != nil || calls != 1 {
		t.Fatalf("SendHandoverNotice: err = %v, calls = %d, want one", err, calls)
	}
}
