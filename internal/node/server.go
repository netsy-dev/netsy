// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package node

import (
	"context"
	"log/slog"
	"sync/atomic"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/peerclient"
	"github.com/netsy-dev/netsy/v2/internal/proto"
)

// RevisionSource provides the latest revision for node state queries.
type RevisionSource interface {
	LatestRevision() (int64, error)
}

// WatchRevisionSource provides the minimum watch revision across all
// active watches on this node. Returns -1 when no watches are active.
// It also supports setting the watch-admission floor for the compaction
// notice protocol.
type WatchRevisionSource interface {
	MinWatchRevision() int64
	SetWatchAdmissionFloor(revision int64) error
}

// Server implements the Node gRPC service on every Node. The Primary calls
// it to check Revisions, push Cluster State and coordinate compaction.
type Server struct {
	proto.UnimplementedNodeServer

	logger     *slog.Logger
	nodeID     string
	startTime  int64
	state      *nodestate.State
	db         RevisionSource
	peers      *peerclient.Manager
	watches    WatchRevisionSource
	onHandover atomic.Pointer[func()]
	onStarting func(context.Context)
}

// NewServer creates a new Node gRPC server.
func NewServer(
	logger *slog.Logger,
	nodeID string,
	startTime int64,
	state *nodestate.State,
	db RevisionSource,
	peers *peerclient.Manager,
	watches WatchRevisionSource,
) *Server {
	return &Server{
		logger:    logger,
		nodeID:    nodeID,
		startTime: startTime,
		state:     state,
		db:        db,
		peers:     peers,
		watches:   watches,
	}
}

// GetNodeState returns the Node's health, role, latest Revision and start
// time so the Primary can compare candidates during the Revision audit.
func (s *Server) GetNodeState(_ context.Context, _ *emptypb.Empty) (*proto.NodeState, error) {
	latestRevision, err := s.db.LatestRevision()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to get latest revision: %v", err)
	}

	return &proto.NodeState{
		NodeId:         s.nodeID,
		HealthState:    nodestate.HealthToProto(s.state.Health()),
		PrimaryState:   nodestate.PrimaryToProto(s.state.Primary()),
		LatestRevision: latestRevision,
		StartTime:      s.startTime,
	}, nil
}

// SetOnHandover installs the election wake-up callback.
func (s *Server) SetOnHandover(fn func()) {
	s.onHandover.Store(&fn)
}

// SendHandoverNotice prompts the local election loop to check for a new term.
func (s *Server) SendHandoverNotice(_ context.Context, _ *emptypb.Empty) (*emptypb.Empty, error) {
	if wake := s.onHandover.Load(); wake != nil && *wake != nil {
		(*wake)()
	}
	return &emptypb.Empty{}, nil
}

// SetOnStarting installs the heartbeat probe used before a revision audit.
func (s *Server) SetOnStarting(fn func(context.Context)) { s.onStarting = fn }

// PushClusterState validates and applies a Cluster State update from the
// Primary. It rejects stale or conflicting updates and any attempt to make
// this Node Primary remotely. Only a local election win can do that.
func (s *Server) PushClusterState(ctx context.Context, req *proto.ClusterState) (*emptypb.Empty, error) {
	cs := nodestate.ClusterStateFromProto(req)
	if cs.Primary.NodeID == "" {
		return nil, status.Error(codes.InvalidArgument, "primary node_id is required")
	}
	if cs.Primary.NodeID == s.nodeID {
		return nil, status.Error(codes.FailedPrecondition, "remote push cannot elect this node")
	}
	if !s.peers.ApplyClusterState(ctx, cs) {
		return nil, status.Errorf(codes.FailedPrecondition, "stale or conflicting primary %s at term %d", cs.Primary.NodeID, cs.PrimaryTerm)
	}
	if cs.PrimaryState == nodestate.PrimaryStarting && s.onStarting != nil {
		s.onStarting(ctx)
	}
	return &emptypb.Empty{}, nil
}

// GetMinWatchRevision returns the minimum revision across all active
// watches on this node. If no watches are active, the current
// committed revision is returned instead, indicating that this node
// has no outstanding watchers/watches below that point.
func (s *Server) GetMinWatchRevision(_ context.Context, _ *emptypb.Empty) (*proto.MinWatchRevisionResponse, error) {
	minRev := s.watches.MinWatchRevision()
	if minRev < 0 {
		minRev = s.state.Committed()
	}

	return &proto.MinWatchRevisionResponse{
		MinRevision: minRev,
	}, nil
}

// SendCompactionNotice handles a compaction notice from the Primary.
// It atomically raises the watch-admission floor to the proposed
// compaction revision and validates that no active watch would be
// invalidated. Returns confirmed=true on success, confirmed=false
// if an active watch exists below the proposed revision.
func (s *Server) SendCompactionNotice(_ context.Context, req *proto.CompactionNotice) (*proto.CompactionNoticeResponse, error) {
	revision := req.GetCompactionRevision()

	if err := s.watches.SetWatchAdmissionFloor(revision); err != nil {
		s.logger.Warn("compaction notice rejected",
			"compaction_revision", revision,
			"reason", err,
		)
		return &proto.CompactionNoticeResponse{Confirmed: false}, nil
	}

	s.logger.Info("compaction notice accepted",
		"compaction_revision", revision,
	)
	return &proto.CompactionNoticeResponse{Confirmed: true}, nil
}
