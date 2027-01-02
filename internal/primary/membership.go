// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/podplane/adapters/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/netsy-dev/netsy/v2/internal/discovery"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/proto"
)

// registered reports whether a peer may contribute receipts.
func (s *Server) registered(id string) bool {
	_, ok := s.nodeMap.Get(id)
	return ok && id != s.config.NodeID
}

// RegisterNode returns the Node's stable etcd member ID and the current Cluster State.
// Registered Nodes can reconnect during the Revision audit. New Nodes must
// wait until the Primary is Active so they can't change the quorum mid-election.
func (s *Server) RegisterNode(ctx context.Context, req *proto.RegisterNodeRequest) (resp *proto.RegisterNodeResponse, err error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	if req.GetNodeId() == "" || req.GetClientAdvertiseAddress() == "" || req.GetPeerAdvertiseAddress() == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id, client_advertise_address, and peer_advertise_address are required")
	}
	if !s.nodeMap.Ready() {
		return nil, status.Error(codes.Unavailable, "primary is still bootstrapping")
	}

	s.logger.Debug("registering node",
		"node_id", req.GetNodeId(),
		"client_addr", req.GetClientAdvertiseAddress(),
		"peer_addr", req.GetPeerAdvertiseAddress(),
	)

	// Returning members must be able to finish startup and answer the audit.
	if entry, ok := s.nodeMap.Get(req.GetNodeId()); ok {
		if entry.ClientAdvertiseAddress != req.GetClientAdvertiseAddress() || entry.PeerAdvertiseAddress != req.GetPeerAdvertiseAddress() {
			return nil, status.Error(codes.AlreadyExists, "node registered with different addresses")
		}
		return s.registrationResponse(entry.MemberID), nil
	}
	if s.state.Primary() != nodestate.PrimaryActive {
		return nil, status.Error(codes.Unavailable, "waiting for an active primary to admit new nodes")
	}
	regStart := time.Now()
	var memberID uint64
	err = s.changeMembership(ctx, req.GetNodeId(), func() error {
		if err := s.requireLeader(); err != nil {
			return err
		}
		if s.state.Primary() != nodestate.PrimaryActive || !s.nodeMap.Ready() {
			return status.Error(codes.Unavailable, "primary cannot register nodes")
		}
		reg := discovery.NodeRegistration{
			NodeID:                 req.GetNodeId(),
			ClientAdvertiseAddress: req.GetClientAdvertiseAddress(),
			PeerAdvertiseAddress:   req.GetPeerAdvertiseAddress(),
		}
		id, err := s.allocateOrReuseMemberID(ctx, reg.NodeID)
		if err != nil {
			return fmt.Errorf("allocate member ID: %w", err)
		}
		// A previous registration may have reached storage before timing out.
		previous, err := discovery.ReadNodeRegistration(ctx, s.storageClient, reg.NodeID)
		if err == nil {
			if !previous.Matches(reg) {
				return status.Error(codes.AlreadyExists, "node registered with different addresses")
			}
			reg.Version = previous.Version
		} else if !errors.Is(err, storage.ErrNotFound) {
			return fmt.Errorf("read registration: %w", err)
		}
		if err := s.requireLeader(); err != nil {
			return err
		}
		if err := discovery.WriteNodeRegistration(ctx, s.storageClient, &reg); err != nil {
			return fmt.Errorf("persist registration: %w", err)
		}
		memberID = id
		s.addNode(reg, id)
		s.pushNodeCount(ctx)
		return nil
	})
	if err != nil {
		return nil, err
	}

	s.logger.Info("node_registered",
		"target_node_id", req.GetNodeId(),
		"member_id", memberID,
		"trigger", "direct",
		"duration_ms", time.Since(regStart).Milliseconds(),
	)

	return s.registrationResponse(memberID), nil
}

// registrationResponse includes the current membership even before the first push.
func (s *Server) registrationResponse(memberID uint64) *proto.RegisterNodeResponse {
	return &proto.RegisterNodeResponse{MemberId: memberID, ClusterState: s.clusterState()}
}

// DeregisterNode removes a Replica from the node map and deletes its registration
// file. Its member ID stays in members.json so it can rejoin with the same ID.
func (s *Server) DeregisterNode(ctx context.Context, req *proto.DeregisterNodeRequest) (_ *emptypb.Empty, err error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	if req.GetNodeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id is required")
	}

	nodeID := req.GetNodeId()

	entry, ok := s.nodeMap.Get(nodeID)
	if !ok {
		return &emptypb.Empty{}, nil
	}
	if err := s.removeReplica(ctx, entry); err != nil {
		return nil, err
	}

	s.logger.Info("node_deregistered",
		"target_node_id", nodeID,
		"member_id", entry.MemberID,
		"trigger", "direct",
		"reason", "shutdown",
	)
	return &emptypb.Empty{}, nil
}

// removeReplica rechecks the registration after waiting for outstanding writes.
func (s *Server) removeReplica(ctx context.Context, entry nodeEntry) error {
	return s.changeMembership(ctx, entry.NodeID, func() error {
		if err := s.requireLeader(); err != nil {
			return err
		}
		if entry.NodeID == s.config.NodeID || s.state.Primary() != nodestate.PrimaryActive {
			return status.Error(codes.FailedPrecondition, "only an active primary can remove replicas")
		}
		current, ok := s.nodeMap.Get(entry.NodeID)
		if !ok || current.RegistrationVersion != entry.RegistrationVersion || current.DegradedAt != entry.DegradedAt {
			return status.Error(codes.Aborted, "registration changed")
		}
		if err := discovery.DeleteNodeRegistration(ctx, s.storageClient, entry.NodeID, entry.RegistrationVersion); err != nil {
			return err
		}
		s.nodeMap.Remove(entry.NodeID)
		s.pushNodeCount(ctx)
		return nil
	})
}

// GetClusterState returns the current cluster state as known by the Primary.
func (s *Server) GetClusterState(_ context.Context, _ *emptypb.Empty) (resp *proto.ClusterState, err error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	if !s.nodeMap.Ready() {
		return nil, status.Error(codes.Unavailable, "primary is still bootstrapping")
	}

	return s.clusterState(), nil
}

// clusterState includes changes since the last push, such as the start of a drain.
func (s *Server) clusterState() *proto.ClusterState {
	cs := s.state.ClusterState()
	cs.PrimaryState = s.state.Primary()
	cs.NodeCount = s.nodeMap.Count()
	return nodestate.ClusterStateToProto(cs)
}

// observeHeartbeat records heartbeats sent alone or in Receipts.
func (s *Server) observeHeartbeat(req *proto.NodeState) {
	if err := s.requireLeader(); err != nil {
		return
	}

	health := nodestate.HealthFromProto(req.GetHealthState())
	primary := nodestate.PrimaryFromProto(req.GetPrimaryState())

	s.nodeMap.UpdateHeartbeat(req.GetNodeId(), time.Now(), health, primary, req.GetLatestRevision(), req.GetStartTime())
}

// requireLeader checks that this Node is still Primary and holds the current
// s3lect term. The lease can expire before the local Primary state changes.
func (s *Server) requireLeader() error {
	if s.state.Primary() == nodestate.PrimaryReplica || s.holdsTerm == nil || !s.holdsTerm(s.state.ClusterState().PrimaryTerm) {
		return status.Error(codes.FailedPrecondition, "this node is not the primary")
	}
	return nil
}

// GetMemberList returns all registered Nodes from the Primary's in-memory
// node map once bootstrap has finished.
func (s *Server) GetMemberList(_ context.Context, _ *proto.GetMemberListRequest) (*proto.GetMemberListResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	if !s.nodeMap.Ready() {
		return nil, status.Error(codes.Unavailable, "primary is still bootstrapping")
	}

	entries := s.nodeMap.All()
	members := make([]*proto.MemberEntry, 0, len(entries))
	for _, e := range entries {
		members = append(members, &proto.MemberEntry{
			NodeId:                 e.NodeID,
			MemberId:               e.MemberID,
			ClientAdvertiseAddress: e.ClientAdvertiseAddress,
			PeerAdvertiseAddress:   e.PeerAdvertiseAddress,
		})
	}

	return &proto.GetMemberListResponse{Members: members}, nil
}

// allocateOrReuseMemberID reads members.json and reuses the Node's member ID
// or allocates a new one. If another writer changes the file before the
// conditional write succeeds, it reads the file again and retries.
func (s *Server) allocateOrReuseMemberID(ctx context.Context, nodeID string) (memberID uint64, err error) {
	const maxRetries = 5
	for attempt := range maxRetries {
		mf, err := discovery.ReadMembersFile(ctx, s.storageClient)
		if err != nil {
			return 0, fmt.Errorf("read members file: %w", err)
		}

		if id, ok := discovery.FindMemberID(mf, nodeID); ok {
			return id, nil
		}

		newID := discovery.AllocateMemberID(mf)
		mf.Members[nodeID] = newID

		if err := discovery.WriteMembersFile(ctx, s.storageClient, mf); err != nil {
			if errors.Is(err, storage.ErrPreconditionFailed) || errors.Is(err, storage.ErrConflict) {
				if s.retryMetrics != nil {
					s.retryMetrics.Inc("node_registration")
				}
				s.logger.Info("members.json write conflict, retrying",
					"attempt", attempt+1,
					"node_id", nodeID,
				)
				continue
			}
			return 0, fmt.Errorf("write members file: %w", err)
		}
		return newID, nil
	}
	return 0, fmt.Errorf("failed to allocate member_id after %d retries", maxRetries)
}
