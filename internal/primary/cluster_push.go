// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/netsy-dev/netsy/v2/internal/discovery"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
)

// TrackHolder uses s3lect's regular checks to detect missed Cluster State
// updates. Once the Replica knows the Active Primary, it needs no extra requests.
func (r *Election) TrackHolder(ctx context.Context) {
	for {
		holder, err := r.lease.WaitForNextElection(ctx, time.Now())
		if err != nil {
			return
		}
		cs := r.server.state.ClusterState()
		if holder.IsLeader || holder.LeaderID == "" || holder.LeaderID == r.server.config.NodeID || holder.Term < cs.PrimaryTerm {
			continue
		}
		if holder.Term > cs.PrimaryTerm {
			reg, err := discovery.ReadNodeRegistration(ctx, r.server.storageClient, holder.LeaderID)
			if err != nil {
				continue
			}
			r.server.peerClients.ApplyClusterState(ctx, nodestate.ClusterState{
				Primary:     nodestate.NodeInfo{NodeID: holder.LeaderID, PeerAdvertiseAddr: reg.PeerAdvertiseAddress},
				PrimaryTerm: holder.Term,
			})
		} else if cs.PrimaryState == nodestate.PrimaryActive {
			continue
		}
		if client := r.server.peerClients.PrimaryClient(); client != nil {
			query, cancel := context.WithTimeout(ctx, time.Second)
			msg, err := client.GetClusterState(query, &emptypb.Empty{})
			cancel()
			if err == nil && msg.GetPrimary().GetNodeId() == holder.LeaderID && msg.GetPrimaryTerm() == holder.Term {
				r.server.peerClients.ApplyClusterState(ctx, nodestate.ClusterStateFromProto(msg))
			}
		}
	}
}

// pushNodeCount updates the Primary's local count of registered Nodes.
// The Primary sizes majority quorum from this count, so it must change
// whenever a Node registers or deregisters between elections.
func (s *Server) pushNodeCount(ctx context.Context) {
	s.pushMu.Lock()
	defer s.pushMu.Unlock()
	cs := s.state.ClusterState()
	if cs.Primary.NodeID != "" && s.requireLeader() == nil {
		cs.NodeCount = s.nodeMap.Count()
		s.peerClients.ApplyClusterState(ctx, cs)
	}
}

// pushClusterState updates the local Cluster State, then sends it to the
// other registered Nodes in parallel. The first push announces the Starting
// Primary. The second tells Replicas they can open their Follow streams.
func (s *Server) pushClusterState(ctx context.Context) {
	s.pushMu.Lock()
	cs := s.state.ClusterState()
	if ctx.Err() != nil || s.requireLeader() != nil {
		s.pushMu.Unlock()
		return
	}
	cs.NodeCount = s.nodeMap.Count()
	cs.PrimaryState = s.state.Primary()
	cs.Primary.MemberID = s.state.MemberID()
	s.peerClients.ApplyClusterState(ctx, cs)
	s.pushMu.Unlock()

	msg := nodestate.ClusterStateToProto(cs)
	var wg sync.WaitGroup
	for _, e := range s.nodeMap.All() {
		if e.NodeID == s.config.NodeID {
			continue
		}
		wg.Go(func() {
			pushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if err := s.peerClients.PushClusterStateTo(pushCtx, e.PeerAdvertiseAddress, msg); err != nil {
				s.logger.Warn("failed to push cluster state", "node_id", e.NodeID, "error", err)
			}
		})
	}
	wg.Wait()
}
