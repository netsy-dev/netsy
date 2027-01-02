// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/proto"
)

const electionRetryInterval = 500 * time.Millisecond

// electPrimaryOnce selects the Healthy Node with the highest Revision.
// With quorum enabled, the audit fails if only unhealthy Nodes have the latest write.
func (s *Server) electPrimaryOnce(ctx context.Context) (nodestate.NodeInfo, error) {
	nodes, err := s.collectNodeStates(ctx)
	if err != nil {
		return nodestate.NodeInfo{}, fmt.Errorf("collect node states: %w", err)
	}
	s.logger.Info("election_stage_completed", "role", "primary", "stage", "collect_node_states", "contacted_nodes", len(nodes))

	var best nodeEntry
	var latest int64
	healthy := 0
	for _, n := range nodes {
		latest = max(latest, n.LatestRevision)
		if n.HealthState == nodestate.HealthDegraded {
			continue
		}
		holder := n.NodeID == s.config.NodeID && n.PrimaryState == nodestate.PrimaryStarting
		if !holder && n.PrimaryState != nodestate.PrimaryReplica {
			return nodestate.NodeInfo{}, fmt.Errorf("non-degraded node %s has primary state %s", n.NodeID, n.PrimaryState)
		}
		if n.HealthState != nodestate.HealthHealthy {
			continue
		}
		if healthy == 0 || s.prefer(n, best) {
			best = n
		}
		healthy++
	}
	if healthy == 0 {
		return nodestate.NodeInfo{}, fmt.Errorf("no healthy candidates for primary election")
	}
	if *s.config.Replication.Quorum != 0 && best.LatestRevision < latest {
		return nodestate.NodeInfo{}, fmt.Errorf("no healthy candidate at reported revision %d", latest)
	}
	s.logger.Info("election_stage_completed", "role", "primary", "stage", "candidate_selection", "healthy_candidates", healthy)
	return nodestate.NodeInfo{NodeID: best.NodeID, MemberID: best.MemberID, PeerAdvertiseAddr: best.PeerAdvertiseAddress}, nil
}

// prefer breaks Revision ties in favour of the current Primary, then the newest Node.
func (s *Server) prefer(a, b nodeEntry) bool {
	if a.LatestRevision != b.LatestRevision {
		return a.LatestRevision > b.LatestRevision
	}
	if a.NodeID == s.config.NodeID || b.NodeID == s.config.NodeID {
		return a.NodeID == s.config.NodeID
	}
	return a.StartTime > b.StartTime
}

// checkPreviousPrimary waits for the previous Primary to finish draining.
// If it is still Active or was seen draining, the audit must run again.
// If it never responds, the audit can proceed after the timeout.
func (s *Server) checkPreviousPrimary(ctx context.Context, prev nodeEntry) (*proto.NodeState, error) {
	// Give the previous Primary at least one heartbeat degradation window.
	timeout := max(5*time.Second, s.degradationWindow)
	probe, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var draining bool
	for probe.Err() == nil {
		state, err := s.peerClients.GetNodeState(probe, prev.PeerAdvertiseAddress)
		if err != nil {
			s.logger.Debug("cannot reach previous primary", "node_id", prev.NodeID, "error", err)
			if s.retryMetrics != nil {
				s.retryMetrics.Inc("election_contact")
			}
		} else {
			if state.GetNodeId() != prev.NodeID {
				return nil, fmt.Errorf("previous primary %s: got response from %q", prev.NodeID, state.GetNodeId())
			}
			switch nodestate.PrimaryFromProto(state.GetPrimaryState()) {
			case nodestate.PrimaryReplica:
				if draining {
					return nil, fmt.Errorf("previous primary finished draining; refresh revisions")
				}
				return state, nil
			case nodestate.PrimaryActive:
				return nil, fmt.Errorf("previous primary %s is still active", prev.NodeID)
			default:
				draining = true
			}
		}
		select {
		case <-probe.Done():
		case <-time.After(electionRetryInterval):
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.logger.Warn("previous primary check timed out", "node_id", prev.NodeID, "timeout", timeout)
	if draining {
		return nil, fmt.Errorf("previous primary was draining; refresh revisions")
	}
	return nil, nil
}

// collectNodeStates checks the previous Primary in parallel with the other Nodes.
// Static quorum requires replies from all registered peers, majority quorum
// counts the local Node towards a majority, and disabled quorum uses cached
// Heartbeats after checking the previous Primary.
func (s *Server) collectNodeStates(ctx context.Context) ([]nodeEntry, error) {
	nodes := s.nodeMap.All()
	if len(nodes) == 0 {
		return nil, fmt.Errorf("no registered nodes")
	}
	probePeers := *s.config.Replication.Quorum != 0
	var wg sync.WaitGroup
	states := make([]*proto.NodeState, len(nodes))
	errs := make([]error, len(nodes))
	// After a cold start any peer could be the previous writer. Check them
	// in parallel so the safety window only costs one timeout.
	vetoes := make([]error, len(nodes))
	for i, n := range nodes {
		if n.NodeID == s.config.NodeID {
			continue
		}
		if s.unknownPredecessor || n.NodeID == s.previousPrimary {
			wg.Go(func() {
				states[i], vetoes[i] = s.checkPreviousPrimary(ctx, n)
				if states[i] == nil {
					errs[i] = fmt.Errorf("peer unreachable")
				}
			})
			continue
		}
		if !probePeers {
			continue
		}
		wg.Go(func() {
			probe, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			states[i], errs[i] = s.peerClients.GetNodeState(probe, n.PeerAdvertiseAddress)
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for _, veto := range vetoes {
		if veto != nil {
			return nil, veto
		}
	}
	s.unknownPredecessor = false
	s.previousPrimary = ""
	if !probePeers {
		nodes = s.nodeMap.All()
	}
	rev, err := s.db.LatestRevision()
	if err != nil {
		return nil, fmt.Errorf("read local revision: %w", err)
	}

	contacted := nodes[:0]
	failures := errs[:0]
	for i, n := range nodes {
		if n.NodeID == s.config.NodeID {
			n.LatestRevision = rev
			n.HealthState = s.state.Health()
			n.PrimaryState = s.state.Primary()
			n.StartTime = s.localStartTime
		} else if probePeers {
			if errs[i] != nil {
				failures = append(failures, fmt.Errorf("node %s: %w", n.NodeID, errs[i]))
				continue
			}
			state := states[i]
			if state.GetNodeId() != n.NodeID {
				failures = append(failures, fmt.Errorf("node %s: got response from %q", n.NodeID, state.GetNodeId()))
				continue
			}
			n.HealthState = nodestate.HealthFromProto(state.GetHealthState())
			n.PrimaryState = nodestate.PrimaryFromProto(state.GetPrimaryState())
			n.LatestRevision = state.GetLatestRevision()
			n.StartTime = state.GetStartTime()
		}
		contacted = append(contacted, n)
	}
	if !probePeers {
		return contacted, nil
	}
	if s.metrics != nil {
		s.metrics.PrimaryElectionContacts.WithLabelValues("success").Add(float64(len(contacted)))
		s.metrics.PrimaryElectionContacts.WithLabelValues("failure").Add(float64(len(failures)))
	}
	// Static quorum requires every registered node, regardless of write quorum.
	required := len(nodes)
	switch *s.config.Replication.Quorum {
	case -1:
		required = len(nodes)/2 + 1
	case 0:
		required = 1
	}
	if len(contacted) < required {
		return nil, fmt.Errorf("election requires %d of %d nodes, contacted %d: %v", required, len(nodes), len(contacted), failures)
	}
	return contacted, nil
}
