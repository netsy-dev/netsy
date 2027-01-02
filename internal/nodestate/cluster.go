// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package nodestate

// NodeInfo identifies a Node and how to reach it.
type NodeInfo struct {
	NodeID            string
	MemberID          uint64
	PeerAdvertiseAddr string
}

// ClusterState holds the Primary and registered Node count as seen by this
// Node. The Primary sends it on registration and pushes updates when it
// starts and becomes Active. PrimaryTerm identifies the s3lect term so
// Nodes can reject delayed updates from a previous Primary.
type ClusterState struct {
	Primary      NodeInfo
	PrimaryTerm  uint64
	NodeCount    int
	PrimaryState PrimaryState // last state announced by the Primary
}

// ClusterState returns a copy of the current ClusterState.
func (s *State) ClusterState() ClusterState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cluster
}

// SetClusterState returns false for an older term, a conflicting Primary
// or an invalid state transition within the same term.
func (s *State) SetClusterState(cs ClusterState) bool {
	s.mu.Lock()
	current := s.cluster
	if cs.PrimaryTerm < current.PrimaryTerm || (cs.PrimaryTerm == current.PrimaryTerm &&
		current.Primary.NodeID != "" && cs.Primary.NodeID != current.Primary.NodeID) {
		s.mu.Unlock()
		return false
	}
	// A delayed reply must not undo a newer announcement in the same term.
	if cs.PrimaryTerm == current.PrimaryTerm && current.PrimaryState != "" &&
		cs.PrimaryState != current.PrimaryState && !validPrimaryTransition(current.PrimaryState, cs.PrimaryState) {
		s.mu.Unlock()
		return false
	}
	s.cluster = cs
	s.mu.Unlock()

	s.logger.Info("cluster_state_updated",
		"primary_state", cs.PrimaryState,
		"primary_node_id", cs.Primary.NodeID,
		"primary_term", cs.PrimaryTerm,
		"primary_peer_addr", cs.Primary.PeerAdvertiseAddr,
	)
	return true
}
