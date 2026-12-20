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

// ClusterState holds the current Elector, Primary, and registered node
// count as seen by this Node. It is pushed by the Elector to all Nodes
// whenever the Elector or Primary role changes, and returned in
// RegisterNode and GetClusterState responses. ElectorTerm is the s3lect
// term the Elector holds; Nodes reject pushes with a lower one, and 0 means
// the Elector didn't send one.
type ClusterState struct {
	Elector     NodeInfo
	ElectorTerm uint64
	Primary     NodeInfo
	PrimaryTerm uint64
	NodeCount   int
}

// ClusterState returns a copy of the current ClusterState.
func (s *State) ClusterState() ClusterState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cluster
}

// SetClusterState replaces the current ClusterState.
func (s *State) SetClusterState(cs ClusterState) {
	s.mu.Lock()
	s.cluster = cs
	s.mu.Unlock()

	s.logger.Info("cluster_state_updated",
		"elector_node_id", cs.Elector.NodeID,
		"elector_peer_addr", cs.Elector.PeerAdvertiseAddr,
		"elector_term", cs.ElectorTerm,
		"primary_node_id", cs.Primary.NodeID,
		"primary_term", cs.PrimaryTerm,
		"primary_peer_addr", cs.Primary.PeerAdvertiseAddr,
	)
}

// SetClusterElector records which Node is the Elector, and the s3lect term
// it holds. It stores what it is given, even a lower term than before:
// rejecting pushes from replaced Electors is ElectorGuard's job, and this
// is only this Node's copy of what the accepted Elector said.
func (s *State) SetClusterElector(elector NodeInfo, term uint64) {
	s.mu.Lock()
	s.cluster.Elector = elector
	s.cluster.ElectorTerm = term
	s.mu.Unlock()

	s.logger.Info("cluster_state_updated",
		"elector_node_id", elector.NodeID,
		"elector_peer_addr", elector.PeerAdvertiseAddr,
		"elector_term", term,
	)
}

// SetClusterPrimary updates only the Primary in the ClusterState.
func (s *State) SetClusterPrimary(primary NodeInfo) {
	s.mu.Lock()
	s.cluster.Primary = primary
	s.mu.Unlock()

	s.logger.Info("cluster_state_updated",
		"primary_node_id", primary.NodeID,
		"primary_peer_addr", primary.PeerAdvertiseAddr,
	)
}
