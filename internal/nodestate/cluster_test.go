// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package nodestate

import (
	"testing"
)

func TestClusterStateInitiallyEmpty(t *testing.T) {
	if got := newTestState().ClusterState(); got != (ClusterState{}) {
		t.Fatalf("initial state = %+v, want empty", got)
	}
}

func TestSetClusterState(t *testing.T) {
	s := newTestState()
	cs := ClusterState{
		Primary:     NodeInfo{NodeID: "node-b", MemberID: 2, PeerAdvertiseAddr: "10.0.0.2:2381"},
		PrimaryTerm: 6, PrimaryState: PrimaryActive, NodeCount: 3,
	}
	s.SetClusterState(ClusterStateFromProto(ClusterStateToProto(cs)))
	if got := s.ClusterState(); got != cs {
		t.Fatalf("round trip = %+v, want %+v", got, cs)
	}
}

// TestSetClusterStateRejectsSupersededPrimary checks that delayed updates
// cannot replace the Primary or move it back to Starting.
func TestSetClusterStateRejectsSupersededPrimary(t *testing.T) {
	s := newTestState()
	current := ClusterState{Primary: NodeInfo{NodeID: "a"}, PrimaryTerm: 7, PrimaryState: PrimaryActive, NodeCount: 3}
	s.SetClusterState(current)
	for _, stale := range []ClusterState{
		{Primary: current.Primary, PrimaryTerm: 7, PrimaryState: PrimaryStarting},
		{Primary: current.Primary, PrimaryTerm: 6, PrimaryState: PrimaryActive},
		{Primary: NodeInfo{NodeID: "b"}, PrimaryTerm: 7, PrimaryState: PrimaryActive},
	} {
		if s.SetClusterState(stale) || s.ClusterState() != current {
			t.Fatalf("accepted stale update %+v", stale)
		}
	}
}
