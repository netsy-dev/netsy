// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package elector

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/podplane/s3lect"

	"github.com/netsy-dev/netsy/internal/nodestate"
)

// completedElection returns the result of an election that has already run.
type completedElection struct {
	s3lect.Elector
	status s3lect.LeadershipStatus
}

// WaitForNextElection returns the completed election's status.
func (e completedElection) WaitForNextElection(context.Context, time.Time) (*s3lect.LeadershipStatus, error) {
	return &e.status, nil
}

// TestFirstElectionPreservesPeerAddress checks the address advertised after leadership acquisition.
func TestFirstElectionPreservesPeerAddress(t *testing.T) {
	state := nodestate.New(slog.Default())
	if err := state.SetElector(nodestate.ElectorLeader); err != nil {
		t.Fatal(err)
	}
	leader := nodestate.NodeInfo{NodeID: "node-1", PeerAdvertiseAddr: "localhost:2381"}
	state.SetClusterElector(leader)
	r := Runner{state: state, elector: completedElection{status: s3lect.LeadershipStatus{
		IsLeader: true, LeaderID: leader.NodeID, LeaderAddr: "localhost:18443",
	}}}
	if _, err := r.WaitForFirstElection(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := state.ClusterState().Elector; got != leader {
		t.Fatalf("advertised Elector = %+v, want %+v", got, leader)
	}
}
