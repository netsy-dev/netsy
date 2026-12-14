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
)

// electionSequence returns one status per election cycle, in order.
type electionSequence struct {
	s3lect.Elector
	statuses []s3lect.LeadershipStatus
}

// WaitForNextElection returns the next cycle's status.
func (e *electionSequence) WaitForNextElection(context.Context, time.Time) (*s3lect.LeadershipStatus, error) {
	status := e.statuses[0]
	e.statuses = e.statuses[1:]
	return &status, nil
}

// TestWaitForFirstElectionSkipsOwnStaleRecord checks that a node restarted
// while the lockfile still names it, but that isn't the leader, waits for a
// cycle with a real Elector instead of treating itself as one.
func TestWaitForFirstElectionSkipsOwnStaleRecord(t *testing.T) {
	r := Runner{logger: slog.Default(), nodeID: "node-1", elector: &electionSequence{statuses: []s3lect.LeadershipStatus{
		{IsLeader: false, LeaderID: "node-1"},
		{IsLeader: false, LeaderID: ""},
		{IsLeader: false, LeaderID: "node-2"},
	}}}
	status, err := r.WaitForFirstElection(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if status.LeaderID != "node-2" {
		t.Fatalf("WaitForFirstElection returned leader %q, want node-2", status.LeaderID)
	}
}
