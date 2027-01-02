// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package replication

import (
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/netsy-dev/netsy/v2/internal/localdb"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/proto"
)

// newTestFollowerDB creates a temporary SQLite database suitable for follower
// tests that need real revision tracking.
func newTestFollowerDB(t *testing.T) localdb.Database {
	t.Helper()

	db := localdb.New(filepath.Join(t.TempDir(), "follower.db"))
	if err := db.Connect(); err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
	})

	return db
}

// newTestFollower constructs a follower with a real SQLite database and no
// active peer connections.
func newTestFollower(t *testing.T) (*Follower, localdb.Database, *nodestate.State) {
	t.Helper()

	state := nodestate.New(slog.Default())
	state.SetClusterState(nodestate.ClusterState{Primary: nodestate.NodeInfo{NodeID: "p"}, PrimaryTerm: 1, PrimaryState: nodestate.PrimaryActive})
	if err := state.SetHealth(nodestate.HealthHealthy); err != nil {
		t.Fatalf("SetHealth(Healthy) error = %v", err)
	}

	db := newTestFollowerDB(t)
	follower := &Follower{
		logger: slog.Default(),
		state:  state,
		db:     db,
	}

	return follower, db, state
}

// catchUpStream feeds a fixed sequence of Primary messages to a follower.
type catchUpStream struct {
	proto.Primary_FollowClient
	messages []*proto.PrimaryMessage
}

// Recv returns the next message, or io.EOF when none remain.
func (s *catchUpStream) Recv() (*proto.PrimaryMessage, error) {
	if len(s.messages) == 0 {
		return nil, io.EOF
	}
	msg := s.messages[0]
	s.messages = s.messages[1:]
	return msg, nil
}

// TestCatchUpPublishesOnlyConfirmedPrefix checks that neither a tentative row nor a missing record advances reads.
func TestCatchUpPublishesOnlyConfirmedPrefix(t *testing.T) {
	follower, db, state := newTestFollower(t)
	record := func(value string) *proto.Record {
		return &proto.Record{Revision: 1, Key: []byte("key"), Value: []byte(value)}
	}
	if _, err := db.ReplicateRecord(record("rolled back")); err != nil {
		t.Fatal(err)
	}
	caughtUp := &proto.PrimaryMessage{Payload: &proto.PrimaryMessage_CaughtUp{CaughtUp: &proto.CaughtUp{CommittedRevision: 1}}}
	stream := &catchUpStream{messages: []*proto.PrimaryMessage{caughtUp}}
	if err := follower.processStream(t.Context(), stream, state.ClusterState()); err == nil || state.Committed() != 0 {
		t.Fatal("trusted a tentative row without confirmation from the Primary")
	}
	stream.messages = []*proto.PrimaryMessage{{Payload: &proto.PrimaryMessage_Record{Record: record("committed")}}, caughtUp, {Payload: &proto.PrimaryMessage_Commit{Commit: 2}}}
	if err := follower.processStream(t.Context(), stream, state.ClusterState()); err == nil || state.Committed() != 1 {
		t.Fatal("advanced past missing live record")
	}
	if got, err := db.FindRecordByRev(1); err != nil || string(got.Value) != "committed" {
		t.Fatalf("record after catch-up: %v, %v", got, err)
	}
}

// TestCatchUpResumesAfterEviction checks that the Replica keeps confirmed Records
// when a stream ends during catch-up, so the next stream sends only the rest.
func TestCatchUpResumesAfterEviction(t *testing.T) {
	follower, _, state := newTestFollower(t)
	record := func(rev int64) *proto.PrimaryMessage {
		return &proto.PrimaryMessage{Payload: &proto.PrimaryMessage_Record{Record: &proto.Record{Revision: rev, Key: []byte(fmt.Sprintf("key-%d", rev)), Created: true, Value: []byte("value")}}}
	}
	caughtUp := &proto.PrimaryMessage{Payload: &proto.PrimaryMessage_CaughtUp{CaughtUp: &proto.CaughtUp{CommittedRevision: 3}}}

	// The Primary evicts the stream before sending revision 3 and CaughtUp.
	if err := follower.processStream(t.Context(), &catchUpStream{messages: []*proto.PrimaryMessage{record(1), record(2)}}, state.ClusterState()); err != nil {
		t.Fatal(err)
	}
	if state.Committed() != 2 {
		t.Fatalf("Committed() = %d after eviction, want 2", state.Committed())
	}

	// The next stream resumes after revision 2.
	if err := follower.processStream(t.Context(), &catchUpStream{messages: []*proto.PrimaryMessage{record(3), caughtUp}}, state.ClusterState()); err != nil {
		t.Fatal(err)
	}
	if state.Committed() != 3 || !follower.CaughtUp() {
		t.Fatalf("Committed() = %d, CaughtUp() = %v; want 3, true", state.Committed(), follower.CaughtUp())
	}
	old := state.ClusterState()
	next := old
	next.PrimaryTerm++
	state.SetClusterState(next)
	if follower.CaughtUp() {
		t.Fatal("old Follow stream counted as ready in a new term")
	}
	if err := follower.processStream(t.Context(), &catchUpStream{messages: []*proto.PrimaryMessage{record(4)}}, old); err == nil || state.Committed() != 3 {
		t.Fatal("catch-up from superseded term advanced committed revision")
	}
}

// TestFollowWaitsForActivePrimary checks that a Replica skips a Starting Primary.
func TestFollowWaitsForActivePrimary(t *testing.T) {
	f, _, state := newTestFollower(t)
	cs := state.ClusterState()
	cs.PrimaryTerm++
	cs.PrimaryState = nodestate.PrimaryStarting
	state.SetClusterState(cs)
	if err := f.connectAndFollow(t.Context()); err != nil || f.CaughtUp() {
		t.Fatalf("unready Primary: err=%v, caught up=%t", err, f.CaughtUp())
	}
}
