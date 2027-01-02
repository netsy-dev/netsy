// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"log/slog"
	"net/url"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/netsy-dev/netsy/v2/internal/config"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/proto"
)

// catchUpStream lets the test pause catch-up while the Primary queues live updates.
type catchUpStream struct {
	proto.Primary_FollowServer
	ctx     context.Context
	first   *proto.ReplicaMessage
	out     chan *proto.PrimaryMessage
	recv    func() (*proto.ReplicaMessage, error)
	started chan struct{}
}

// Context returns the peer context for the test stream.
func (f *catchUpStream) Context() context.Context { return f.ctx }

// Send blocks until the test reads the message or cancels the stream.
func (f *catchUpStream) Send(m *proto.PrimaryMessage) error {
	if f.started != nil {
		close(f.started)
		f.started = nil
	}
	select {
	case f.out <- m:
		return nil
	case <-f.ctx.Done():
		return f.ctx.Err()
	}
}

// Recv supplies the opening request followed by scripted Receipts.
func (f *catchUpStream) Recv() (*proto.ReplicaMessage, error) {
	if f.first != nil {
		msg := f.first
		f.first = nil
		return msg, nil
	}
	if f.recv != nil {
		return f.recv()
	}
	<-f.ctx.Done()
	return nil, io.EOF
}

// newFollowCatchUpTest sets up a replica resuming at revision 1 on an active Primary.
func newFollowCatchUpTest(t *testing.T) (*Server, *catchUpStream, context.CancelFunc) {
	t.Helper()
	s := newTestServerForFollow()
	s.config = &config.Config{NodeConfig: config.NodeConfig{NodeID: "p"}}
	s.nodeMap = newNodeMap(s.logger)
	s.nodeMap.Add(nodeEntry{NodeID: "replica"})
	s.holdsTerm = func(term uint64) bool { return term == 7 }
	s.state = nodestate.New(s.logger)
	s.state.SetClusterState(nodestate.ClusterState{Primary: nodestate.NodeInfo{NodeID: "p"}, PrimaryTerm: 7, PrimaryState: nodestate.PrimaryActive})
	s.writeLease = heldLease()
	s.db = openPrimaryTestDB(t)
	s.leaderTxnGate = make(chan struct{}, 1)
	for _, role := range []nodestate.PrimaryState{nodestate.PrimaryStarting, nodestate.PrimaryActive} {
		if err := s.state.SetPrimary(role); err != nil {
			t.Fatal(err)
		}
	}
	for rev := int64(1); rev <= 3; rev++ {
		insertPrimaryReplicatedRecord(t, s.db, testReplicatedRecord(rev, nil))
	}
	s.state.SetCommitted(3)
	cert := &x509.Certificate{URIs: []*url.URL{{Scheme: "netsy", Host: "cluster", Path: "/peer/replica"}}}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	f := &catchUpStream{
		ctx: peer.NewContext(ctx, &peer.Peer{AuthInfo: credentials.TLSInfo{State: tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}}}}),
		out: make(chan *proto.PrimaryMessage),
		first: &proto.ReplicaMessage{Payload: &proto.ReplicaMessage_Follow{
			Follow: &proto.FollowRequest{ResumeAfter: 1, PrimaryTerm: 7},
		}},
	}
	return s, f, cancel
}

// TestFollowRequest checks that only a valid request can start catch-up.
func TestFollowRequest(t *testing.T) {
	for _, tc := range []struct {
		name  string
		first *proto.ReplicaMessage
		want  codes.Code
	}{
		{"missing request", nil, codes.InvalidArgument},
		{"receipt first", &proto.ReplicaMessage{Payload: &proto.ReplicaMessage_Receipt{Receipt: &proto.Receipt{Revision: 1}}}, codes.InvalidArgument},
		{"negative revision", &proto.ReplicaMessage{Payload: &proto.ReplicaMessage_Follow{Follow: &proto.FollowRequest{PrimaryTerm: 7, ResumeAfter: -1}}}, codes.InvalidArgument},
		{"ahead of primary", &proto.ReplicaMessage{Payload: &proto.ReplicaMessage_Follow{Follow: &proto.FollowRequest{PrimaryTerm: 7, ResumeAfter: 4}}}, codes.FailedPrecondition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, f, _ := newFollowCatchUpTest(t)
			f.first = tc.first
			f.recv = func() (*proto.ReplicaMessage, error) { return nil, io.EOF }
			if err := s.Follow(f); status.Code(err) != tc.want {
				t.Fatalf("Follow() = %v, want %v", err, tc.want)
			}
		})
	}
}

// TestFollowEmptyCatchUp checks that a Replica with no missed Records gets
// CaughtUp immediately and cannot restart catch-up on the same stream.
func TestFollowEmptyCatchUp(t *testing.T) {
	s, f, _ := newFollowCatchUpTest(t)
	f.first.GetFollow().ResumeAfter = 3
	request := f.first
	f.recv = func() (*proto.ReplicaMessage, error) { return request, nil }
	f.out = make(chan *proto.PrimaryMessage, 1)
	if err := s.Follow(f); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("second FollowRequest: %v", err)
	}
	if len(f.out) != 1 || (<-f.out).GetCaughtUp().GetCommittedRevision() != 3 {
		t.Fatal("expected CaughtUp at revision 3")
	}
}

// TestFollowRejectsStaleTerm checks that a stale stream cannot register a Replica.
func TestFollowRejectsStaleTerm(t *testing.T) {
	s, f, _ := newFollowCatchUpTest(t)
	cs := s.state.ClusterState()
	cs.PrimaryTerm++
	s.state.SetClusterState(cs)
	if err := s.Follow(f); status.Code(err) != codes.FailedPrecondition || len(s.replicas.All()) != 0 {
		t.Fatalf("stale Follow: %v", err)
	}
}

// TestUnregisteredReplica rejects both a new stream and a late receipt.
func TestUnregisteredReplica(t *testing.T) {
	s, f, _ := newFollowCatchUpTest(t)
	s.nodeMap.Remove("replica")
	if err := s.Follow(f); status.Code(err) != codes.NotFound {
		t.Fatalf("unregistered Follow: %v", err)
	}
	session := s.addFollowStream("replica")
	collector := newReceiptCollector(5, 1)
	s.setReceiptCollector(collector)
	f.recv = func() (*proto.ReplicaMessage, error) {
		f.recv = nil
		return &proto.ReplicaMessage{Payload: &proto.ReplicaMessage_Receipt{Receipt: &proto.Receipt{
			Revision: 5, Heartbeat: &proto.NodeState{NodeId: "replica"},
		}}}, nil
	}
	err := s.followRecvLoop(f, session, 7)
	if status.Code(err) != codes.NotFound || collector.isComplete() {
		t.Fatalf("unregistered receipt: err=%v quorum=%t", err, collector.isComplete())
	}
}

// TestFollowReceiptTerm checks that Receipts from an earlier term cannot satisfy quorum.
func TestFollowReceiptTerm(t *testing.T) {
	s, f, _ := newFollowCatchUpTest(t)
	f.first = nil
	session := s.addFollowStream("replica")
	collector := newReceiptCollector(5, 1)
	s.setReceiptCollector(collector)
	rev := int64(3)
	f.recv = func() (*proto.ReplicaMessage, error) {
		rev++
		switch rev {
		case 5:
			cs := s.state.ClusterState()
			cs.PrimaryTerm++
			s.state.SetClusterState(cs)
		case 6:
			return nil, io.EOF
		}
		return &proto.ReplicaMessage{Payload: &proto.ReplicaMessage_Receipt{Receipt: &proto.Receipt{
			Revision: rev, Heartbeat: &proto.NodeState{NodeId: "replica", LatestRevision: rev},
		}}}, nil
	}
	err := s.followRecvLoop(f, session, 7)
	entry, _ := s.nodeMap.Get("replica")
	if status.Code(err) != codes.FailedPrecondition || collector.isComplete() || entry.LatestRevision != 4 {
		t.Fatalf("stale receipt: err=%v quorum=%t revision=%d", err, collector.isComplete(), entry.LatestRevision)
	}
}

// TestFollowCatchUpEviction checks that eviction ends the RPC without a peer read or cancellation.
func TestFollowCatchUpEviction(t *testing.T) {
	for _, tc := range []struct {
		name  string
		evict func(*Server)
	}{
		{"overflow", func(s *Server) {
			for i := 0; i <= streamBufferSize; i++ {
				s.BroadcastCommit(int64(i))
			}
		}},
		{"replacement", func(s *Server) { s.addFollowStream("replica") }},
		{"reset", (*Server).resetFollowStreams},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, f, _ := newFollowCatchUpTest(t)
			started := make(chan struct{})
			f.started = started
			done := make(chan error, 1)
			go func() { done <- s.Follow(f) }()
			select {
			case <-started:
			case <-f.ctx.Done():
				t.Fatal("catch-up never started")
			}
			tc.evict(s)
			select {
			case err := <-done:
				if err != nil || f.ctx.Err() != nil {
					t.Fatalf("eviction returned %v with stream context %v", err, f.ctx.Err())
				}
			case <-f.ctx.Done():
				t.Fatal("eviction did not end stalled catch-up")
			}
		})
	}
}

// TestFollowCatchUpThenLive checks that writes made during catch-up arrive after CaughtUp.
func TestFollowCatchUpThenLive(t *testing.T) {
	s, f, cancel := newFollowCatchUpTest(t)
	ctx := f.Context()
	done := make(chan error, 1)
	go func() { done <- s.Follow(f) }()
	recv := func() *proto.PrimaryMessage {
		t.Helper()
		select {
		case m := <-f.out:
			return m
		case err := <-done:
			t.Fatalf("stream ended: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return nil
	}
	if rev := recv().GetRecord().GetRevision(); rev != 2 {
		t.Fatalf("first catch-up revision = %d", rev)
	}
	// Catch-up cannot finish until the test reads again.
	s.BroadcastRecord(testReplicatedRecord(4, nil))
	s.BroadcastCommit(4)
	if rev := recv().GetRecord().GetRevision(); rev != 3 {
		t.Fatalf("second catch-up revision = %d", rev)
	}
	if rev := recv().GetCaughtUp().GetCommittedRevision(); rev != 3 {
		t.Fatalf("cutover revision = %d", rev)
	}
	if rev := recv().GetRecord().GetRevision(); rev != 4 {
		t.Fatalf("live record = %d", rev)
	}
	if rev := recv().GetCommit(); rev != 4 {
		t.Fatalf("live commit = %d", rev)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// newTestServerForFollow builds an empty follow hub without starting services.
func newTestServerForFollow() *Server {
	return &Server{
		logger:        slog.Default(),
		replicas:      NewReplicas(),
		followStreams: make(map[string]*followSession),
	}
}

// TestFollowStreamAddAndBroadcast checks delivery to registered followers.
func TestFollowStreamAddAndBroadcast(t *testing.T) {
	s := newTestServerForFollow()

	s1 := s.addFollowStream("node-a")
	s2 := s.addFollowStream("node-b")

	msg := &proto.PrimaryMessage{
		Payload: &proto.PrimaryMessage_Commit{Commit: 42},
	}
	s.broadcastToFollowers(msg)

	select {
	case got := <-s1.sendCh:
		if got.GetCommit() != 42 {
			t.Fatalf("expected commit 42, got %d", got.GetCommit())
		}
	default:
		t.Fatal("expected message on node-a channel")
	}

	select {
	case got := <-s2.sendCh:
		if got.GetCommit() != 42 {
			t.Fatalf("expected commit 42, got %d", got.GetCommit())
		}
	default:
		t.Fatal("expected message on node-b channel")
	}
}

// TestFollowStreamReplaceSession checks that reconnecting supersedes the old stream.
func TestFollowStreamReplaceSession(t *testing.T) {
	s := newTestServerForFollow()

	old := s.addFollowStream("node-a")
	newSession := s.addFollowStream("node-a")

	// Old channel should be closed.
	if _, ok := <-old.sendCh; ok {
		t.Fatal("expected old session channel to be closed")
	}

	// New session should still work.
	msg := &proto.PrimaryMessage{
		Payload: &proto.PrimaryMessage_Commit{Commit: 1},
	}
	s.broadcastToFollowers(msg)

	select {
	case got := <-newSession.sendCh:
		if got.GetCommit() != 1 {
			t.Fatalf("expected commit 1, got %d", got.GetCommit())
		}
	default:
		t.Fatal("expected message on new session channel")
	}
}

// TestFollowStreamRemove checks that a disconnect unregisters the stream.
func TestFollowStreamRemove(t *testing.T) {
	s := newTestServerForFollow()

	session := s.addFollowStream("node-a")
	s.removeFollowStream("node-a", session)

	// Channel should be closed after remove.
	if _, ok := <-session.sendCh; ok {
		t.Fatal("expected channel to be closed after remove")
	}

	// Broadcast after remove should not panic.
	s.broadcastToFollowers(&proto.PrimaryMessage{
		Payload: &proto.PrimaryMessage_Commit{Commit: 1},
	})
}

// TestFollowStreamRemoveWrongSession protects a replacement from late cleanup.
func TestFollowStreamRemoveWrongSession(t *testing.T) {
	s := newTestServerForFollow()

	old := s.addFollowStream("node-a")
	current := s.addFollowStream("node-a")

	// Remove with old session pointer should not affect current session.
	s.removeFollowStream("node-a", old)

	msg := &proto.PrimaryMessage{
		Payload: &proto.PrimaryMessage_Commit{Commit: 5},
	}
	s.broadcastToFollowers(msg)

	select {
	case got := <-current.sendCh:
		if got.GetCommit() != 5 {
			t.Fatalf("expected commit 5, got %d", got.GetCommit())
		}
	default:
		t.Fatal("expected message on current session channel")
	}
}

// TestFollowStreamReset checks that reset disconnects all followers.
func TestFollowStreamReset(t *testing.T) {
	s := newTestServerForFollow()

	s1 := s.addFollowStream("node-a")
	s2 := s.addFollowStream("node-b")

	s.resetFollowStreams()

	// Both channels should be closed.
	if _, ok := <-s1.sendCh; ok {
		t.Fatal("expected node-a channel to be closed")
	}
	if _, ok := <-s2.sendCh; ok {
		t.Fatal("expected node-b channel to be closed")
	}
}

// TestFollowStreamBroadcastDropsOnFullBuffer checks that slow followers cannot block writes.
func TestFollowStreamBroadcastDropsOnFullBuffer(t *testing.T) {
	s := newTestServerForFollow()
	session := s.addFollowStream("node-a")

	// Fill the buffer.
	for i := 0; i < streamBufferSize; i++ {
		s.broadcastToFollowers(&proto.PrimaryMessage{
			Payload: &proto.PrimaryMessage_Commit{Commit: int64(i)},
		})
	}

	// Next broadcast should not block — the message is dropped.
	s.broadcastToFollowers(&proto.PrimaryMessage{
		Payload: &proto.PrimaryMessage_Commit{Commit: 999},
	})

	// Drain and verify original messages are present.
	for i := 0; i < streamBufferSize; i++ {
		select {
		case got := <-session.sendCh:
			if got.GetCommit() != int64(i) {
				t.Fatalf("expected commit %d, got %d", i, got.GetCommit())
			}
		default:
			t.Fatalf("expected message %d in buffer", i)
		}
	}

	// No later commit can cross the missing message on this session.
	s.BroadcastCommit(1000)
	if _, ok := <-session.sendCh; ok {
		t.Fatal("expected the slow stream to end")
	}
}
