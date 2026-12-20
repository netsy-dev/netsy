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

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"

	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/proto"
)

// replayStream lets the test pause replay while the Primary queues live updates.
type replayStream struct {
	proto.Primary_FollowServer
	ctx     context.Context
	header  metadata.MD
	out     chan *proto.PrimaryMessage
	started chan struct{}
}

// Context returns the peer context for the test stream.
func (f *replayStream) Context() context.Context { return f.ctx }

// SetHeader records the Primary's replay acknowledgment.
func (f *replayStream) SetHeader(md metadata.MD) error {
	f.header = md
	return nil
}

// Send blocks until the test reads the message or cancels the stream.
func (f *replayStream) Send(m *proto.PrimaryMessage) error {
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

// Recv waits for cancellation because this Replica sends no receipts.
func (f *replayStream) Recv() (*proto.ReplicaMessage, error) {
	<-f.ctx.Done()
	return nil, io.EOF
}

// newFollowReplayTest sets up a replica resuming at revision 1 on an active Primary.
func newFollowReplayTest(t *testing.T) (*Server, *replayStream, context.CancelFunc) {
	t.Helper()
	s := newTestServerForFollow()
	s.state = nodestate.New(s.logger)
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
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("netsy-resume-after", "1"))
	f := &replayStream{ctx: peer.NewContext(ctx, &peer.Peer{AuthInfo: credentials.TLSInfo{State: tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}}}}), out: make(chan *proto.PrimaryMessage)}
	return s, f, cancel
}

// TestFollowReplayEviction checks that eviction ends the RPC without a peer read or cancellation.
func TestFollowReplayEviction(t *testing.T) {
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
			s, f, _ := newFollowReplayTest(t)
			started := make(chan struct{})
			f.started = started
			done := make(chan error, 1)
			go func() { done <- s.Follow(f) }()
			select {
			case <-started:
			case <-f.ctx.Done():
				t.Fatal("replay never started")
			}
			tc.evict(s)
			select {
			case err := <-done:
				if err != nil || f.ctx.Err() != nil {
					t.Fatalf("eviction returned %v with stream context %v", err, f.ctx.Err())
				}
			case <-f.ctx.Done():
				t.Fatal("eviction did not end stalled replay")
			}
		})
	}
}

// TestFollowReplayThenLive checks that writes made during replay arrive after Initial.
func TestFollowReplayThenLive(t *testing.T) {
	s, f, cancel := newFollowReplayTest(t)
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
		t.Fatalf("first replay revision = %d", rev)
	}
	if ack := f.header.Get("netsy-resume-after"); len(ack) != 1 || ack[0] != "1" {
		t.Fatalf("replay acknowledgment = %v", ack)
	}
	// The stream cannot finish sending replay until the test reads again.
	s.BroadcastRecord(testReplicatedRecord(4, nil))
	s.BroadcastCommit(4)
	if rev := recv().GetRecord().GetRevision(); rev != 3 {
		t.Fatalf("second replay revision = %d", rev)
	}
	if rev := recv().GetInitial().GetCommittedRevision(); rev != 3 {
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
