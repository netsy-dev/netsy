// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"io"
	"log/slog"
	"strconv"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/netsy-dev/netsy/v2/internal/localdb"
	"github.com/netsy-dev/netsy/v2/internal/mtls"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/proto"
)

// streamBufferSize is the per-replica outbound message buffer. If a
// replica falls behind and fills this buffer, its stream is dropped
// rather than blocking leader writes.
const streamBufferSize = 256

// followSession represents a single active Follow stream to a replica.
type followSession struct {
	nodeID string
	sendCh chan *proto.PrimaryMessage
	done   chan struct{}
}

// addFollowStream registers a new follow session for the given node,
// closing any existing session for the same node ID.
func (s *Server) addFollowStream(nodeID string) *followSession {
	s.followMu.Lock()
	defer s.followMu.Unlock()

	if old, ok := s.followStreams[nodeID]; ok {
		close(old.done)
		close(old.sendCh)
	}
	s.replicas.Add(nodeID)

	session := &followSession{
		nodeID: nodeID,
		sendCh: make(chan *proto.PrimaryMessage, streamBufferSize),
		done:   make(chan struct{}),
	}
	s.followStreams[nodeID] = session
	return session
}

// removeFollowStream removes and closes the session for the given node
// ID, but only if it matches the provided session pointer (prevents
// removing a newer session that replaced this one).
func (s *Server) removeFollowStream(nodeID string, session *followSession) {
	s.followMu.Lock()
	defer s.followMu.Unlock()

	if current, ok := s.followStreams[nodeID]; ok && current == session {
		s.closeSessionLocked(current)
	}
}

// closeSessionLocked stops new sends and removes the Replica from quorum tracking.
func (s *Server) closeSessionLocked(session *followSession) {
	close(session.done)
	close(session.sendCh)
	delete(s.followStreams, session.nodeID)
	s.replicas.Remove(session.nodeID)
}

// broadcastToFollowers enqueues a message to all active follow sessions.
// End slow sessions at the last contiguous message, never skip a message.
func (s *Server) broadcastToFollowers(msg *proto.PrimaryMessage) {
	s.followMu.Lock()
	defer s.followMu.Unlock()

	for _, session := range s.followStreams {
		select {
		case session.sendCh <- msg:
		default:
			s.closeSessionLocked(session)
		}
	}
}

// resetFollowStreams closes all follow sessions and clears the map.
// Called when this node loses Primary leadership.
func (s *Server) resetFollowStreams() {
	s.followMu.Lock()
	defer s.followMu.Unlock()

	for _, session := range s.followStreams {
		s.closeSessionLocked(session)
	}
}

// Follow implements the Primary.Follow bidirectional streaming RPC.
// Each Replica sends its term and Revision in the stream headers. The Primary
// sends any missed Records, then Initial, followed by live updates.
// The Replica sends a Receipt with an embedded Heartbeat for each live Record.
func (s *Server) Follow(stream proto.Primary_FollowServer) error {
	if err := s.requireActivePrimary(); err != nil {
		return err
	}

	nodeID, err := mtls.PeerNodeID(stream.Context())
	if err != nil {
		return status.Errorf(codes.Unauthenticated, "failed to identify peer: %v", err)
	}

	terms := metadata.ValueFromIncomingContext(stream.Context(), "netsy-primary-term")
	revisions := metadata.ValueFromIncomingContext(stream.Context(), "netsy-resume-after")
	if len(terms) != 1 || len(revisions) != 1 {
		return status.Error(codes.InvalidArgument, "expected a Primary term and resume revision")
	}
	term, err := strconv.ParseUint(terms[0], 10, 64)
	if err != nil {
		return status.Error(codes.InvalidArgument, "invalid Primary term")
	}
	replicaCommitted, err := strconv.ParseInt(revisions[0], 10, 64)
	if err != nil || replicaCommitted < 0 {
		return status.Error(codes.InvalidArgument, "invalid resume revision")
	}

	// Pin the SQLite snapshot and queue live writes under the same lock.
	select {
	case s.leaderTxnGate <- struct{}{}:
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	if err := s.checkFollowTerm(term); err != nil {
		<-s.leaderTxnGate
		return err
	}
	if !s.registered(nodeID) {
		<-s.leaderTxnGate
		return status.Error(codes.NotFound, "node must register before Follow")
	}
	committed := s.state.Committed()
	if replicaCommitted > committed {
		<-s.leaderTxnGate
		return status.Error(codes.FailedPrecondition, "primary is behind replica's committed revision")
	}
	// Release the SQL snapshot even if the sender is still blocked in Send.
	catchUpCtx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	rows, err := s.db.FindRecordsByRevisionRange(catchUpCtx, replicaCommitted, committed)
	if err != nil {
		<-s.leaderTxnGate
		return err
	}
	session := s.addFollowStream(nodeID)
	termDone := s.writeLease.term.Load().ctx.Done()
	compaction := s.state.Compaction()
	<-s.leaderTxnGate
	logger := s.logger.With("replica", nodeID)
	logger.Info("follow stream opened")
	if s.metrics != nil {
		s.metrics.ReplicationStreams.Inc()
	}

	defer func() {
		s.removeFollowStream(nodeID, session)
		if s.metrics != nil {
			s.metrics.ReplicationStreams.Dec()
		}
		logger.Info("follow stream closed")
	}()

	// One sender orders missed Records, Initial, and queued live updates. Returning
	// from the RPC cancels a blocked transport Send or Recv after eviction.
	done := make(chan error, 2)
	go func() {
		if err := s.sendCatchUp(stream, term, rows, replicaCommitted, committed, compaction); err != nil {
			done <- err
			return
		}
		go func() { done <- s.followRecvLoop(stream, session, term) }()
		done <- s.followSendLoop(stream, session, term, logger)
	}()
	select {
	case <-termDone:
		return status.Error(codes.FailedPrecondition, "primary term ended")
	case <-session.done:
		return nil
	case err := <-done:
		return err
	}
}

// checkFollowTerm rejects messages from an earlier term, even if the same
// Node became Primary again.
func (s *Server) checkFollowTerm(term uint64) error {
	cs := s.state.ClusterState()
	if term == 0 || cs.PrimaryState != nodestate.PrimaryActive || cs.PrimaryTerm != term || s.CheckWriteLease() != nil {
		return status.Error(codes.FailedPrecondition, "primary term is not ready or no longer current")
	}
	return nil
}

// sendCatchUp sends any missed Records, then Initial even if none were missed.
func (s *Server) sendCatchUp(stream proto.Primary_FollowServer, term uint64, rows *localdb.CatchUpRows, replicaCommitted, committed, compaction int64) error {
	defer func() { _ = rows.Close() }()
	for rev := replicaCommitted; rev < committed; rev++ {
		record, err := rows.Next()
		if err != nil {
			return err
		}
		if err := s.checkFollowTerm(term); err != nil {
			return err
		}
		if err := stream.Send(&proto.PrimaryMessage{Payload: &proto.PrimaryMessage_Record{Record: record}}); err != nil {
			return err
		}
	}
	caughtUp := &proto.PrimaryMessage{
		Payload: &proto.PrimaryMessage_Initial{
			Initial: &proto.Initial{
				CommittedRevision:  committed,
				CompactionRevision: compaction,
			},
		},
	}
	if err := s.checkFollowTerm(term); err != nil {
		return err
	}
	return stream.Send(caughtUp)
}

// followSendLoop reads messages from the session channel and sends them
// on the stream. It returns when the channel is closed or sending fails.
func (s *Server) followSendLoop(stream proto.Primary_FollowServer, session *followSession, term uint64, logger *slog.Logger) error {
	for msg := range session.sendCh {
		if err := s.checkFollowTerm(term); err != nil {
			return err
		}
		if err := stream.Send(msg); err != nil {
			logger.Warn("follow send failed", "error", err)
			return err
		}
	}
	return nil
}

// followRecvLoop reads ReplicaMessages from the stream and processes
// receipts. It returns when the stream ends or an error occurs.
func (s *Server) followRecvLoop(stream proto.Primary_FollowServer, session *followSession, term uint64) error {
	nodeID := session.nodeID
	for {
		receipt, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}

		if receipt.GetRevision() <= 0 {
			return status.Error(codes.InvalidArgument, "expected a Receipt with a positive revision")
		}
		hb := receipt.GetHeartbeat()
		if hb == nil {
			return status.Error(codes.InvalidArgument, "receipt missing embedded heartbeat")
		}
		if hb.GetNodeId() != nodeID {
			return status.Errorf(codes.InvalidArgument,
				"heartbeat node_id %q does not match stream identity %q",
				hb.GetNodeId(), nodeID)
		}

		health := nodestate.HealthFromProto(hb.GetHealthState())
		primary := nodestate.PrimaryFromProto(hb.GetPrimaryState())

		s.followMu.RLock()
		if s.followStreams[nodeID] != session {
			s.followMu.RUnlock()
			return nil
		}
		if err := s.checkFollowTerm(term); err != nil {
			s.followMu.RUnlock()
			return err
		}
		if !s.registered(nodeID) {
			s.followMu.RUnlock()
			return status.Error(codes.NotFound, "replica is no longer registered")
		}
		s.replicas.UpdateReceipt(nodeID, health, primary, hb.GetLatestRevision())
		s.collectReceipt(nodeID, receipt.GetRevision())
		s.followMu.RUnlock()
		s.observeHeartbeat(hb)
	}
}

// BroadcastRecord sends a record to all connected replicas via the
// follow streams.
func (s *Server) BroadcastRecord(record *proto.Record) {
	s.broadcastToFollowers(&proto.PrimaryMessage{
		Payload: &proto.PrimaryMessage_Record{
			Record: record,
		},
	})
}

// BroadcastCommit sends a committed_revision update to all connected
// replicas via the follow streams.
func (s *Server) BroadcastCommit(committedRevision int64) {
	s.broadcastToFollowers(&proto.PrimaryMessage{
		Payload: &proto.PrimaryMessage_Commit{
			Commit: committedRevision,
		},
	})
}

// BroadcastCompact sends a compaction_revision update to all connected
// replicas via the follow streams.
func (s *Server) BroadcastCompact(compactionRevision int64) {
	s.broadcastToFollowers(&proto.PrimaryMessage{
		Payload: &proto.PrimaryMessage_Compact{
			Compact: compactionRevision,
		},
	})
}
