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
// Each Replica opens a Follow stream to receive PrimaryMessages and
// send ReplicaMessages (receipts with embedded heartbeats).
func (s *Server) Follow(stream proto.Primary_FollowServer) error {
	if err := s.requirePrimary(); err != nil {
		return err
	}

	nodeID, err := mtls.PeerNodeID(stream.Context())
	if err != nil {
		return status.Errorf(codes.Unauthenticated, "failed to identify peer: %v", err)
	}

	logger := s.logger.With("replica", nodeID)
	logger.Info("follow stream opened")
	resume := metadata.ValueFromIncomingContext(stream.Context(), "netsy-resume-after")
	var replicaCommitted int64
	if len(resume) != 0 {
		replicaCommitted, err = strconv.ParseInt(resume[0], 10, 64)
		if len(resume) != 1 || err != nil || replicaCommitted < 0 {
			return status.Error(codes.InvalidArgument, "invalid netsy-resume-after")
		}
		if err := stream.SetHeader(metadata.Pairs("netsy-resume-after", resume[0])); err != nil {
			return err
		}
	}

	// Register the replica in the health tracker and the follow streams.
	select {
	case s.leaderTxnGate <- struct{}{}:
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	committed := s.state.Committed()
	var replay *localdb.ReplayRows
	if len(resume) != 0 {
		if err := s.requireActivePrimary(); err != nil {
			<-s.leaderTxnGate
			return err
		}
		if replicaCommitted > committed {
			<-s.leaderTxnGate
			return status.Error(codes.FailedPrecondition, "primary is behind replica's committed revision")
		}
		// Release the SQL snapshot even if the sender is still blocked in Send.
		replayCtx, cancel := context.WithCancel(stream.Context())
		defer cancel()
		replay, err = s.db.FindRecordsByRevisionRange(replayCtx, replicaCommitted, committed)
		if err != nil {
			<-s.leaderTxnGate
			return err
		}
	}
	session := s.addFollowStream(nodeID)
	compaction := s.state.Compaction()
	<-s.leaderTxnGate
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

	// A single sender orders replay, Initial, and queued live messages. Returning
	// from the RPC cancels a blocked transport Send or Recv after eviction.
	done := make(chan error, 2)
	go func() {
		if err := sendFollowInitial(stream, replay, replicaCommitted, committed, compaction); err != nil {
			done <- err
			return
		}
		go func() { done <- s.followRecvLoop(stream, session, logger) }()
		done <- s.followSendLoop(stream, session, logger)
	}()
	select {
	case <-session.done:
		return nil
	case err := <-done:
		return err
	}
}

// sendFollowInitial sends the pinned replay prefix and its cutover marker.
func sendFollowInitial(stream proto.Primary_FollowServer, replay *localdb.ReplayRows, replicaCommitted, committed, compaction int64) error {
	if replay != nil {
		defer func() { _ = replay.Close() }()
		for rev := replicaCommitted; rev < committed; rev++ {
			record, err := replay.Next()
			if err != nil {
				return err
			}
			if err := stream.Send(&proto.PrimaryMessage{Payload: &proto.PrimaryMessage_Record{Record: record}}); err != nil {
				return err
			}
		}
	}
	initial := &proto.PrimaryMessage{
		Payload: &proto.PrimaryMessage_Initial{
			Initial: &proto.Initial{
				CommittedRevision:  committed,
				CompactionRevision: compaction,
			},
		},
	}
	return stream.Send(initial)
}

// followSendLoop reads messages from the session channel and sends them
// on the stream. It returns when the channel is closed or sending fails.
func (s *Server) followSendLoop(stream proto.Primary_FollowServer, session *followSession, logger *slog.Logger) error {
	for msg := range session.sendCh {
		if err := stream.Send(msg); err != nil {
			logger.Warn("follow send failed", "error", err)
			return err
		}
	}
	return nil
}

// followRecvLoop reads ReplicaMessages from the stream and processes
// receipts. It returns when the stream ends or an error occurs.
func (s *Server) followRecvLoop(stream proto.Primary_FollowServer, session *followSession, logger *slog.Logger) error {
	nodeID := session.nodeID
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}

		hb := msg.GetHeartbeat()
		if hb == nil {
			logger.Warn("receipt missing embedded heartbeat")
			continue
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
		if msg.GetRevision() > 0 {
			s.replicas.UpdateReceipt(nodeID, health, primary, hb.GetLatestRevision())
			s.collectReceipt(nodeID, msg.GetRevision())
		} else {
			s.replicas.UpdateHeartbeat(nodeID, health, primary, hb.GetLatestRevision())
		}
		s.followMu.RUnlock()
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
