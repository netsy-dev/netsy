// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package heartbeat

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/netsy-dev/netsy/v2/internal/metrics"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/peerclient"
	"github.com/netsy-dev/netsy/v2/internal/proto"
)

// RevisionSource provides the latest revision for heartbeat messages.
type RevisionSource interface {
	LatestRevision() (int64, error)
}

// Sender checks whether to send a Heartbeat every membership.heartbeat_interval.
//
//   - If no Primary is known or this Node is the Primary, skip the send.
//   - If the Replica sent a Receipt within the last interval, skip the
//     standalone Heartbeat because the Receipt already included one.
//   - Otherwise, send a standalone Heartbeat to the Primary.
//
// Receipts from a previous term don't count, even if the same Node wins again.
type Sender struct {
	logger       *slog.Logger
	registration *proto.RegisterNodeRequest
	state        *nodestate.State
	peers        *peerclient.Manager
	db           RevisionSource
	startTime    int64
	interval     time.Duration

	// lastReceiptSent tracks when the last Receipt was sent to the
	// Primary, which should be updated atomically by the replication
	// layer. If zero, no Receipt has been sent yet.
	lastReceiptSent atomic.Int64

	// Only the heartbeat loop reads or writes the previous tick's target.
	lastPrimaryNodeID string
	lastPrimaryTerm   uint64

	primaryHeartbeatSent atomic.Bool

	// caughtUp, once set, ties a Replica's health to its Follow stream.
	caughtUp atomic.Pointer[func() bool]

	// behindCadences counts consecutive cadences in which a Replica with a
	// remote Primary was not caught up. Only accessed by the heartbeat loop.
	behindCadences int

	retryMetrics *metrics.RetryMetrics
}

// NewSender creates a heartbeat Sender.
func NewSender(
	logger *slog.Logger,
	registration *proto.RegisterNodeRequest,
	state *nodestate.State,
	peers *peerclient.Manager,
	db RevisionSource,
	startTime int64,
	interval time.Duration,
	retryMetrics *metrics.RetryMetrics,
) *Sender {
	return &Sender{
		logger:       logger,
		registration: registration,
		state:        state,
		peers:        peers,
		db:           db,
		startTime:    startTime,
		interval:     interval,
		retryMetrics: retryMetrics,
	}
}

// followLagCadences is how many consecutive heartbeat cadences a Replica may
// spend not caught up with a remote Primary before it self-degrades. It
// covers a Follow reconnect and a short catch-up period.
const followLagCadences = 3

// EnableRecovery ties a Replica's health to caughtUp, which reports whether
// it has every committed Record on a live Follow stream. A Replica that stays
// behind an Active Primary for followLagCadences intervals becomes Degraded.
// It returns to Healthy once it catches up and reaches the Primary again.
// Call this after Loading so recovery doesn't race the initial transition to Healthy.
func (s *Sender) EnableRecovery(caughtUp func() bool) {
	s.caughtUp.Store(&caughtUp)
}

// ProbeStarting sends a Heartbeat immediately so a Replica that lost contact
// with the previous Primary can recover before the new Primary checks its health.
func (s *Sender) ProbeStarting(ctx context.Context) {
	cs := s.state.ClusterState()
	if cs.PrimaryState != nodestate.PrimaryStarting || s.state.Health() != nodestate.HealthDegraded || s.caughtUp.Load() == nil {
		return
	}
	client := s.peers.PrimaryClient()
	if client == nil {
		return
	}
	if _, err := client.SendHeartbeat(ctx, s.BuildNodeState()); err != nil {
		return
	}
	if current := s.state.ClusterState(); current.PrimaryTerm == cs.PrimaryTerm && current.PrimaryState == nodestate.PrimaryStarting && s.state.Health() == nodestate.HealthDegraded {
		s.recover("replica reached starting primary")
	}
}

// MarkReceiptSent records that a Receipt was just sent to the Primary,
// resetting the standalone heartbeat timer. Called by the replication
// stream (Follow) layer each time a Receipt is sent.
func (s *Sender) MarkReceiptSent() {
	s.lastReceiptSent.Store(time.Now().UnixNano())
}

// Run starts the heartbeat sender loop. It blocks until ctx is
// cancelled.
func (s *Sender) Run(ctx context.Context) {
	if s.interval > 0 {
		s.runLoop(ctx)
	}
}

// runLoop sends heartbeats on a single cadence until the context is cancelled.
func (s *Sender) runLoop(ctx context.Context) {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.sendHeartbeats(ctx)
		}
	}
}

// sendHeartbeats sends a Heartbeat if needed, then checks the Replica's
// Follow stream for lag if the Primary and its term haven't changed.
func (s *Sender) sendHeartbeats(ctx context.Context) {
	ok := s.sendToPrimaryIfNeeded(ctx)
	cs := s.state.ClusterState()
	if cs.Primary.NodeID == s.lastPrimaryNodeID && cs.PrimaryTerm == s.lastPrimaryTerm {
		s.recoverIfCaughtUp(ctx, ok)
	}
}

// sendToPrimaryIfNeeded sends a standalone heartbeat to the Primary when the
// replication heartbeat cadence has elapsed without a recent Receipt. It
// reports false only when the Primary could not be reached.
func (s *Sender) sendToPrimaryIfNeeded(ctx context.Context) bool {
	cs := s.state.ClusterState()

	// Clear lastReceiptSent when the Primary changes so a receipt to
	// the old Primary does not suppress the first heartbeat to the new one.
	if cs.Primary.NodeID != s.lastPrimaryNodeID || cs.PrimaryTerm != s.lastPrimaryTerm {
		s.lastPrimaryNodeID = cs.Primary.NodeID
		s.lastPrimaryTerm = cs.PrimaryTerm
		s.behindCadences = 0
		s.lastReceiptSent.Store(0)
	}

	if cs.Primary.NodeID == "" {
		return false
	}
	if cs.Primary.NodeID == s.registration.GetNodeId() {
		return true
	}

	lastReceipt := s.lastReceiptSent.Load()
	if lastReceipt > 0 {
		elapsed := time.Duration(time.Now().UnixNano() - lastReceipt)
		if elapsed < s.interval {
			return true
		}
	}

	client := s.peers.PrimaryClient()
	if client == nil {
		return false
	}

	ns := s.BuildNodeState()

	sendCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if _, err := client.SendHeartbeat(sendCtx, ns); err != nil {
		if status.Code(err) == codes.NotFound {
			if _, err := client.RegisterNode(sendCtx, s.registration); err == nil {
				return true
			} else {
				s.logger.Warn("failed to rejoin primary", "error", err)
			}
		}
		s.logger.Warn("failed to send heartbeat",
			"target", "primary",
			"attempt", 1,
			"error", err,
		)

		if s.retryMetrics != nil {
			s.retryMetrics.Inc("heartbeat_send")
		}
		if _, err := client.SendHeartbeat(sendCtx, ns); err != nil {
			s.logger.Warn("failed to send heartbeat",
				"target", "primary",
				"attempt", 2,
				"error", err,
			)
			if s.state.ClusterState().PrimaryTerm == cs.PrimaryTerm {
				s.degradeSelf("primary heartbeat failed after retry", err)
			}
			return false
		}
	}

	if !s.primaryHeartbeatSent.Swap(true) {
		s.logger.Info("first primary heartbeat sent", "target", cs.Primary.NodeID)
	}
	return true
}

// BuildNodeState builds the Heartbeat sent to the Primary, either on its own
// or in a Receipt, using the latest local Revision when available.
func (s *Sender) BuildNodeState() *proto.NodeState {
	latestRevision, err := s.db.LatestRevision()
	if err != nil {
		s.logger.Warn("failed to get latest revision for heartbeat", "error", err)
	}

	return &proto.NodeState{
		NodeId:         s.registration.GetNodeId(),
		HealthState:    nodestate.HealthToProto(s.state.Health()),
		PrimaryState:   nodestate.PrimaryToProto(s.state.Primary()),
		LatestRevision: latestRevision,
		StartTime:      s.startTime,
	}
}

// degradeSelf degrades a Replica unless it became Primary during the RPC.
func (s *Sender) degradeSelf(reason string, cause error) {
	if s.state.Health() == nodestate.HealthDegraded || s.state.Primary() != nodestate.PrimaryReplica {
		return
	}

	if err := s.state.SetHealth(nodestate.HealthDegraded); err != nil {
		s.logger.Warn("failed to self-degrade after heartbeat failure",
			"reason", reason,
			"cause", cause,
			"error", err,
		)
		return
	}

	s.logger.Warn("node self-degraded after heartbeat failure",
		"reason", reason,
		"cause", cause,
	)
}

// recoverIfCaughtUp marks a Replica Degraded if it falls behind for
// followLagCadences intervals. It returns to Healthy once it catches up
// and reaches the Primary again.
//
// While the Primary is Starting, a successful Heartbeat is enough. Waiting
// for Follow would stall the election: the Primary needs Healthy Nodes for
// the Revision audit before it can serve Follow.
func (s *Sender) recoverIfCaughtUp(ctx context.Context, primaryOK bool) {
	caughtUp := s.caughtUp.Load()
	cs := s.state.ClusterState()
	if caughtUp == nil || ctx.Err() != nil || s.state.Primary() != nodestate.PrimaryReplica || cs.Primary.NodeID == s.registration.GetNodeId() || cs.Primary.NodeID == "" {
		s.behindCadences = 0
		return
	}
	if cs.PrimaryState != nodestate.PrimaryStarting && cs.PrimaryState != nodestate.PrimaryActive {
		s.behindCadences = 0
		return
	}
	if cs.PrimaryState == nodestate.PrimaryActive && !(*caughtUp)() {
		s.behindCadences++
		if s.behindCadences >= followLagCadences {
			s.degradeSelf("replica is not following the primary", nil)
		}
		return
	}
	s.behindCadences = 0
	if primaryOK && s.state.Health() == nodestate.HealthDegraded {
		s.recover("replica recovered to healthy")
	}
}

// recover returns a Degraded Replica to Healthy and logs msg.
func (s *Sender) recover(msg string) {
	if err := s.state.SetHealth(nodestate.HealthHealthy); err != nil {
		s.logger.Warn("failed to recover replica to healthy", "error", err)
		return
	}
	s.logger.Info(msg)
}
