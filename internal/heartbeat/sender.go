// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package heartbeat

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/netsy-dev/netsy/internal/metrics"
	"github.com/netsy-dev/netsy/internal/nodestate"
	"github.com/netsy-dev/netsy/internal/peerclient"
	"github.com/netsy-dev/netsy/internal/proto"
)

// RevisionSource provides the latest revision for heartbeat messages.
type RevisionSource interface {
	LatestRevision() (int64, error)
}

// PrimarySelfDegradeFunc is called when this node is the Primary and it
// self-degrades due to heartbeat failure. The callback should trigger the
// drain-flush-resign sequence asynchronously.
type PrimarySelfDegradeFunc func()

// Sender sends heartbeats to the Elector and Primary on a single
// cadence. It uses the following routing logic:
//
//   - To the Elector: always send on heartbeat_interval.
//   - To the Primary: send on heartbeat_interval only when
//     no Receipt has been sent within that window.
//   - When Elector == Primary: a single heartbeat satisfies both.
type Sender struct {
	logger    *slog.Logger
	nodeID    string
	state     *nodestate.State
	peers     *peerclient.Manager
	db        RevisionSource
	startTime int64
	interval  time.Duration

	onPrimarySelfDegrade PrimarySelfDegradeFunc

	// lastReceiptSent tracks when the last Receipt was sent to the
	// Primary, which should be updated atomically by the replication
	// layer. If zero, no Receipt has been sent yet.
	lastReceiptSent atomic.Int64

	// lastPrimaryNodeID tracks the Primary node ID from the previous
	// tick so we can clear lastReceiptSent on Primary changes.
	lastPrimaryMu     sync.Mutex
	lastPrimaryNodeID string

	electorHeartbeatSent atomic.Bool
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
	nodeID string,
	state *nodestate.State,
	peers *peerclient.Manager,
	db RevisionSource,
	startTime int64,
	interval time.Duration,
	retryMetrics *metrics.RetryMetrics,
) *Sender {
	return &Sender{
		logger:       logger,
		nodeID:       nodeID,
		state:        state,
		peers:        peers,
		db:           db,
		startTime:    startTime,
		interval:     interval,
		retryMetrics: retryMetrics,
	}
}

// SetPrimarySelfDegradeFunc sets a callback invoked when this node is the
// Primary and self-degrades due to heartbeat failure. Must be called before
// Run.
func (s *Sender) SetPrimarySelfDegradeFunc(fn PrimarySelfDegradeFunc) {
	s.onPrimarySelfDegrade = fn
}

// followLagCadences is how many consecutive heartbeat cadences a Replica may
// spend not caught up with a remote Primary before it self-degrades. It
// covers a Follow reconnect and a short replay.
const followLagCadences = 3

// EnableRecovery ties a Replica's health to caughtUp, which reports
// whether it holds every committed record on a live Follow stream. A Healthy
// Replica that stays behind a remote Primary for followLagCadences degrades,
// and a Degraded Replica returns to Healthy after a cadence in which every
// heartbeat succeeded and it is caught up. Call it once Loading has
// completed, so it never races the Loading flow's own transition to Healthy.
func (s *Sender) EnableRecovery(caughtUp func() bool) {
	s.caughtUp.Store(&caughtUp)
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

// sendHeartbeats sends one cadence of heartbeats to the Elector and Primary,
// then updates a Replica's health from its Follow stream.
func (s *Sender) sendHeartbeats(ctx context.Context) {
	var wg sync.WaitGroup
	var electorOK, primaryOK bool
	wg.Add(2)
	go func() { defer wg.Done(); electorOK = s.sendToElector(ctx) }()
	go func() { defer wg.Done(); primaryOK = s.sendToPrimaryIfNeeded(ctx) }()
	wg.Wait()
	s.recoverIfCaughtUp(ctx, electorOK, primaryOK)
}

// sendToElector sends one heartbeat to the current Elector, retrying once
// immediately before self-degrading this node. It reports whether the
// heartbeat was delivered.
func (s *Sender) sendToElector(ctx context.Context) bool {
	cs := s.state.ClusterState()
	client := s.peers.ElectorClient()

	if client == nil {
		return false
	}

	ns := s.BuildNodeState()

	sendCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if _, err := client.SendHeartbeat(sendCtx, ns); err != nil {
		s.logger.Warn("failed to send heartbeat",
			"target", "elector",
			"attempt", 1,
			"error", err,
		)

		if s.retryMetrics != nil {
			s.retryMetrics.Inc("heartbeat_send")
		}
		if _, err := client.SendHeartbeat(sendCtx, ns); err != nil {
			s.logger.Warn("failed to send heartbeat",
				"target", "elector",
				"attempt", 2,
				"error", err,
			)
			s.degradeSelf("elector heartbeat failed after retry", err)
			return false
		}
	}

	if !s.electorHeartbeatSent.Swap(true) {
		s.logger.Info("first elector heartbeat sent", "target", cs.Elector.NodeID)
	}

	// When Elector == Primary, this heartbeat satisfies both since the
	// server-side processing uses the same code path. Mark it so the
	// primary loop does not send a redundant heartbeat.
	if cs.Elector.NodeID != "" && cs.Elector.NodeID == cs.Primary.NodeID {
		s.lastReceiptSent.Store(time.Now().UnixNano())
	}
	return true
}

// sendToPrimaryIfNeeded sends a standalone heartbeat to the Primary when the
// replication heartbeat cadence has elapsed without a recent Receipt. It
// reports false only when the Primary could not be reached.
func (s *Sender) sendToPrimaryIfNeeded(ctx context.Context) bool {
	cs := s.state.ClusterState()

	// Clear lastReceiptSent when the Primary changes so a receipt to
	// the old Primary does not suppress the first heartbeat to the new one.
	s.lastPrimaryMu.Lock()
	if cs.Primary.NodeID != s.lastPrimaryNodeID {
		s.lastPrimaryNodeID = cs.Primary.NodeID
		s.lastReceiptSent.Store(0)
	}
	s.lastPrimaryMu.Unlock()

	// Skip when Elector == Primary (covered by elector heartbeat),
	// or when this node is the Primary.
	sameNode := cs.Elector.NodeID != "" && cs.Elector.NodeID == cs.Primary.NodeID
	isPrimary := cs.Primary.NodeID != "" && cs.Primary.NodeID == s.nodeID

	if sameNode || isPrimary {
		return true
	}

	client := s.peers.PrimaryClient()
	if client == nil {
		return false
	}

	// Only send if no Receipt (or elector heartbeat covering primary)
	// was sent within the replication interval.
	lastReceipt := s.lastReceiptSent.Load()
	if lastReceipt > 0 {
		elapsed := time.Duration(time.Now().UnixNano() - lastReceipt)
		if elapsed < s.interval {
			return true
		}
	}

	ns := s.BuildNodeState()

	sendCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if _, err := client.SendHeartbeat(sendCtx, ns); err != nil {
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
			s.degradeSelf("primary heartbeat failed after retry", err)
			return false
		}
	}

	if !s.primaryHeartbeatSent.Swap(true) {
		s.logger.Info("first primary heartbeat sent", "target", cs.Primary.NodeID)
	}
	return true
}

// BuildNodeState constructs the heartbeat payload sent to the Elector or
// Primary, using the latest local revision when available.
func (s *Sender) BuildNodeState() *proto.NodeState {
	latestRevision, err := s.db.LatestRevision()
	if err != nil {
		s.logger.Warn("failed to get latest revision for heartbeat", "error", err)
	}

	return &proto.NodeState{
		NodeId:         s.nodeID,
		HealthState:    nodestate.HealthToProto(s.state.Health()),
		ElectorState:   nodestate.ElectorToProto(s.state.Elector()),
		PrimaryState:   nodestate.PrimaryToProto(s.state.Primary()),
		LatestRevision: latestRevision,
		StartTime:      s.startTime,
	}
}

// degradeSelf transitions this node to Degraded once and logs the cause.
// When this node is the Primary, the self-degradation callback is invoked
// to trigger the drain-flush-resign sequence.
func (s *Sender) degradeSelf(reason string, cause error) {
	if s.state.Health() == nodestate.HealthDegraded {
		return
	}

	wasPrimary := s.state.Primary() != nodestate.PrimaryReplica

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

	if wasPrimary && s.onPrimarySelfDegrade != nil {
		s.onPrimarySelfDegrade()
	}
}

// recoverIfCaughtUp degrades a Healthy Replica that has stayed behind a
// remote Primary for followLagCadences, and returns a Degraded Replica to
// Healthy once it is caught up and both heartbeats this cadence were
// delivered, so the cause of a heartbeat-based self-degradation has cleared.
// A Primary is never changed here because it drains and restarts when it
// degrades.
//
// With no Primary there is nothing to catch up with, so a Degraded Replica
// recovers once its Elector heartbeat is delivered. Otherwise, losing the
// Node that was both Elector and Primary would leave every survivor
// Degraded, and Primary election, which only considers Healthy Nodes, could
// never pick one. A Replica that is behind still can't become Primary over
// one with newer data, as election picks the highest revision among the
// Nodes it contacts.
func (s *Sender) recoverIfCaughtUp(ctx context.Context, electorOK, primaryOK bool) {
	caughtUp := s.caughtUp.Load()
	primary := s.state.ClusterState().Primary.NodeID
	if caughtUp == nil || ctx.Err() != nil || s.state.Primary() != nodestate.PrimaryReplica || primary == s.nodeID {
		s.behindCadences = 0
		return
	}
	if primary == "" {
		s.behindCadences = 0
		if electorOK && s.state.Health() == nodestate.HealthDegraded {
			s.recover("replica recovered to healthy with no primary")
		}
		return
	}
	if !(*caughtUp)() {
		s.behindCadences++
		if s.behindCadences >= followLagCadences {
			s.degradeSelf("replica is not following the primary", nil)
		}
		return
	}
	s.behindCadences = 0
	if electorOK && primaryOK && s.state.Health() == nodestate.HealthDegraded {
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
