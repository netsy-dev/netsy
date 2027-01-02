// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package replication

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/netsy-dev/netsy/v2/internal/heartbeat"
	"github.com/netsy-dev/netsy/v2/internal/localdb"
	"github.com/netsy-dev/netsy/v2/internal/metrics"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/peerclient"
	"github.com/netsy-dev/netsy/v2/internal/proto"
	"github.com/netsy-dev/netsy/v2/internal/watch"
)

// reconnectDelay is the wait time before retrying a Follow stream
// connection after a failure.
const reconnectDelay = time.Second

// ErrNoRemotePrimary indicates bootstrap can use its object-storage baseline without Follow.
var ErrNoRemotePrimary = errors.New("no remote primary for initial sync")

// Follower connects to the Primary's Follow RPC as a Replica, receives
// PrimaryMessages, persists records locally, and sends Receipts.
type Follower struct {
	logger          *slog.Logger
	nodeID          string
	state           *nodestate.State
	peers           *peerclient.Manager
	db              localdb.Database
	heartbeatSender *heartbeat.Sender
	watchManager    *watch.Manager

	mu                  sync.Mutex
	cancel              context.CancelFunc
	requireInitialSync  bool
	initialSyncWaiterCh chan error

	readyTerm atomic.Uint64 // Zero until the Replica receives CaughtUp on the current stream.
	done      chan struct{}

	metrics           *Metrics
	compactionMetrics *metrics.CompactionMetrics
	retryMetrics      *metrics.RetryMetrics
}

// SetMetrics sets the Replica-scoped metrics reference.
func (f *Follower) SetMetrics(m *Metrics) {
	f.metrics = m
}

// NewFollower creates a new replication Follower.
func NewFollower(
	logger *slog.Logger,
	nodeID string,
	state *nodestate.State,
	peers *peerclient.Manager,
	db localdb.Database,
	heartbeatSender *heartbeat.Sender,
	watchManager *watch.Manager,
	replicaMetrics *Metrics,
	compactionMetrics *metrics.CompactionMetrics,
	retryMetrics *metrics.RetryMetrics,
) *Follower {
	return &Follower{
		logger:            logger,
		nodeID:            nodeID,
		state:             state,
		peers:             peers,
		db:                db,
		heartbeatSender:   heartbeatSender,
		watchManager:      watchManager,
		metrics:           replicaMetrics,
		compactionMetrics: compactionMetrics,
		retryMetrics:      retryMetrics,
	}
}

// RequireInitialSync marks the next Start call as a bootstrap start that must
// not return until the Replica catches up or reports why it couldn't.
func (f *Follower) RequireInitialSync() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.requireInitialSync = true
}

// Start begins the Follow stream loop in a background goroutine. It is a
// no-op if the follower is already running. When RequireInitialSync was called
// beforehand, Start blocks until that initial synchronization requirement has
// been satisfied.
func (f *Follower) Start(parent context.Context) error {
	f.mu.Lock()

	waitCh := f.initialSyncWaiterCh
	if f.cancel != nil {
		f.mu.Unlock()
		if waitCh != nil {
			return <-waitCh
		}
		return nil
	}

	if f.requireInitialSync {
		waitCh = make(chan error, 1)
		f.initialSyncWaiterCh = waitCh
		f.requireInitialSync = false
	}

	ctx, cancel := context.WithCancel(parent)
	f.cancel = cancel
	done := make(chan struct{})
	f.done = done
	f.mu.Unlock()

	go func() { defer close(done); f.run(ctx) }()
	f.logger.Info("follower started")

	if waitCh != nil {
		return <-waitCh
	}
	return nil
}

// Stop cancels the Follow stream loop. It is a no-op if the follower
// is not running.
func (f *Follower) Stop() {
	f.mu.Lock()
	if f.cancel == nil {
		f.mu.Unlock()
		return
	}

	done := f.done
	f.cancel()
	f.mu.Unlock()
	<-done
	f.mu.Lock()
	if f.done == done {
		f.cancel = nil
	}
	f.mu.Unlock()

	f.logger.Info("follower stopped")
}

// CaughtUp reports whether the Replica has caught up on a Follow stream
// for the Active Primary's current term.
func (f *Follower) CaughtUp() bool {
	term := f.readyTerm.Load()
	cs := f.state.ClusterState()
	return term != 0 && term == cs.PrimaryTerm && cs.PrimaryState == nodestate.PrimaryActive
}

// currentPrimary rejects stale streams even if a new term has the same Node ID.
func (f *Follower) currentPrimary(cs nodestate.ClusterState) bool {
	now := f.state.ClusterState()
	return now.PrimaryState == nodestate.PrimaryActive && now.PrimaryTerm == cs.PrimaryTerm && now.Primary.NodeID == cs.Primary.NodeID
}

// run is the internal reconnect loop.
func (f *Follower) run(ctx context.Context) {
	defer func() { f.finishInitialSync(ctx.Err()) }()
	for ctx.Err() == nil {
		if err := f.connectAndFollow(ctx); err != nil {
			f.logger.Warn("follow stream ended", "error", err)
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(reconnectDelay):
		}
	}
}

// connectAndFollow attempts one Follow stream session.
func (f *Follower) connectAndFollow(ctx context.Context) error {
	cs := f.state.ClusterState()

	// Skip if no Primary, or if this node is the Primary.
	if cs.Primary.NodeID == "" || cs.Primary.NodeID == f.nodeID || cs.PrimaryState != nodestate.PrimaryActive || cs.PrimaryTerm == 0 {
		f.finishInitialSync(ErrNoRemotePrimary)
		return nil
	}

	client := f.peers.PrimaryClient()
	if client == nil {
		return fmt.Errorf("primary client is not connected")
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Recv can block indefinitely on an idle, superseded stream.
	go func() {
		ticker := time.NewTicker(reconnectDelay)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if !f.currentPrimary(cs) {
					cancel()
					return
				}
			}
		}
	}()
	stream, err := client.Follow(ctx)
	if err != nil {
		return err
	}
	req := &proto.FollowRequest{ResumeAfter: f.state.Committed(), PrimaryTerm: cs.PrimaryTerm}
	if err := stream.Send(&proto.ReplicaMessage{Payload: &proto.ReplicaMessage_Follow{Follow: req}}); err != nil {
		return err
	}

	defer f.readyTerm.Store(0)
	return f.processStream(ctx, stream, cs)
}

// processStream handles catch-up and subsequent live updates on one stream.
func (f *Follower) processStream(ctx context.Context, stream proto.Primary_FollowClient, cs nodestate.ClusterState) error {
	catchingUp := true
	received := f.state.Committed()
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}

		if ctx.Err() != nil || !f.currentPrimary(cs) {
			return context.Canceled
		}

		switch payload := msg.Payload.(type) {
		case *proto.PrimaryMessage_CaughtUp:
			if !catchingUp {
				return fmt.Errorf("duplicate CaughtUp")
			}
			if want := payload.CaughtUp.GetCommittedRevision(); received != want {
				return fmt.Errorf("incomplete catch-up: received %d, want %d", received, want)
			}
			if err := f.handleCaughtUp(ctx, cs, payload.CaughtUp); err != nil {
				if errors.Is(err, context.Canceled) {
					return err
				}
				f.finishInitialSync(err)
				return err
			}
			f.readyTerm.Store(cs.PrimaryTerm)
			f.finishInitialSync(nil)
			catchingUp = false

		case *proto.PrimaryMessage_Record:
			rev := payload.Record.GetRevision()
			committed := f.state.Committed()
			if rev != committed+1 {
				return fmt.Errorf("received revision %d, want %d", rev, committed+1)
			}
			if _, err := f.db.ReplicateTentativeRecord(payload.Record, committed); err != nil {
				return err
			}
			if ctx.Err() != nil || !f.currentPrimary(cs) {
				return context.Canceled
			}
			received = rev
			// Records sent during catch-up are already committed. Confirm each
			// one now so a new stream can resume where this one stopped.
			if catchingUp {
				f.publishCommitted(rev)
			} else if err := f.sendReceipt(ctx, stream, cs, rev); err != nil {
				return err
			}

		case *proto.PrimaryMessage_Commit:
			if catchingUp || payload.Commit != received || received != f.state.Committed()+1 {
				return fmt.Errorf("commit %d without matching record", payload.Commit)
			}
			f.publishCommitted(payload.Commit)

		case *proto.PrimaryMessage_Compact:
			if catchingUp {
				return fmt.Errorf("received compact before CaughtUp")
			}
			if err := f.handleCompact(payload.Compact); err != nil {
				return err
			}
		default:
			return fmt.Errorf("missing or unknown PrimaryMessage payload")
		}
	}
}

// finishInitialSync notifies bootstrap once, across all reconnect attempts.
func (f *Follower) finishInitialSync(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.initialSyncWaiterCh != nil {
		f.initialSyncWaiterCh <- err
		f.initialSyncWaiterCh = nil
	}
}

// handleCaughtUp saves the Compaction Revision before live replication starts.
func (f *Follower) handleCaughtUp(ctx context.Context, cs nodestate.ClusterState, caughtUp *proto.CaughtUp) error {
	if caughtUp.GetCompactionRevision() > 0 {
		if err := f.db.PersistCompactionRevision(caughtUp.GetCompactionRevision()); err != nil {
			return err
		}
	}

	if ctx.Err() != nil || !f.currentPrimary(cs) {
		return context.Canceled
	}
	f.state.SetCompaction(caughtUp.GetCompactionRevision())
	f.publishCommitted(caughtUp.GetCommittedRevision())

	f.logger.Info("replica caught up",
		"primary", cs.Primary.NodeID,
		"committed_revision", caughtUp.GetCommittedRevision(),
		"compaction_revision", caughtUp.GetCompactionRevision(),
	)

	return nil
}

// sendReceipt acknowledges a live record after it is durable locally.
func (f *Follower) sendReceipt(ctx context.Context, stream proto.Primary_FollowClient, cs nodestate.ClusterState, revision int64) error {
	receipt := &proto.Receipt{
		Revision:  revision,
		Heartbeat: f.heartbeatSender.BuildNodeState(),
	}
	msg := &proto.ReplicaMessage{Payload: &proto.ReplicaMessage_Receipt{Receipt: receipt}}

	if ctx.Err() != nil || !f.currentPrimary(cs) {
		return context.Canceled
	}
	if err := stream.Send(msg); err != nil {
		f.logger.Warn("failed to send receipt",
			"attempt", 1,
			"revision", receipt.GetRevision(),
			"error", err,
		)

		if ctx.Err() != nil || !f.currentPrimary(cs) {
			return context.Canceled
		}
		if f.retryMetrics != nil {
			f.retryMetrics.Inc("receipt_send")
		}
		if err := stream.Send(msg); err != nil {
			if ctx.Err() != nil || !f.currentPrimary(cs) {
				return context.Canceled
			}
			f.logger.Warn("failed to send receipt",
				"attempt", 2,
				"revision", receipt.GetRevision(),
				"error", err,
			)
			f.degradeSelf("receipt send failed after retry", err)
			return err
		}
	}

	if ctx.Err() != nil || !f.currentPrimary(cs) {
		return context.Canceled
	}
	f.heartbeatSender.MarkReceiptSent()
	if f.metrics != nil {
		f.metrics.ReceiptAge.MarkSent()
	}
	return nil
}

// publishCommitted makes confirmed records visible to reads and Watches.
func (f *Follower) publishCommitted(revision int64) {
	f.state.SetCommitted(revision)
	if f.watchManager != nil {
		f.watchManager.DeliverCommitted(revision)
	}
}

// handleCompact persists the Primary's compaction revision update,
// updates in-memory state, and enqueues async compaction execution.
func (f *Follower) handleCompact(compactionRevision int64) error {
	if err := f.db.PersistCompactionRevision(compactionRevision); err != nil {
		return err
	}

	f.state.SetCompaction(compactionRevision)

	f.logger.Info("received compaction revision update",
		"compaction_revision", compactionRevision,
	)

	go func() {
		start := time.Now()
		affected, err := f.db.ExecuteCompaction(compactionRevision, f.state.Committed())
		if err != nil {
			if f.compactionMetrics != nil {
				f.compactionMetrics.Duration.WithLabelValues("error").Observe(time.Since(start).Seconds())
			}
			f.logger.Error("compaction execution failed",
				"compaction_revision", compactionRevision, "error", err,
			)
			return
		}
		if f.compactionMetrics != nil {
			f.compactionMetrics.Duration.WithLabelValues("success").Observe(time.Since(start).Seconds())
		}
		f.logger.Info("compaction execution completed",
			"compaction_revision", compactionRevision, "records_compacted", affected,
		)
	}()

	return nil
}
