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
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/metadata"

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

	streamReady atomic.Bool
	done        chan struct{}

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
// not return until the follower has either received the Primary's Initial
// message or reported why initial synchronization did not complete.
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

// CaughtUp reports whether replay completed on the active ordered stream.
func (f *Follower) CaughtUp() bool { return f.streamReady.Load() }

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
	if cs.Primary.NodeID == "" || cs.Primary.NodeID == f.nodeID {
		f.finishInitialSync(ErrNoRemotePrimary)
		return nil
	}

	client := f.peers.PrimaryClient()
	if client == nil {
		return fmt.Errorf("primary client is not connected")
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	resume := strconv.FormatInt(f.state.Committed(), 10)
	stream, err := client.Follow(metadata.AppendToOutgoingContext(ctx, "netsy-resume-after", resume))
	if err != nil {
		return err
	}
	header, err := stream.Header()
	if err != nil {
		return err
	}
	if ack := header.Get("netsy-resume-after"); len(ack) != 1 || ack[0] != resume {
		return fmt.Errorf("primary did not acknowledge Follow replay from %s", resume)
	}

	f.logger.Info("follow stream established", "primary", cs.Primary.NodeID)

	defer f.streamReady.Store(false)
	return f.processStream(stream)
}

// processStream handles replay and subsequent live updates on one stream.
func (f *Follower) processStream(stream proto.Primary_FollowClient) error {
	replaying := true
	received := f.state.Committed()
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}

		switch payload := msg.Payload.(type) {
		case *proto.PrimaryMessage_Initial:
			if !replaying || received != payload.Initial.GetCommittedRevision() {
				return fmt.Errorf("incomplete replay: received %d, initial %d", received, payload.Initial.GetCommittedRevision())
			}
			if err := f.handleInitial(payload.Initial); err != nil {
				f.finishInitialSync(err)
				return err
			}
			f.streamReady.Store(true)
			f.finishInitialSync(nil)
			replaying = false

		case *proto.PrimaryMessage_Record:
			rev := payload.Record.GetRevision()
			committed := f.state.Committed()
			if rev != committed+1 {
				return fmt.Errorf("received revision %d, want %d", rev, committed+1)
			}
			if _, err := f.db.ReplicateTentativeRecord(payload.Record, committed); err != nil {
				return err
			}
			received = rev
			// Every replayed record is committed, so confirm it now: a
			// stream evicted mid-replay then resumes after it.
			if replaying {
				f.publishCommitted(rev)
			} else if err := f.sendReceipt(stream, rev); err != nil {
				return err
			}

		case *proto.PrimaryMessage_Commit:
			if replaying || payload.Commit != received || received != f.state.Committed()+1 {
				return fmt.Errorf("commit %d without matching record", payload.Commit)
			}
			f.publishCommitted(payload.Commit)

		case *proto.PrimaryMessage_Compact:
			if err := f.handleCompact(payload.Compact); err != nil {
				return err
			}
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

// handleInitial publishes the replayed prefix and compaction floor.
func (f *Follower) handleInitial(initial *proto.Initial) error {
	if initial.GetCompactionRevision() > 0 {
		if err := f.db.PersistCompactionRevision(initial.GetCompactionRevision()); err != nil {
			return err
		}
	}

	f.state.SetCompaction(initial.GetCompactionRevision())
	f.publishCommitted(initial.GetCommittedRevision())

	f.logger.Info("received initial",
		"committed_revision", initial.GetCommittedRevision(),
		"compaction_revision", initial.GetCompactionRevision(),
	)

	return nil
}

// sendReceipt acknowledges a live record after it is durable locally.
func (f *Follower) sendReceipt(stream proto.Primary_FollowClient, revision int64) error {
	receipt := &proto.ReplicaMessage{
		Revision:  revision,
		Heartbeat: f.heartbeatSender.BuildNodeState(),
	}

	if err := stream.Send(receipt); err != nil {
		f.logger.Warn("failed to send receipt",
			"attempt", 1,
			"revision", receipt.GetRevision(),
			"error", err,
		)

		if f.retryMetrics != nil {
			f.retryMetrics.Inc("receipt_send")
		}
		if err := stream.Send(receipt); err != nil {
			f.logger.Warn("failed to send receipt",
				"attempt", 2,
				"revision", receipt.GetRevision(),
				"error", err,
			)
			f.degradeSelf("receipt send failed after retry", err)
			return err
		}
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
