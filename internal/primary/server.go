// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/podplane/adapters/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/netsy-dev/netsy/v2/internal/config"
	"github.com/netsy-dev/netsy/v2/internal/localdb"
	"github.com/netsy-dev/netsy/v2/internal/metrics"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/peerclient"
	"github.com/netsy-dev/netsy/v2/internal/proto"
	"github.com/netsy-dev/netsy/v2/internal/snapshot"
	"github.com/netsy-dev/netsy/v2/internal/watch"
)

// Server implements the Primary gRPC service. It manages Cluster membership,
// processes transactions and tracks Heartbeats and Receipts from Replicas.
type Server struct {
	proto.UnimplementedPrimaryServer

	logger         *slog.Logger
	config         *config.Config
	db             localdb.Database
	storageClient  storage.Bucket
	writeLease     *writeLease
	snapshotWorker *snapshot.Worker
	cleaner        *snapshot.Cleaner
	state          *nodestate.State
	peerClients    *peerclient.Manager
	watchManager   *watch.Manager
	metrics        *Metrics
	replicas       *Replicas
	followMu       sync.RWMutex
	followStreams  map[string]*followSession

	svcMu         sync.Mutex
	workers       sync.WaitGroup
	onResign      func() // Signals the election loop from a storage recovery worker.
	holdsTerm     func(uint64) bool
	quorumBlocked bool // guarded by leaderTxnGate

	nodeMap        *nodeMap
	pushMu         sync.Mutex // serializes updates to readiness and membership count
	localStartTime int64
	// Only the audit worker reads and clears these after acquisition.
	previousPrimary    string
	unknownPredecessor bool

	chunkBuffer *chunkBuffer

	degradationWindow    time.Duration
	quorumReceiptTimeout time.Duration
	compactionMetrics    *metrics.CompactionMetrics
	retryMetrics         *metrics.RetryMetrics
	storageMetrics       *metrics.ObjectStorageMetrics

	lastWritePath string

	// syncRevision records the revision of a failed quorum write. A write that
	// reuses this revision must use synchronous object storage, even if quorum
	// has recovered. Only accessed under leaderTxnGate.
	syncRevision int64

	// leaderTxnGate serializes admission to the Primary write path.
	// It is a channel, rather than a mutex, so requests can stop waiting when
	// their client context is canceled.
	leaderTxnGate chan struct{}

	// nextRevisionID holds the next revision ID to assign.
	// Managed atomically to ensure thread-safe access.
	nextRevisionID atomic.Int64

	// receiptCollector is non-nil when a quorum transaction is waiting for
	// Receipts. At most one is active at a time because leaderTxnGate
	// serializes all writes. receiptCollectorMu guards the active receipt
	// collector.
	receiptCollector   *receiptCollector
	receiptCollectorMu sync.Mutex
}

// NewServer constructs the Primary server and seeds its next revision
// counter from the database.
func NewServer(
	logger *slog.Logger,
	conf *config.Config,
	db localdb.Database,
	snapshotWorker *snapshot.Worker,
	storageClient storage.Bucket,
	state *nodestate.State,
	peerClients *peerclient.Manager,
	watchManager *watch.Manager,
	m *Metrics,
	compactionMetrics *metrics.CompactionMetrics,
	retryMetrics *metrics.RetryMetrics,
	storageMetrics *metrics.ObjectStorageMetrics,
) (*Server, error) {
	lease := &writeLease{}
	s := &Server{
		logger:               logger,
		config:               conf,
		db:                   db,
		storageClient:        storageClient,
		writeLease:           lease,
		snapshotWorker:       snapshotWorker,
		state:                state,
		peerClients:          peerClients,
		watchManager:         watchManager,
		metrics:              m,
		nodeMap:              newNodeMap(logger.With("component", "node-map")),
		replicas:             NewReplicas(),
		followStreams:        make(map[string]*followSession),
		compactionMetrics:    compactionMetrics,
		retryMetrics:         retryMetrics,
		storageMetrics:       storageMetrics,
		leaderTxnGate:        make(chan struct{}, 1),
		quorumReceiptTimeout: defaultQuorumReceiptTimeout,
		chunkBuffer: newChunkBuffer(
			logger,
			state,
			storageClient,
			conf.NodeID,
			conf.Replication.ChunkBuffer.ThresholdSizeMB,
			conf.Replication.ChunkBuffer.ThresholdAge.Duration,
			storageMetrics,
			lease,
		),
		degradationWindow: conf.Membership.DegradationWindow(),
	}

	s.chunkBuffer.setMetrics(m)

	if err := s.initializeRevisionCounter(); err != nil {
		return nil, err
	}

	return s, nil
}

// changeMembership pauses new writes and flushes buffered Records to object
// storage so acknowledged writes no longer depend on the old quorum.
func (s *Server) changeMembership(ctx context.Context, nodeID string, change func() error) error {
	select {
	case s.leaderTxnGate <- struct{}{}:
		defer func() { <-s.leaderTxnGate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if s.state.Primary() != nodestate.PrimaryActive {
		return status.Error(codes.FailedPrecondition, "only the active primary can change membership")
	}
	if err := s.chunkBuffer.drain(ctx); err != nil {
		return err
	}
	if err := s.CheckWriteLease(); err != nil {
		return err
	}
	if err := change(); err != nil {
		// A timed-out registration write or delete may have succeeded.
		// Use synchronous storage until the next holder reloads membership.
		s.quorumBlocked = true
		return err
	}
	if !s.registered(nodeID) {
		s.followMu.Lock()
		if session := s.followStreams[nodeID]; session != nil {
			s.closeSessionLocked(session)
		}
		s.followMu.Unlock()
	}
	return nil
}

// AttachCleaner connects chunk cleanup to this server's write path. Cleanup
// is capped at the chunk buffer's durable ceiling, so it never passes a
// chunk that has not been written yet, and it is woken whenever that
// ceiling may have advanced.
func (s *Server) AttachCleaner(c *snapshot.Cleaner) {
	s.cleaner = c
	c.SetCeiling(s.chunkBuffer.durableCeiling)
	s.chunkBuffer.setOnWritten(c.Wake)
}

// Replicas returns the server's Replica tracker.
func (s *Server) Replicas() *Replicas {
	return s.replicas
}

// GracefulDrain transitions the Primary to Draining, waits for the last
// transaction to finish and flushes the chunk buffer to object storage.
// If the flush fails, the Primary must keep its registration.
func (s *Server) GracefulDrain(ctx context.Context) error {
	drainStart := time.Now()
	ps := s.state.Primary()
	if ps == nodestate.PrimaryReplica {
		return nil
	}

	s.logger.Info("drain_started")

	// Transition to Draining if currently Active or Starting.
	if ps == nodestate.PrimaryActive || ps == nodestate.PrimaryStarting {
		if err := s.state.SetPrimary(nodestate.PrimaryDraining); err != nil {
			return fmt.Errorf("transition to draining: %w", err)
		}
	}

	// Wait for the last admitted transaction before flushing its records.
	select {
	case s.leaderTxnGate <- struct{}{}:
		defer func() { <-s.leaderTxnGate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := s.chunkBuffer.drain(ctx); err != nil {
		s.logger.Error("chunk buffer flush failed during graceful drain", "error", err)
		if s.metrics != nil {
			s.metrics.DrainDuration.WithLabelValues("error").Observe(time.Since(drainStart).Seconds())
		}
		s.logger.Info("drain_completed", "result", "error", "duration_ms", time.Since(drainStart).Milliseconds())
		return fmt.Errorf("chunk buffer flush: %w", err)
	}

	if s.metrics != nil {
		s.metrics.DrainDuration.WithLabelValues("success").Observe(time.Since(drainStart).Seconds())
	}
	s.logger.Info("drain_completed", "result", "success", "duration_ms", time.Since(drainStart).Milliseconds())
	return s.CheckWriteLease()
}

// ResignLeadership transitions the Primary from Draining to Replica after
// storage recovery and asks s3lect to release the lease.
func (s *Server) ResignLeadership() error {
	if s.state.Primary() != nodestate.PrimaryDraining {
		return fmt.Errorf("cannot resign leadership: primary state is %s, not draining", s.state.Primary())
	}
	if err := s.CheckWriteLease(); err != nil {
		return err
	}
	if err := s.state.SetPrimary(nodestate.PrimaryReplica); err != nil {
		return fmt.Errorf("transition from draining to replica: %w", err)
	}
	s.writeLease.term.Load().cancel()
	s.logger.Info("primary leadership resigned")
	if s.onResign != nil {
		s.onResign()
	}
	return nil
}

// initializeRevisionCounter sets the next revision ID based on the highest
// revision currently in the database. This should only be called on leader
// startup.
func (s *Server) initializeRevisionCounter() error {
	latestRevision, err := s.db.LatestRevision()
	if err != nil {
		return err
	}
	s.nextRevisionID.Store(latestRevision + 1)
	return nil
}

// SendHeartbeat records a standalone Heartbeat from a registered Replica.
// It updates the node map even before the Replica opens a Follow stream.
func (s *Server) SendHeartbeat(_ context.Context, req *proto.NodeState) (_ *emptypb.Empty, err error) {
	if err := s.requirePrimary(); err != nil {
		return nil, err
	}
	if req.GetNodeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id is required")
	}
	if !s.registered(req.GetNodeId()) {
		return nil, status.Error(codes.NotFound, "node must register with the primary")
	}

	health := nodestate.HealthFromProto(req.GetHealthState())
	primary := nodestate.PrimaryFromProto(req.GetPrimaryState())

	// Membership heartbeats can precede Follow registration during preflight.
	s.observeHeartbeat(req)
	s.replicas.UpdateHeartbeat(req.GetNodeId(), health, primary, req.GetLatestRevision())

	return &emptypb.Empty{}, nil
}

// requirePrimary returns a gRPC error if this node is not in a Primary
// state that accepts connections (Starting, Active, or Draining).
func (s *Server) requirePrimary() error {
	ps := s.state.Primary()
	switch ps {
	case nodestate.PrimaryStarting, nodestate.PrimaryActive, nodestate.PrimaryDraining:
		return nil
	default:
		return status.Errorf(codes.FailedPrecondition, "this node is not the primary (state: %s)", ps)
	}
}

// requireActivePrimary returns a gRPC error if this node is not the active
// Primary that can accept client write traffic.
func (s *Server) requireActivePrimary() error {
	if s.state.Primary() != nodestate.PrimaryActive {
		return status.Errorf(codes.FailedPrecondition, "this node is not accepting writes (state: %s)", s.state.Primary())
	}

	return nil
}

// defaultQuorumReceiptTimeout is the default maximum time the Primary waits
// for Replica Receipts during a quorum transaction before rolling back.
const defaultQuorumReceiptTimeout = 1 * time.Second

// degradationCheckInterval is how often the degradation loop checks for
// Replicas that have missed heartbeats.
const degradationCheckInterval = 100 * time.Millisecond

// preflightRetryDelay is the wait between Primary preflight retries while the
// node remains elected and in the Starting state.
const preflightRetryDelay = time.Second

// errPreflightStopped reports that Primary preflight should stop because the
// node lost the Starting state or its context was cancelled.
var errPreflightStopped = errors.New("primary preflight stopped")

// initialRecordKey is the key of the record the first Primary writes at
// revision 1 on an empty cluster so the committed revision starts at 1, for
// parity with etcd. Later Primaries and Replicas inherit it through the
// normal chunk and snapshot pathways.
const initialRecordKey = "_netsy"

// RunDegradationLoop periodically checks all Replicas and marks any as
// Degraded if they have missed the configured number of consecutive
// heartbeats. It runs until ctx is cancelled.
func (s *Server) RunDegradationLoop(ctx context.Context) {
	if s.degradationWindow == 0 {
		s.logger.Warn("degradation window is 0, replication health checking disabled")
		return
	}

	ticker := time.NewTicker(degradationCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.checkDegradation()
		}
	}
}

// checkDegradation marks Replicas Degraded if they miss too many consecutive
// Heartbeats, excluding them from the write quorum.
func (s *Server) checkDegradation() {
	deadline := s.degradationWindow
	now := time.Now().UnixNano()
	entries := s.replicas.All()

	for _, entry := range entries {
		if entry.Health() == nodestate.HealthDegraded {
			continue
		}
		lastHB := entry.LastHeartbeat.Load()
		if time.Duration(now-lastHB) < deadline {
			continue
		}

		s.logger.Warn("marking replica degraded due to missed heartbeats",
			"node_id", entry.NodeID,
			"last_heartbeat_age", time.Duration(now-lastHB).String(),
			"deadline", deadline,
		)

		entry.SetHealth(nodestate.HealthDegraded)
	}
}

// collectReceipt is called from the Follow receive loop when a Replica
// sends a Receipt. If a receipt collector is active for the receipted
// revision, the receipt is forwarded to it.
func (s *Server) collectReceipt(nodeID string, revision int64) {
	s.receiptCollectorMu.Lock()
	c := s.receiptCollector
	s.receiptCollectorMu.Unlock()

	if c == nil || c.revision != revision {
		return
	}
	c.collectReceipt(nodeID)
}

// setReceiptCollector installs a new receipt collector as the active one.
func (s *Server) setReceiptCollector(c *receiptCollector) {
	s.receiptCollectorMu.Lock()
	s.receiptCollector = c
	s.receiptCollectorMu.Unlock()
}

// clearReceiptCollector removes the active receipt collector.
func (s *Server) clearReceiptCollector() {
	s.receiptCollectorMu.Lock()
	s.receiptCollector = nil
	s.receiptCollectorMu.Unlock()
}
