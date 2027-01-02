// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package elector

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/podplane/adapters/coordination"
	"github.com/podplane/s3lect/v3"

	"github.com/netsy-dev/netsy/v2/internal/config"
	"github.com/netsy-dev/netsy/v2/internal/metrics"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/peerclient"
	"github.com/netsy-dev/netsy/v2/internal/proto"
	"github.com/podplane/adapters/storage"
	"google.golang.org/protobuf/types/known/emptypb"
)

// lockfilePath is the object storage key used by s3lect for Elector coordination.
const lockfilePath = "leader/elector.json"

// Runner manages the s3lect Elector, the dedicated HTTPS election health
// server, and wires leadership change notifications into the local node state.
type Runner struct {
	logger       *slog.Logger
	nodeID       string
	peerAddr     string
	elector      *s3lect.Elector
	healthSrv    *s3lect.HealthServer
	state        *nodestate.State
	server       *Server
	leaderCancel context.CancelFunc // cancels bootstrap and deregistration loop on leadership loss
}

// New creates a Runner that is ready to start. It configures the s3lect
// Elector with peer-mode enabled and registers leadership callbacks that
// update the local node state.
func New(
	logger *slog.Logger,
	cfg *config.Config,
	state *nodestate.State,
	store storage.Bucket,
	serverCert *tls.Certificate,
	localStartTime int64,
	localDB RevisionSource,
	peers *peerclient.Manager,
	retryMetrics *metrics.RetryMetrics,
) (*Runner, error) {
	caCertPEM, err := os.ReadFile(cfg.TLSCACert)
	if err != nil {
		return nil, fmt.Errorf("failed to read CA cert for s3lect peer mode: %w", err)
	}

	r := &Runner{
		logger:   logger,
		nodeID:   cfg.NodeID,
		peerAddr: cfg.AdvertisePeer,
		state:    state,
	}

	electorCfg := &s3lect.Config{
		LockfileKey:         lockfilePath,
		ServerID:            cfg.NodeID,
		ServerTokenPath:     cfg.ServerTokenPath,
		ServerAddr:          cfg.AdvertiseElection,
		FrequentInterval:    5 * time.Second,
		InfrequentInterval:  30 * time.Second,
		LeaderTimeout:       15 * time.Second,
		LeaderShutdownGrace: 3 * time.Second,
		PeerMode:            true,
		PeerHealthPath:      "/health/leadership",
		PeerCACert:          caCertPEM,
		OnAcquireLeadership: func(ctx context.Context) error {
			term, _ := s3lect.LeaderTerm(ctx)
			return r.onAcquireLeadership(term)
		},
		OnLoseLeadership: func(ctx context.Context) error {
			return r.onLoseLeadership()
		},
	}

	backend := coordination.FromBucket(store)
	if err := coordination.Check(context.Background(), backend, lockfilePath+".check"); err != nil {
		return nil, fmt.Errorf("check object storage: %w", err)
	}
	elector, err := s3lect.New(s3lect.Options{
		Config: electorCfg,
		Store:  backend,
		Logger: logger.With("component", "s3lect"),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create s3lect elector: %w", err)
	}
	r.elector = elector

	healthSrv, err := s3lect.NewHealthServer(s3lect.HealthServerConfig{
		BindAddress: cfg.BindElection,
		Certificate: *serverCert,
		Elector:     elector,
		Logger:      logger.With("component", "s3lect-health"),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create s3lect health server: %w", err)
	}
	r.healthSrv = healthSrv

	quorum := -1
	if cfg.Replication.Quorum != nil {
		quorum = *cfg.Replication.Quorum
	}

	r.server = NewServer(
		logger.With("component", "elector-server"),
		cfg.ClusterID,
		store,
		state,
		cfg.HeartbeatInterval.Duration,
		cfg.Elector.DeregistrationTimeout.Duration,
		cfg.Elector.DegradationCount,
		cfg.NodeID,
		localStartTime,
		localDB,
		quorum,
		cfg.Elector.PrimaryPriorTimeout.Duration,
		peers,
		nil,
		retryMetrics,
	)
	r.server.bootstrapTempDir = cfg.DataDir
	r.server.leadership = elector.Status

	return r, nil
}

// SetMetrics sets the Elector metrics on the underlying server. This
// is called after construction because the Runner is created before
// the metrics registry is available.
func (r *Runner) SetMetrics(m *Metrics) {
	r.server.metrics = m
}

// Start begins the election health server and the s3lect election loop.
func (r *Runner) Start(ctx context.Context) error {
	if err := r.healthSrv.Start(ctx); err != nil {
		return fmt.Errorf("failed to start election health server: %w", err)
	}
	r.logger.Info("election health server started")

	if err := r.elector.Start(ctx); err != nil {
		return fmt.Errorf("failed to start s3lect elector: %w", err)
	}
	r.logger.Info("s3lect elector started")
	return nil
}

// WaitForFirstElection blocks until an election cycle shows who the
// Elector is: this node, or another node. s3lect runs OnAcquireLeadership
// before it completes a cycle, so when this node is the leader its elector
// state is already ElectorLeader.
//
// After a restart without a server token, the lockfile can still name this
// node even though it isn't the leader. That record belongs to the node's
// previous process, so keep waiting until it times out and a real Elector
// emerges.
func (r *Runner) WaitForFirstElection(ctx context.Context) (s3lect.LeadershipStatus, error) {
	return waitForHolder(ctx, r.elector, r.nodeID)
}

// electionWaiter reports election results as they become available.
type electionWaiter interface {
	WaitForNextElection(context.Context, time.Time) (s3lect.LeadershipStatus, error)
}

// waitForHolder ignores a lease left by an earlier process with the same Node ID.
func waitForHolder(ctx context.Context, lease electionWaiter, nodeID string) (s3lect.LeadershipStatus, error) {
	var since time.Time
	for {
		status, err := lease.WaitForNextElection(ctx, since)
		if err != nil {
			return s3lect.LeadershipStatus{}, err
		}
		if status.IsLeader || (status.LeaderID != "" && status.LeaderID != nodeID) {
			return status, nil
		}
		since = time.Now()
	}
}

// IsLeader reports whether this node is currently the Elector.
func (r *Runner) IsLeader() bool {
	return r.elector.IsLeader()
}

// LeaderID returns the node ID of the current Elector.
func (r *Runner) LeaderID() string {
	return r.elector.Status().LeaderID
}

// ElectorServer returns the Elector gRPC server for registration with a
// gRPC server externally.
func (r *Runner) ElectorServer() *Server {
	return r.server
}

// WaitUntilReady blocks until the local Elector server has completed its
// bootstrap pass and can safely serve registration and cluster-state requests.
func (r *Runner) WaitUntilReady(ctx context.Context) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		if r.server.nodeMap.Ready() {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// RegisterLocalNode registers the local node directly with the in-process
// Elector server. This is used when the current Elector is the current node/itself.
func (r *Runner) RegisterLocalNode(ctx context.Context, req *proto.RegisterNodeRequest) (*proto.RegisterNodeResponse, error) {
	if err := r.WaitUntilReady(ctx); err != nil {
		return nil, err
	}
	return r.server.RegisterNode(ctx, req)
}

// GetLocalClusterState returns the cluster state directly from the
// in-process Elector server. This is used when the current Elector is self.
func (r *Runner) GetLocalClusterState(ctx context.Context) (*proto.ClusterState, error) {
	if err := r.WaitUntilReady(ctx); err != nil {
		return nil, err
	}
	return r.server.GetClusterState(ctx, &emptypb.Empty{})
}

// Stop gracefully stops the s3lect elector and health server. The elector
// resigns leadership if currently held.
func (r *Runner) Stop(ctx context.Context) {
	if err := r.elector.Stop(); err != nil {
		r.logger.Error("error stopping s3lect elector", "error", err)
	}
	if err := r.healthSrv.Stop(ctx); err != nil {
		r.logger.Error("error stopping election health server", "error", err)
	}
}

// onAcquireLeadership takes over the Elector role. term is the s3lect
// leadership term, which Nodes use to reject pushes from older Electors.
func (r *Runner) onAcquireLeadership(term uint64) error {
	if r.state.Elector() == nodestate.ElectorLeader {
		return nil
	}
	r.logger.Info("acquired elector leadership")
	if err := r.state.SetElector(nodestate.ElectorLeader); err != nil {
		r.logger.Error("failed to transition elector state to leader", "error", err)
		return err
	}
	r.state.SetClusterElector(nodestate.NodeInfo{
		NodeID:            r.nodeID,
		PeerAdvertiseAddr: r.peerAddr,
	}, term)

	ctx, cancel := context.WithCancel(context.Background())
	r.leaderCancel = cancel

	go func() {
		if err := r.server.Bootstrap(ctx); err != nil {
			r.logger.Error("elector bootstrap failed", "error", err)
			return
		}
		// Start primary election loop after bootstrap completes.
		go r.server.runPrimaryElectionLoop(ctx)
	}()
	go r.server.runHealthCheckLoop(ctx)

	return nil
}

// onLoseLeadership gives up the Elector role. It must return quickly:
// docs/deployment/operations.md relies on it returning at once, so that
// nearly all of the 8-second handover gap absorbs clock skew.
func (r *Runner) onLoseLeadership() error {
	r.logger.Info("lost elector leadership")
	if r.leaderCancel != nil {
		r.leaderCancel()
		r.leaderCancel = nil
	}
	r.server.nodeMap.Reset()
	r.server.storePreviousPrimary(nodestate.NodeInfo{})
	if err := r.state.SetElector(nodestate.ElectorFollower); err != nil {
		r.logger.Error("failed to transition elector state to follower", "error", err)
	}
	return nil
}
