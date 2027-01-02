// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/podplane/adapters/coordination"
	"github.com/podplane/s3lect/v3"

	"github.com/netsy-dev/netsy/v2/internal/proto"
)

// Election manages the s3lect lease and its HTTPS health server. It runs
// for the lifetime of the Node, including while it is a Replica.
type Election struct {
	logger       *slog.Logger
	lease        *s3lect.Elector
	healthSrv    *s3lect.HealthServer
	server       *Server
	loaded       chan struct{}
	workers      sync.WaitGroup
	mu           sync.Mutex // serializes preflight admission with shutdown
	started      bool
	stopping     bool
	yielded      bool               // yield once per outage
	leaderCancel context.CancelFunc // cancels bootstrap and deregistration loop on leadership loss
}

// NewElection connects the Primary to s3lect before the Node starts serving RPCs.
func (s *Server) NewElection(
	logger *slog.Logger,
	electionStore coordination.Store,
	serverCert *tls.Certificate,
	localStartTime int64,
) (*Election, error) {
	cfg := s.config
	caCertPEM, err := os.ReadFile(cfg.TLSCACert)
	if err != nil {
		return nil, fmt.Errorf("failed to read CA cert for s3lect peer mode: %w", err)
	}

	r := &Election{logger: logger, server: s, loaded: make(chan struct{})}

	electorCfg := &s3lect.Config{
		LockfileKey:         lockfileKey,
		ServerID:            cfg.NodeID,
		ServerAddr:          cfg.AdvertiseElection,
		ServerTokenPath:     cfg.ServerTokenPath,
		FrequentInterval:    5 * time.Second,
		InfrequentInterval:  30 * time.Second,
		StoreTimeout:        2 * time.Second,
		PeerTimeout:         3 * time.Second,
		HandoverGrace:       2 * time.Second,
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
		OnResigned: r.notifySuccessor,
	}

	lease, err := s3lect.New(s3lect.Options{
		Config: electorCfg,
		Store:  electionStore,
		Logger: logger.With("component", "s3lect"),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create s3lect lease: %w", err)
	}
	r.lease = lease

	healthSrv, err := s3lect.NewHealthServer(s3lect.HealthServerConfig{
		BindAddress: cfg.BindElection,
		Certificate: *serverCert,
		Elector:     lease,
		Logger:      logger.With("component", "s3lect-health"),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create s3lect health server: %w", err)
	}
	r.healthSrv = healthSrv

	s.localStartTime = localStartTime
	s.holdsTerm = lease.HoldsTerm
	s.onResign = r.resignAfterRecovery

	return r, nil
}

// Start begins the election health server and the s3lect election loop.
func (r *Election) Start(ctx context.Context) error {
	if err := r.healthSrv.Start(ctx); err != nil {
		return fmt.Errorf("failed to start election health server: %w", err)
	}
	r.logger.Info("election health server started")

	if err := r.lease.Start(ctx); err != nil {
		return fmt.Errorf("failed to start s3lect lease: %w", err)
	}
	r.logger.Info("s3lect lease started")
	return nil
}

// WaitForFirstElection blocks until an election cycle shows who the
// Primary is: this node, or another node. s3lect runs OnAcquireLeadership
// before it completes a cycle, so when this node is the leader its lease
// state is already PrimaryStarting.
//
// After a restart without a server token, the lockfile can still name this
// node even though it isn't the leader. That record belongs to the node's
// previous process, so keep waiting until it times out and a real Primary
// emerges.
func (r *Election) WaitForFirstElection(ctx context.Context) (s3lect.LeadershipStatus, error) {
	return waitForHolder(ctx, r.lease, r.server.config.NodeID)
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

// IsLeader reports whether this node is currently the Primary.
func (r *Election) IsLeader() bool {
	return r.lease.IsLeader()
}

// WaitUntilReady waits for the local Primary to load its node map.
// Returning Nodes can then register, even before the Primary accepts writes.
func (r *Election) WaitUntilReady(ctx context.Context) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		if !r.IsLeader() {
			return fmt.Errorf("lost leadership during bootstrap")
		}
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

// RegisterLocalNode lets the Primary register itself without a network call.
func (r *Election) RegisterLocalNode(ctx context.Context, req *proto.RegisterNodeRequest) (*proto.RegisterNodeResponse, error) {
	if err := r.WaitUntilReady(ctx); err != nil {
		return nil, err
	}
	return r.server.RegisterNode(ctx, req)
}

// Stop gracefully stops the s3lect lease and health server. The lease
// resigns leadership if currently held.
func (r *Election) Stop(ctx context.Context) {
	if err := r.lease.Stop(); err != nil {
		r.logger.Error("error stopping s3lect lease", "error", err)
	}
	if err := r.healthSrv.Stop(ctx); err != nil {
		r.logger.Error("error stopping election health server", "error", err)
	}
}
