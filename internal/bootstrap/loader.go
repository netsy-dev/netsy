// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/netsy-dev/netsy/v2/internal/config"
	"github.com/netsy-dev/netsy/v2/internal/datastore"
	"github.com/netsy-dev/netsy/v2/internal/discovery"
	"github.com/netsy-dev/netsy/v2/internal/elector"
	"github.com/netsy-dev/netsy/v2/internal/localdb"
	"github.com/netsy-dev/netsy/v2/internal/metrics"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/peerclient"
	"github.com/netsy-dev/netsy/v2/internal/proto"
	"github.com/netsy-dev/netsy/v2/internal/replication"
	"github.com/netsy-dev/netsy/v2/internal/storage"
	"github.com/netsy-dev/netsy/v2/internal/watch"
)

// Result captures bootstrap metadata that later startup stages can reuse
// without repeating discovery work.
type Result struct {
	LatestSnapshotInfo *datastore.LatestSnapshotInfo
}

// Follower is the subset of replication follower behaviour required during bootstrap.
type Follower interface {
	RequireInitialSync()
	Start(parent context.Context) error
	Stop()
}

// Run executes the node loading and backfill sequence, including node
// registration, initial cluster-state discovery, optional Primary follow
// stream establishment, object-storage replay, and final integrity checks.
// On success it transitions the node from Loading to Healthy and returns
// bootstrap metadata for later startup stages.
func Run(
	ctx context.Context,
	logger *slog.Logger,
	cfg *config.Config,
	state *nodestate.State,
	db localdb.Database,
	store storage.ObjectStorage,
	peers *peerclient.Manager,
	election *elector.Runner,
	follower Follower,
	watches *watch.Manager,
	metrics *Metrics,
	storageMetrics *metrics.ObjectStorageMetrics,
) (*Result, error) {
	var err error

	logger.Info("loading_stage_started", "stage", "registration")

	// ensure node registration file exists in object storage
	err = discovery.WriteNodeRegistration(ctx, store, discovery.NodeRegistration{
		NodeID:                 cfg.NodeID,
		ClientAdvertiseAddress: cfg.AdvertiseClient,
		PeerAdvertiseAddress:   cfg.AdvertisePeer,
	})
	if err != nil {
		return nil, fmt.Errorf("write node registration: %w", err)
	}

	// register with Elector (or self, if Elector)
	registerReq := &proto.RegisterNodeRequest{
		NodeId:                 cfg.NodeID,
		ClientAdvertiseAddress: cfg.AdvertiseClient,
		PeerAdvertiseAddress:   cfg.AdvertisePeer,
	}
	var registerResp *proto.RegisterNodeResponse
	regStart := time.Now()
	if election.IsLeader() {
		registerResp, err = election.RegisterLocalNode(ctx, registerReq)
		if err != nil {
			if metrics != nil {
				metrics.RegistrationDuration.WithLabelValues("error").Observe(time.Since(regStart).Seconds())
			}
			return nil, fmt.Errorf("register with local elector: %w", err)
		}
	} else {
		const maxRegistrationAttempts = 3
		backoff := 500 * time.Millisecond
		for attempt := 1; ; attempt++ {
			client := peers.ElectorClient()
			if client == nil {
				if attempt >= maxRegistrationAttempts {
					return nil, fmt.Errorf("elector client is not connected")
				}
			} else {
				registerResp, err = client.RegisterNode(ctx, registerReq)
				if err == nil {
					break
				}
				if attempt >= maxRegistrationAttempts {
					if metrics != nil {
						metrics.RegistrationDuration.WithLabelValues("error").Observe(time.Since(regStart).Seconds())
					}
					return nil, fmt.Errorf("register with elector: %w", err)
				}
			}
			logger.Info("elector not ready, retrying registration",
				"attempt", attempt,
				"backoff", backoff,
				"error", err,
			)
			select {
			case <-ctx.Done():
				return nil, fmt.Errorf("register with elector: %w", ctx.Err())
			case <-time.After(backoff):
			}
			if backoff < 5*time.Second {
				backoff *= 2
			}
		}
	}
	if metrics != nil {
		metrics.RegistrationDuration.WithLabelValues("success").Observe(time.Since(regStart).Seconds())
		metrics.LoadingStageDuration.WithLabelValues("registration", "success").Observe(time.Since(regStart).Seconds())
	}
	logger.Info("node_registered",
		"target_node_id", cfg.NodeID,
		"member_id", registerResp.GetMemberId(),
		"trigger", "startup",
		"duration_ms", time.Since(regStart).Milliseconds(),
	)
	logger.Info("loading_stage_completed", "stage", "registration", "result", "success", "duration_ms", time.Since(regStart).Milliseconds())

	// update member id from registration response into node state
	err = state.SetMemberID(registerResp.GetMemberId())
	if err != nil {
		return nil, fmt.Errorf("cache local member_id: %w", err)
	}

	// sync cluster state info into node state
	clusterState := registerResp.GetClusterState()
	if clusterState == nil || clusterState.GetElector() == nil {
		if election.IsLeader() {
			clusterState, err = election.GetLocalClusterState(ctx)
			if err != nil {
				return nil, fmt.Errorf("get local cluster state: %w", err)
			}
		} else {
			client := peers.ElectorClient()
			if client == nil {
				return nil, fmt.Errorf("elector client is not connected")
			}
			clusterState, err = client.GetClusterState(ctx, &emptypb.Empty{})
			if err != nil {
				return nil, fmt.Errorf("get cluster state from elector: %w", err)
			}
		}
	}
	peers.ApplyClusterState(ctx, nodestate.ClusterStateFromProto(clusterState))

	// get latest snapshot
	latestSnapshotInfo, err := datastore.GetLatestSnapshot(ctx, store)
	if err != nil {
		return nil, fmt.Errorf("get latest snapshot: %w", err)
	}

	// backfill local db
	backfillStart := time.Now()
	logger.Info("loading_stage_started", "stage", "backfill")
	if err := backfill(ctx, logger, cfg.NodeID, state, follower, watches, db, store, latestSnapshotInfo, storageMetrics); err != nil {
		return nil, err
	}

	if metrics != nil {
		metrics.LoadingStageDuration.WithLabelValues("backfill", "success").Observe(time.Since(backfillStart).Seconds())
	}
	logger.Info("loading_stage_completed", "stage", "backfill", "result", "success", "duration_ms", time.Since(backfillStart).Milliseconds())

	if err := state.SetHealth(nodestate.HealthHealthy); err != nil {
		return nil, fmt.Errorf("transition to healthy: %w", err)
	}

	return &Result{LatestSnapshotInfo: latestSnapshotInfo}, nil
}

// seedCompactionFromLocalDB restores the persisted compaction revision, or
// derives and persists it from contiguous compacted records when the durable
// table is still empty.
func seedCompactionFromLocalDB(state *nodestate.State, db localdb.Database) error {
	current, err := db.LatestCompactionRevision()
	if err != nil {
		return fmt.Errorf("read local compaction revision: %w", err)
	}
	if current > 0 {
		state.SetCompaction(current)
		return nil
	}

	derived, err := db.DeriveCompactionRevision()
	if err != nil {
		return fmt.Errorf("derive local compaction revision: %w", err)
	}
	if err := db.PersistCompactionRevision(derived); err != nil {
		return err
	}
	state.SetCompaction(derived)
	return nil
}

// backfill restores durable records before following the Primary for newer writes.
func backfill(ctx context.Context, logger *slog.Logger, nodeID string, state *nodestate.State, follower Follower, watches *watch.Manager, db localdb.Database, store storage.ObjectStorage, snapshot *datastore.LatestSnapshotInfo, m *metrics.ObjectStorageMetrics) error {
	confirmed, err := restoreDurable(ctx, logger, db, store, snapshot, m)
	if err != nil {
		return fmt.Errorf("restore durable records: %w", err)
	}
	state.SetCommitted(confirmed)
	watches.DeliverCommitted(confirmed)

	if primary := state.ClusterState().Primary.NodeID; primary != "" && primary != nodeID {
		follower.RequireInitialSync()
		err := follower.Start(ctx)
		if err == nil {
			return nil
		}
		if !errors.Is(err, replication.ErrNoRemotePrimary) {
			return fmt.Errorf("establish follow stream: %w", err)
		}
	}
	follower.Stop()
	return seedCompactionFromLocalDB(state, db)
}
