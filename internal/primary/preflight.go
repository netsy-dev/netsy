// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/netsy-dev/netsy/v2/internal/datastore"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	pb "github.com/netsy-dev/netsy/v2/internal/proto"
)

// runPreflight retries Primary preflight until it succeeds or the node is no
// longer eligible to continue in the Starting state.
func (s *Server) runPreflight(ctx context.Context) {
	for ctx.Err() == nil && s.state.Primary() == nodestate.PrimaryStarting {
		s.logger.Info("primary_preflight_stage_started", "stage", "preflight")
		stageStart := time.Now()
		// Drain must wait for any in-flight reconciliation writes before resigning.
		select {
		case s.leaderTxnGate <- struct{}{}:
		case <-ctx.Done():
			return
		}
		err := s.runPreflightPass(ctx)
		if err == nil {
			err = s.checkPreflight(ctx)
		}
		if err == nil {
			// The new term has audited membership and reconciled storage.
			s.quorumBlocked = false
			s.syncRevision = 0
			s.lastWritePath = ""
			err = s.state.SetPrimary(nodestate.PrimaryActive)
		}
		<-s.leaderTxnGate
		switch {
		case err == nil:
			if s.metrics != nil {
				s.metrics.PreflightStageDur.WithLabelValues("preflight", "success").Observe(time.Since(stageStart).Seconds())
			}
			s.logger.Info("primary_preflight_stage_completed", "stage", "preflight", "result", "success", "duration_ms", time.Since(stageStart).Milliseconds())
			if s.CheckWriteLease() == nil && s.state.Primary() == nodestate.PrimaryActive {
				s.pushClusterState(ctx)
			}
			return
		case errors.Is(err, context.Canceled), errors.Is(err, errPreflightStopped), errors.Is(err, errWriteLeaseExpired):
			return
		default:
			if s.metrics != nil {
				s.metrics.PreflightStageDur.WithLabelValues("preflight", "error").Observe(time.Since(stageStart).Seconds())
			}
			s.logger.Warn("primary_preflight_stage_completed",
				"stage", "preflight",
				"result", "error",
				"error", err,
				"duration_ms", time.Since(stageStart).Milliseconds(),
				"retry_delay", preflightRetryDelay,
			)
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(preflightRetryDelay):
		}
	}
}

// checkPreflight stops reconciliation on cancellation, drain or lease loss.
func (s *Server) checkPreflight(ctx context.Context) error {
	if ctx.Err() != nil || s.state.Primary() != nodestate.PrimaryStarting {
		return errPreflightStopped
	}
	return s.CheckWriteLease()
}

// runPreflightPass performs one complete Primary preflight pass from durable
// object-storage reconciliation through committed revision activation.
func (s *Server) runPreflightPass(ctx context.Context) error {
	// Even an empty database needs a lease before accepting its first write.
	if err := s.checkPreflight(ctx); err != nil {
		return err
	}
	s.logger.Info("primary preflight started")

	latestLocalRevision, err := s.db.LatestRevision()
	if err != nil {
		return fmt.Errorf("read latest local revision before primary preflight: %w", err)
	}

	latestSnapshotInfo, err := datastore.GetLatestSnapshot(ctx, s.storageClient)
	if err != nil {
		return fmt.Errorf("get latest snapshot during primary preflight: %w", err)
	}
	durableRevision := int64(0)
	trusted := s.state.Committed()
	err = datastore.ReplayDurable(ctx, s.logger, s.storageClient, latestSnapshotInfo, s.storageMetrics, func(record *pb.Record) error {
		if err := s.checkPreflight(ctx); err != nil {
			return err
		}
		// A later synchronous write can land before an earlier buffered batch.
		for rev := durableRevision + 1; rev < record.Revision; rev++ {
			local, err := s.db.FindRecordByRev(rev)
			if err != nil {
				return err
			}
			if err := s.writeRecordIfMissing(ctx, local); err != nil {
				return err
			}
		}
		durableRevision = max(durableRevision, record.Revision)
		if record.Revision > trusted {
			_, err := s.db.ReplicateTentativeRecord(record, trusted)
			return err
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("reconcile durable records: %w", err)
	}
	if err := s.db.VerifyIntegrity(); err != nil {
		return fmt.Errorf("verify preflight records: %w", err)
	}

	if s.metrics != nil {
		s.metrics.ObjectStorageRevision.Set(float64(durableRevision))
	}

	// Insert an initial record at revision 1 if cluster is empty so the
	// committed revision starts at 1 for parity with etcd. The records-replay
	// loop below uploads it as a normal chunk.
	if durableRevision == 0 && latestLocalRevision == 0 {
		if err := s.checkPreflight(ctx); err != nil {
			return err
		}
		initial := &pb.Record{
			Revision: 1,
			Key:      []byte(initialRecordKey),
			Created:  true,
			Value:    []byte{},
			LeaderId: s.config.NodeID,
		}
		if _, err := s.db.InsertRecord(initial, nil); err != nil {
			return fmt.Errorf("insert initial record: %w", err)
		}
		s.logger.Info("initialized cluster", "key", initialRecordKey, "revision", initial.Revision)
	}

	records, err := s.db.FindRecordsAfterRevision(durableRevision)
	if err != nil {
		return fmt.Errorf("list local records above durable revision %d: %w", durableRevision, err)
	}

	for _, record := range records {
		if err := s.checkPreflight(ctx); err != nil {
			return err
		}

		if err := s.writeRecordIfMissing(ctx, record); err != nil {
			return err
		}
		s.BroadcastRecord(record)
	}

	currentCompactionRevision, err := s.db.LatestCompactionRevision()
	if err != nil {
		return fmt.Errorf("read compaction revision during primary preflight: %w", err)
	}
	if currentCompactionRevision == 0 {
		currentCompactionRevision, err = s.db.DeriveCompactionRevision()
		if err != nil {
			return fmt.Errorf("derive compaction revision during primary preflight: %w", err)
		}
		if err := s.checkPreflight(ctx); err != nil {
			return err
		}
		if err := s.db.PersistCompactionRevision(currentCompactionRevision); err != nil {
			return fmt.Errorf("persist compaction revision during primary preflight: %w", err)
		}
	}

	latestRevision, err := s.db.LatestRevision()
	if err != nil {
		return fmt.Errorf("read latest revision after preflight sync: %w", err)
	}

	// Reconciliation can outlast the lease that started this pass.
	if err := s.checkPreflight(ctx); err != nil {
		return err
	}

	// Every local record is now in object storage, either from before this
	// pass or from the replay above.
	s.chunkBuffer.noteWritten(latestRevision)

	s.state.SetCompaction(currentCompactionRevision)
	s.state.SetCommitted(latestRevision)
	if s.watchManager != nil {
		s.watchManager.DeliverCommitted(latestRevision)
	}
	s.nextRevisionID.Store(latestRevision + 1)
	s.BroadcastCommit(latestRevision)

	s.logger.Info("primary preflight completed",
		"durable_revision", durableRevision,
		"committed_revision", latestRevision,
	)

	return nil
}
