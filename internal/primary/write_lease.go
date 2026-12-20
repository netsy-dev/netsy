// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/netsy-dev/netsy/v2/internal/discovery"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/storage"
)

var errWriteLeaseExpired = errors.New("primary write lease expired")

// writeLease gates new transactions and each upload attempt, including retries.
// The renewal goroutine owns the ETag. Writers only need its local deadline.
type writeLease struct {
	mu        sync.Mutex
	expiresAt time.Time
}

// setDeadline publishes a successful PUT's deadline, or zero on lease loss.
func (l *writeLease) setDeadline(deadline time.Time) {
	l.mu.Lock()
	l.expiresAt = deadline
	l.mu.Unlock()
}

// check returns errWriteLeaseExpired once the lease has run out.
func (l *writeLease) check() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !time.Now().Before(l.expiresAt) {
		return errWriteLeaseExpired
	}
	return nil
}

// acquireLease consumes exactly one nomination. Confirm it with the Elector
// after the conditional PUT: a handover during acquisition must not give
// a stale nominee permission to start preflight. Later Elector changes
// leave an established Primary's lease alone.
func (s *Server) acquireLease(ctx context.Context, cs nodestate.ClusterState) (discovery.PrimaryLease, error) {
	l, err := discovery.ReadPrimaryLease(ctx, s.storageClient)
	if err != nil {
		return l, err
	}
	if l.NodeID != s.config.NodeID || l.PrimaryTerm != cs.PrimaryTerm || l.ElectorTerm != cs.ElectorTerm || !l.LastUpdated.IsZero() {
		return l, errors.New("no matching primary nomination")
	}
	l.LastUpdated = time.Now()
	if err := l.Store(ctx, s.storageClient); err != nil {
		return l, fmt.Errorf("claim primary lease: %w", err)
	}
	if err := s.confirmNomination(ctx, cs); err != nil {
		if releaseErr := l.Release(ctx, s.storageClient); releaseErr != nil {
			s.logger.Warn("failed to release unconfirmed primary lease", "error", releaseErr)
		}
		return l, err
	}
	return l, nil
}

// confirmNomination checks that the Elector still names this Primary in the same terms.
func (s *Server) confirmNomination(ctx context.Context, cs nodestate.ClusterState) error {
	client := s.peerClients.ElectorClient()
	if client == nil {
		return errors.New("no elector connection to confirm primary nomination")
	}
	rpcCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	current, err := client.GetClusterState(rpcCtx, &emptypb.Empty{})
	if err != nil {
		return fmt.Errorf("confirm primary nomination: %w", err)
	}
	if current.GetElector().GetNodeId() != cs.Elector.NodeID || current.GetElectorTerm() != cs.ElectorTerm ||
		current.GetPrimary().GetNodeId() != s.config.NodeID || current.GetPrimaryTerm() != cs.PrimaryTerm {
		return errors.New("primary nomination changed during lease acquisition")
	}
	return nil
}

// runLease starts preflight only after acquisition and renews without reads.
// A late response must never revive an expired lease, even if the PUT won.
func (s *Server) runLease(ctx context.Context, cs nodestate.ClusterState) error {
	claimCtx, cancel := context.WithTimeout(ctx, discovery.PrimaryTTL)
	l, err := s.acquireLease(claimCtx, cs)
	cancel()
	if err != nil {
		return err
	}
	deadline := l.LastUpdated.Add(discovery.PrimaryTTL)
	if ctx.Err() != nil || !time.Now().Before(deadline) {
		return errWriteLeaseExpired
	}
	s.writeLease.setDeadline(deadline)
	defer s.writeLease.setDeadline(time.Time{})
	s.logger.Info("primary lease acquired", "primary_term", l.PrimaryTerm, "elector_term", l.ElectorTerm)
	go s.runPreflight(ctx)
	const interval = 5 * time.Second
	delay := interval
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case release := <-s.releaseLease:
			s.writeLease.setDeadline(time.Time{})
			return l.Release(release, s.storageClient)
		case <-time.After(min(delay, time.Until(deadline))):
		}
		if !time.Now().Before(deadline) {
			return errWriteLeaseExpired
		}
		putCtx, cancel := context.WithDeadline(ctx, deadline)
		l.LastUpdated = time.Now()
		err := l.Store(putCtx, s.storageClient)
		cancel()
		if errors.Is(err, storage.ErrPrecondition) || !time.Now().Before(deadline) {
			return errWriteLeaseExpired
		}
		if err != nil {
			s.logger.Warn("primary lease renewal failed", "error", err)
			delay = time.Second
			continue
		}
		deadline = l.LastUpdated.Add(discovery.PrimaryTTL)
		s.writeLease.setDeadline(deadline)
		delay = interval
	}
}
