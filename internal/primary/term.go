// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/netsy-dev/netsy/v2/internal/nodestate"
)

var errWriteLeaseExpired = errors.New("primary write lease expired")

// writeLease checks the Primary's lease before each transaction and upload
// attempt, including retries. The check is local and makes no storage requests.
type writeLease struct {
	term atomic.Pointer[writeTerm]
}

// writeTerm ties a Primary's workers to the lease for one term.
type writeTerm struct {
	ctx        context.Context
	cancel     context.CancelFunc
	holdsLease func() bool
}

// bind installs the current term and returns the context for its workers.
func (l *writeLease) bind(parent context.Context, holdsLease func() bool) context.Context {
	ctx, cancel := context.WithCancel(parent)
	l.term.Store(&writeTerm{ctx: ctx, cancel: cancel, holdsLease: holdsLease})
	return ctx
}

// check rejects writes outside a valid term and cancels workers on lease loss.
func (l *writeLease) check() error {
	t := l.term.Load()
	if t == nil || t.ctx.Err() != nil {
		return errWriteLeaseExpired
	}
	if !t.holdsLease() || t.ctx.Err() != nil {
		t.cancel()
		return errWriteLeaseExpired
	}
	return nil
}

// startTerm starts the Primary's background workers after the Revision audit.
// The Primary stays in Starting until preflight succeeds.
func (s *Server) startTerm(parent context.Context, holdsLease func() bool) {
	s.svcMu.Lock()
	defer s.svcMu.Unlock()

	if s.writeLease.term.Load() != nil || s.state.Primary() != nodestate.PrimaryStarting {
		return
	}
	if parent.Err() != nil || holdsLease == nil || !holdsLease() {
		return
	}

	term := s.state.ClusterState().PrimaryTerm
	ctx := s.writeLease.bind(parent, func() bool {
		return holdsLease() && s.state.ClusterState().PrimaryTerm == term
	})

	// Another Primary may have left chunks behind while this node was a
	// Replica, so the next cleanup run starts with a full listing.
	if s.cleaner != nil {
		s.cleaner.ResetSweep()
	}

	s.workers.Go(func() { s.RunDegradationLoop(ctx) })
	s.workers.Go(func() { s.chunkBuffer.Run(ctx) })
	s.workers.Go(func() { s.RunCompactionScheduler(ctx) })
	s.workers.Go(func() { s.runPreflight(ctx) })
	s.logger.Info("primary services started")
}

// stopTerm stops new writes, waits for in-flight writes and workers to finish,
// then closes the Follow streams and clears the Replica tracker.
func (s *Server) stopTerm() {
	s.svcMu.Lock()
	defer s.svcMu.Unlock()

	term := s.writeLease.term.Load()
	if term == nil {
		return
	}

	term.cancel()
	s.leaderTxnGate <- struct{}{}
	<-s.leaderTxnGate
	s.workers.Wait()
	s.resetFollowStreams()
	s.replicas.Reset()
	s.writeLease.term.Store(nil)
	s.logger.Info("primary services stopped")
}

// CheckWriteLease returns an error once this node may no longer write to
// object storage. See writeLease.
func (s *Server) CheckWriteLease() error {
	return s.writeLease.check()
}
