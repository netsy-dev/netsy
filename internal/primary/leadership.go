// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/netsy-dev/netsy/v2/internal/discovery"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
)

// Loaded lets the Revision audit begin once the Node has loaded its data
// and started the Peer API.
func (r *Election) Loaded() { close(r.loaded) }

// Wake asks s3lect to check the lease immediately after a handover notice.
// The Node must still win the election.
func (r *Election) Wake() { r.lease.Wake() }

// onAcquireLeadership marks the Primary as Starting and runs recovery in a
// separate goroutine so s3lect can renew the lease while waiting for quorum.
func (r *Election) onAcquireLeadership(term uint64) error {
	if term == 0 {
		return fmt.Errorf("primary leadership requires s3lect terms")
	}
	s := r.server
	previous := s.state.ClusterState()
	s.previousPrimary = previous.Primary.NodeID
	s.unknownPredecessor = previous.PrimaryState != nodestate.PrimaryActive
	if previous.PrimaryState == nodestate.PrimaryActive {
		r.yielded = false
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.leaderCancel = cancel
	cs := nodestate.ClusterState{
		Primary:      nodestate.NodeInfo{NodeID: s.config.NodeID, MemberID: s.state.MemberID(), PeerAdvertiseAddr: s.config.AdvertisePeer},
		PrimaryTerm:  term,
		PrimaryState: nodestate.PrimaryStarting,
	}
	if !s.peerClients.ApplyClusterState(ctx, cs) {
		cancel()
		return fmt.Errorf("superseded primary term %d", term)
	}
	r.workers.Go(func() { r.recoverPrimary(ctx, term) })
	return nil
}

// recoverPrimary loads the registered Nodes and compares their Revisions.
// If another Node is a better candidate, the Primary hands over the lease
// instead of starting preflight.
func (r *Election) recoverPrimary(ctx context.Context, term uint64) {
	s := r.server
	reg := discovery.NodeRegistration{
		NodeID:                 s.config.NodeID,
		ClientAdvertiseAddress: s.config.AdvertiseClient,
		PeerAdvertiseAddress:   s.config.AdvertisePeer,
	}
	if err := s.bootstrap(ctx, reg); err != nil {
		r.logger.Error("primary bootstrap failed", "error", err)
		r.lease.Resign()
		return
	}
	select {
	case <-ctx.Done():
		return
	case <-r.loaded:
	}
	// A Replica can have degraded solely because the previous Primary
	// disappeared. It has no remote Follow stream to catch up on now.
	if s.state.Health() == nodestate.HealthDegraded {
		if err := s.state.SetHealth(nodestate.HealthHealthy); err != nil {
			r.logger.Warn("failed to recover local health", "error", err)
		}
	}
	r.workers.Go(func() { s.runHealthCheckLoop(ctx) })
	s.pushClusterState(ctx)
	start := time.Now()
	log := r.logger.With("role", "primary", "primary_term", term)
	log.Info("election_started", "registered_nodes", s.nodeMap.Count())
	for ctx.Err() == nil && r.lease.HoldsTerm(term) {
		winner, err := s.electPrimaryOnce(ctx)
		if err == nil {
			if ctx.Err() != nil || !r.lease.HoldsTerm(term) {
				return
			}
			log.Info("election_completed", "elected_node_id", winner.NodeID, "duration_ms", time.Since(start).Milliseconds())
			s.metrics.PrimaryElections.WithLabelValues("success").Inc()
			s.metrics.PrimaryElectionDuration.WithLabelValues("success").Observe(time.Since(start).Seconds())
			if winner.NodeID != s.config.NodeID {
				r.lease.ResignTo(winner.NodeID)
				return
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			if !r.stopping && r.lease.HoldsTerm(term) {
				r.started = true
				s.startTerm(ctx, func() bool { return r.lease.HoldsTerm(term) })
			}
			return
		}
		s.metrics.PrimaryElections.WithLabelValues("failure").Inc()
		s.metrics.PrimaryElectionFailures.WithLabelValues("audit").Inc()
		log.Warn("election_failed", "reason", "audit", "error", err, "duration_ms", time.Since(start).Milliseconds())
		if *s.config.Replication.Quorum == -1 && !r.yielded && time.Since(start) >= 15*time.Second {
			// Give a reachable majority a chance to acquire.
			r.yielded = true
			r.lease.Resign()
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(electionRetryInterval):
		}
	}
}

// resignAfterRecovery marks the resignation as intentional so onLoseLeadership
// waits for the recovery worker instead of treating it as a lease loss.
func (r *Election) resignAfterRecovery() {
	r.mu.Lock()
	r.started = false
	r.mu.Unlock()
	r.lease.Resign()
}

// onLoseLeadership stops the Primary's workers and clears the node map.
// If the lease expired unexpectedly while serving writes, exit without
// flushing: another Primary may already be writing to object storage.
func (r *Election) onLoseLeadership() error {
	if r.leaderCancel != nil {
		r.leaderCancel()
	}
	r.mu.Lock()
	started := r.started
	r.mu.Unlock()
	if started {
		r.logger.Error("primary lease lost, exiting without flushing")
		os.Exit(1)
	}
	r.workers.Wait()
	s := r.server
	s.stopTerm()
	s.nodeMap.Reset()
	if state := s.state.Primary(); state == nodestate.PrimaryStarting || state == nodestate.PrimaryDraining {
		return s.state.SetPrimary(nodestate.PrimaryReplica)
	}
	return nil
}

// Drain prevents the Node from starting new Primary workers during shutdown.
// An Active Primary must flush all buffered writes before deleting its registration.
func (r *Election) Drain(ctx context.Context) error {
	r.mu.Lock()
	r.stopping = true
	started := r.started
	r.mu.Unlock()
	if !started {
		return nil
	}
	s := r.server
	active := s.state.Primary() == nodestate.PrimaryActive
	if err := s.GracefulDrain(ctx); err != nil {
		return err
	}
	if active {
		if err := s.CheckWriteLease(); err != nil {
			return err
		}
		entry, ok := s.nodeMap.Get(s.config.NodeID)
		if !ok {
			return fmt.Errorf("missing primary registration for %s", s.config.NodeID)
		}
		if err := discovery.DeleteNodeRegistration(ctx, s.storageClient, s.config.NodeID, entry.RegistrationVersion); err != nil {
			return err
		}
	}
	s.stopTerm()
	r.mu.Lock()
	r.started = false
	r.mu.Unlock()
	return nil
}

// Handover resigns and gives the newest Healthy Replica with all committed
// Records a head start. The next Primary still runs the Revision audit.
func (r *Election) Handover() {
	var best nodeEntry
	for _, e := range r.server.nodeMap.All() {
		if e.NodeID != r.server.config.NodeID && e.HealthState == nodestate.HealthHealthy && e.PrimaryState == nodestate.PrimaryReplica &&
			e.LatestRevision >= r.server.state.Committed() && (best.NodeID == "" || e.StartTime > best.StartTime) {
			best = e
		}
	}
	r.lease.ResignTo(best.NodeID)
}

// notifySuccessor asks the preferred Node to check the lease immediately.
func (r *Election) notifySuccessor(id string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	reg, err := discovery.ReadNodeRegistration(ctx, r.server.storageClient, id)
	if err == nil {
		err = r.server.peerClients.SendHandoverNotice(ctx, reg.PeerAdvertiseAddress)
	}
	if err != nil {
		r.logger.Warn("successor notification failed", "node_id", id, "error", err)
	}
}
