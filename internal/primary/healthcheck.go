// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"time"

	"github.com/netsy-dev/netsy/v2/internal/nodestate"
)

const healthCheckInterval = 500 * time.Millisecond

// runHealthCheckLoop periodically checks for missed Heartbeats and
// deregisters Replicas that stay Degraded past the deregistration timeout.
func (s *Server) runHealthCheckLoop(ctx context.Context) {
	if s.degradationWindow == 0 {
		s.logger.Warn("degradation window is 0, health checking disabled")
		return
	}

	ticker := time.NewTicker(healthCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.checkNodeHealth(ctx)
		}
	}
}

// checkNodeHealth marks Nodes Degraded after missed Heartbeats. Only an
// Active Primary can remove them, so the audit sees the original membership.
func (s *Server) checkNodeHealth(ctx context.Context) {
	if !s.nodeMap.Ready() || s.requireLeader() != nil {
		return
	}

	degraded, expired := s.nodeMap.checkHealth(s.config.NodeID, s.state.Health(), s.degradationWindow, s.config.Membership.DeregistrationTimeout.Duration)
	for _, nodeID := range degraded {
		s.logger.Warn("marking node degraded due to missed heartbeats",
			"node_id", nodeID,
			"deadline", s.degradationWindow,
		)
	}

	for _, entry := range expired {
		if s.state.Primary() != nodestate.PrimaryActive {
			break
		}
		nodeID := entry.NodeID
		if err := s.removeReplica(ctx, entry); err != nil {
			s.logger.Warn("failed to remove replica", "node_id", nodeID, "error", err)
			continue
		}
		s.logger.Info("node_deregistered",
			"target_node_id", nodeID,
			"member_id", entry.MemberID,
			"trigger", "auto",
			"reason", "timeout",
		)
		if s.metrics != nil {
			s.metrics.AutoDeregistrations.Inc()
		}
	}

	// Update node health gauges after all mutations.
	if s.metrics != nil {
		var registered, healthy, degraded int
		s.nodeMap.ForEach(func(entry nodeEntry) {
			registered++
			switch entry.HealthState {
			case nodestate.HealthHealthy:
				healthy++
			case nodestate.HealthDegraded:
				degraded++
			}
		})
		s.metrics.RegisteredNodes.Set(float64(registered))
		s.metrics.HealthyNodes.Set(float64(healthy))
		s.metrics.DegradedNodes.Set(float64(degraded))
	}
}
