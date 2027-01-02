// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"log/slog"
	"sync"
	"time"

	"github.com/podplane/adapters/storage"

	"github.com/netsy-dev/netsy/v2/internal/nodestate"
)

// nodeEntry represents a registered node in the Primary's node map.
type nodeEntry struct {
	NodeID                 string
	RegistrationVersion    storage.Version
	MemberID               uint64
	ClientAdvertiseAddress string
	PeerAdvertiseAddress   string
	LastHeartbeat          time.Time
	DegradedAt             time.Time
	HealthState            nodestate.HealthState
	PrimaryState           nodestate.PrimaryState
	LatestRevision         int64
	StartTime              int64
}

// nodeMap is the Primary's authoritative in-memory map of registered nodes.
type nodeMap struct {
	mu     sync.RWMutex
	logger *slog.Logger
	nodes  map[string]*nodeEntry
	ready  bool
}

// newNodeMap creates a new empty nodeMap.
func newNodeMap(logger *slog.Logger) *nodeMap {
	return &nodeMap{
		logger: logger,
		nodes:  make(map[string]*nodeEntry),
	}
}

// Add adds or updates a node entry in the map.
func (m *nodeMap) Add(entry nodeEntry) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.nodes[entry.NodeID] = &entry
	m.logger.Info("node added to map",
		"node_id", entry.NodeID,
		"member_id", entry.MemberID,
	)
}

// Remove removes a node entry from the map.
func (m *nodeMap) Remove(nodeID string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.nodes, nodeID)
	m.logger.Info("node removed from map", "node_id", nodeID)
}

// Get returns a copy of a node entry. The second return value indicates
// whether the node was found.
func (m *nodeMap) Get(nodeID string) (entry nodeEntry, ok bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	e, ok := m.nodes[nodeID]
	if !ok {
		return nodeEntry{}, false
	}
	return *e, true
}

// All returns copies of all node entries.
func (m *nodeMap) All() []nodeEntry {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entries := make([]nodeEntry, 0, len(m.nodes))
	for _, e := range m.nodes {
		entries = append(entries, *e)
	}
	return entries
}

// ForEach passes a copy of each entry to fn under a read lock.
// Wait until ForEach returns before changing the map.
func (m *nodeMap) ForEach(fn func(nodeEntry)) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	for _, e := range m.nodes {
		fn(*e)
	}
}

// Ready reports whether the bootstrap load has completed.
func (m *nodeMap) Ready() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.ready
}

// SetReady marks the node map as ready after bootstrap completes.
func (m *nodeMap) SetReady() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ready = true
}

// Reset clears all nodes and marks the map as not ready. This is called
// when the node loses Primary leadership.
func (m *nodeMap) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.nodes = make(map[string]*nodeEntry)
	m.ready = false
	m.logger.Info("node map reset")
}

// UpdateHeartbeat updates a node's heartbeat timestamp and state fields.
// It returns false if the node is not registered.
func (m *nodeMap) UpdateHeartbeat(nodeID string, t time.Time, health nodestate.HealthState, primary nodestate.PrimaryState, latestRevision int64, startTime int64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	e, ok := m.nodes[nodeID]
	if !ok {
		return false
	}
	e.LastHeartbeat = t
	e.setHealth(health, t)
	e.PrimaryState = primary
	e.LatestRevision = latestRevision
	e.StartTime = startTime
	return true
}

// Count returns the number of registered nodes.
func (m *nodeMap) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.nodes)
}

// setHealth records when the Node first became Degraded. Further Degraded
// Heartbeats don't restart the deregistration timer. Recovery clears it.
func (e *nodeEntry) setHealth(health nodestate.HealthState, now time.Time) {
	e.HealthState = health
	if health != nodestate.HealthDegraded {
		e.DegradedAt = time.Time{}
	} else if e.DegradedAt.IsZero() {
		e.DegradedAt = now
	}
}

// checkHealth marks Nodes that missed Heartbeats as Degraded and returns
// those whose deregistration timeout has elapsed. It holds the same lock as
// UpdateHeartbeat so a fresh Heartbeat can't be lost during the check.
func (m *nodeMap) checkHealth(localID string, localHealth nodestate.HealthState, deadline, timeout time.Duration) (degraded []string, expired []nodeEntry) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	for id, e := range m.nodes {
		switch {
		case id == localID:
			e.setHealth(localHealth, now)
		case e.HealthState == nodestate.HealthDegraded:
			if timeout > 0 && !e.DegradedAt.IsZero() && now.Sub(e.DegradedAt) >= timeout {
				expired = append(expired, *e)
			}
		case now.Sub(e.LastHeartbeat) >= deadline:
			e.setHealth(nodestate.HealthDegraded, now)
			degraded = append(degraded, id)
		}
	}
	return degraded, expired
}
