// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package peerclient

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"sync"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/proto"
)

// PrimaryChangeFunc is called when this node's Primary role changes as
// a result of a cluster state update. isPrimary is true when this node
// has been elected Primary, and false when it has transitioned back
// to Replica.
type PrimaryChangeFunc func(isPrimary bool)

// Manager maintains the gRPC connection to the current Primary as Cluster State changes.
type Manager struct {
	logger    *slog.Logger
	nodeID    string
	tlsConfig *tls.Config
	state     *nodestate.State

	onPrimaryChange PrimaryChangeFunc

	// applyMu serializes ApplyClusterState's compound role transition.
	// onPrimaryChange runs under this lock and must not re-enter
	// ApplyClusterState on the same Manager.
	applyMu        sync.Mutex
	appliedPrimary string // last role notified, independent of bootstrap discovery
	mu             sync.Mutex
	primaryID      string
	primaryTerm    uint64
	primaryAddr    string
	primaryConn    *grpc.ClientConn
}

// NewManager creates a new peer Manager.
func NewManager(
	logger *slog.Logger,
	nodeID string,
	tlsConfig *tls.Config,
	state *nodestate.State,
) *Manager {
	return &Manager{
		logger:    logger,
		nodeID:    nodeID,
		tlsConfig: tlsConfig,
		state:     state,
	}
}

// SetPrimaryChangeFunc sets a callback invoked when this node's Primary
// role changes. Must be called before any cluster state updates.
func (m *Manager) SetPrimaryChangeFunc(fn PrimaryChangeFunc) {
	m.onPrimaryChange = fn
}

// ApplyClusterState updates the local Node's role and connection to the
// Primary before notifying the role-change callback. It returns false if
// the Node rejects a stale or conflicting update.
func (m *Manager) ApplyClusterState(ctx context.Context, cs nodestate.ClusterState) bool {
	m.applyMu.Lock()
	defer m.applyMu.Unlock()

	if !m.state.SetClusterState(cs) {
		return false
	}

	wasPrimary := m.appliedPrimary == m.nodeID
	isPrimary := cs.Primary.NodeID == m.nodeID

	// If this node has been elected Primary, transition to Starting.
	if isPrimary && m.state.Primary() == nodestate.PrimaryReplica {
		if err := m.state.SetPrimary(nodestate.PrimaryStarting); err != nil {
			m.logger.Error("failed to transition to primary starting", "error", err)
		}
	}

	// If this node was elected Primary (Starting) but a different node
	// has since been elected, transition back to Replica.
	if !isPrimary && m.state.Primary() == nodestate.PrimaryStarting {
		if err := m.state.SetPrimary(nodestate.PrimaryReplica); err != nil {
			m.logger.Error("failed to transition from starting back to replica", "error", err)
		}
	}

	if err := m.connectPrimary(cs.Primary.NodeID, cs.Primary.PeerAdvertiseAddr, cs.PrimaryTerm); err != nil {
		m.logger.Error("failed to connect to primary", "error", err)
	}

	// Notify role change listeners when the Primary role changes for
	// this node (e.g. to start/stop the replication follower), or when
	// a remote Primary appears for the first time and this node is a
	// Replica that needs to start following it. Runs after connection
	// updates so the follower can use the new Primary connection.
	if m.onPrimaryChange != nil {
		remotePrimaryAppeared := m.appliedPrimary == "" && cs.Primary.NodeID != "" && !isPrimary
		if wasPrimary != isPrimary || remotePrimaryAppeared {
			m.onPrimaryChange(isPrimary)
		}
	}
	m.appliedPrimary = cs.Primary.NodeID
	return true
}

// ConnectPrimary establishes the bootstrap connection. The local Primary
// handles registration directly and never needs a client.
func (m *Manager) ConnectPrimary(nodeID, addr string) error {
	return m.connectPrimary(nodeID, addr, m.state.ClusterState().PrimaryTerm)
}

// connectPrimary reconnects when the Primary's address, Node ID or term
// changes. Even if the same Node wins again, it needs a new Follow stream.
func (m *Manager) connectPrimary(nodeID, addr string, term uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.primaryConn != nil {
		if m.primaryID == nodeID && m.primaryAddr == addr && m.primaryTerm == term {
			return nil
		}
		_ = m.primaryConn.Close()
		m.primaryConn = nil
	}
	if nodeID == m.nodeID || nodeID == "" || addr == "" {
		return nil
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(m.tlsConfig)))
	if err != nil {
		return fmt.Errorf("dial primary %s: %w", addr, err)
	}
	m.primaryID, m.primaryAddr, m.primaryTerm = nodeID, addr, term
	m.primaryConn = conn
	m.logger.Info("primary connection updated", "node_id", nodeID, "addr", addr, "term", term)
	return nil
}

// PrimaryClient returns a gRPC Primary client for the current Primary
// connection, or nil if none is established.
func (m *Manager) PrimaryClient() proto.PrimaryClient {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.primaryConn == nil {
		return nil
	}
	return proto.NewPrimaryClient(m.primaryConn)
}

// PrimaryKVClient returns an etcd KV client for the current Primary
// connection, or nil if none is established. Used by Replicas to proxy
// write requests to the Primary's Peer API.
func (m *Manager) PrimaryKVClient() pb.KVClient {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.primaryConn == nil {
		return nil
	}
	return pb.NewKVClient(m.primaryConn)
}

// Close closes all peer connections.
func (m *Manager) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.primaryConn != nil {
		_ = m.primaryConn.Close()
		m.primaryConn = nil
	}
}

// dialNode opens a TLS client and returns its connection for the caller to close.
func (m *Manager) dialNode(addr string) (proto.NodeClient, *grpc.ClientConn, error) {
	if m.tlsConfig == nil {
		return nil, nil, fmt.Errorf("peer TLS config not set")
	}

	conn, err := grpc.NewClient(
		addr,
		grpc.WithTransportCredentials(credentials.NewTLS(m.tlsConfig)),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("dial %s: %w", addr, err)
	}

	return proto.NewNodeClient(conn), conn, nil
}

// GetNodeState calls GetNodeState on a remote node.
func (m *Manager) GetNodeState(ctx context.Context, addr string) (*proto.NodeState, error) {
	client, conn, err := m.dialNode(addr)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()

	return client.GetNodeState(ctx, &emptypb.Empty{})
}

// GetMinWatchRevision calls GetMinWatchRevision on a remote node.
// Returns the minimum revision across all active watches on that node,
// or committed revision if the node has no active watches.
func (m *Manager) GetMinWatchRevision(ctx context.Context, addr string) (int64, error) {
	client, conn, err := m.dialNode(addr)
	if err != nil {
		return 0, err
	}
	defer func() { _ = conn.Close() }()

	resp, err := client.GetMinWatchRevision(ctx, &emptypb.Empty{})
	if err != nil {
		return 0, err
	}
	return resp.GetMinRevision(), nil
}

// SendCompactionNotice sends a compaction notice to a remote node and
// returns whether the node confirmed the proposed compaction revision.
func (m *Manager) SendCompactionNotice(ctx context.Context, addr string, revision int64) (bool, error) {
	client, conn, err := m.dialNode(addr)
	if err != nil {
		return false, err
	}
	defer func() { _ = conn.Close() }()

	resp, err := client.SendCompactionNotice(ctx, &proto.CompactionNotice{
		CompactionRevision: revision,
	})
	if err != nil {
		return false, err
	}
	return resp.GetConfirmed(), nil
}

// PushClusterStateTo pushes the given cluster state to a remote node.
func (m *Manager) PushClusterStateTo(ctx context.Context, addr string, cs *proto.ClusterState) error {
	client, conn, err := m.dialNode(addr)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	_, err = client.PushClusterState(ctx, cs)
	return err
}

// SendHandoverNotice asks a remote node to check the election immediately.
func (m *Manager) SendHandoverNotice(ctx context.Context, addr string) error {
	client, conn, err := m.dialNode(addr)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	_, err = client.SendHandoverNotice(ctx, &emptypb.Empty{})
	return err
}
