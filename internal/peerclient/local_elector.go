// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package peerclient

import (
	"context"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/netsy-dev/netsy/v2/internal/proto"
)

// localElectorClient adapts a LocalElectorServer into a proto.ElectorClient
// so the Elector can call its own RPC handlers without a network connection.
type localElectorClient struct {
	srv LocalElectorServer
}

// SendHeartbeat delivers a heartbeat without dialing the local node.
func (c *localElectorClient) SendHeartbeat(ctx context.Context, in *proto.NodeState, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	return c.srv.SendHeartbeat(ctx, in)
}

// RegisterNode rejects registration through the heartbeat adapter.
func (c *localElectorClient) RegisterNode(_ context.Context, _ *proto.RegisterNodeRequest, _ ...grpc.CallOption) (*proto.RegisterNodeResponse, error) {
	return nil, fmt.Errorf("RegisterNode not supported on local elector client")
}

// DeregisterNode rejects deregistration through the heartbeat adapter.
func (c *localElectorClient) DeregisterNode(_ context.Context, _ *proto.DeregisterNodeRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	return nil, fmt.Errorf("DeregisterNode not supported on local elector client")
}

// GetClusterState runs the same leadership checks as a remote request.
func (c *localElectorClient) GetClusterState(ctx context.Context, in *emptypb.Empty, _ ...grpc.CallOption) (*proto.ClusterState, error) {
	return c.srv.GetClusterState(ctx, in)
}

// GetMemberList rejects membership queries through the heartbeat adapter.
func (c *localElectorClient) GetMemberList(_ context.Context, _ *proto.GetMemberListRequest, _ ...grpc.CallOption) (*proto.GetMemberListResponse, error) {
	return nil, fmt.Errorf("GetMemberList not supported on local elector client")
}
