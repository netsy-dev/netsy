// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package clientapi

import (
	"context"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	internalproto "github.com/netsy-dev/netsy/v2/internal/proto"
)

// MemberList returns the registered Nodes from the Primary's in-memory
// node map. Replicas forward the request to the Primary over the Peer API.
func (cs *ClientAPIServer) MemberList(ctx context.Context, _ *pb.MemberListRequest) (*pb.MemberListResponse, error) {
	var resp *internalproto.GetMemberListResponse
	var err error

	if id := cs.state.ClusterState().Primary.NodeID; id != "" && id == cs.config.NodeID {
		resp, err = cs.primary.GetMemberList(ctx, &internalproto.GetMemberListRequest{})
	} else {
		client := cs.peerClients.PrimaryClient()
		if client == nil {
			return nil, status.Error(codes.Unavailable, "no connection to primary")
		}
		resp, err = client.GetMemberList(ctx, &internalproto.GetMemberListRequest{})
	}
	if err != nil {
		return nil, err
	}

	members := make([]*pb.Member, 0, len(resp.GetMembers()))
	for _, m := range resp.GetMembers() {
		members = append(members, &pb.Member{
			ID:         m.GetMemberId(),
			Name:       m.GetNodeId(),
			ClientURLs: []string{"https://" + m.GetClientAdvertiseAddress()},
			PeerURLs:   []string{"https://" + m.GetPeerAdvertiseAddress()},
		})
	}

	return &pb.MemberListResponse{
		Header:  cs.responseHeader(),
		Members: members,
	}, nil
}
