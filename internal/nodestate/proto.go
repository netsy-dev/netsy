// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package nodestate

import (
	"github.com/netsy-dev/netsy/v2/internal/proto"
)

// HealthFromProto converts a proto HealthState enum to the internal
// HealthState value.
func HealthFromProto(h proto.HealthState) HealthState {
	switch h {
	case proto.HealthState_HEALTH_HEALTHY:
		return HealthHealthy
	case proto.HealthState_HEALTH_DEGRADED:
		return HealthDegraded
	default:
		return HealthLoading
	}
}

// HealthToProto converts an internal HealthState to the proto enum.
func HealthToProto(h HealthState) proto.HealthState {
	switch h {
	case HealthHealthy:
		return proto.HealthState_HEALTH_HEALTHY
	case HealthDegraded:
		return proto.HealthState_HEALTH_DEGRADED
	case HealthLoading:
		return proto.HealthState_HEALTH_LOADING
	default:
		return proto.HealthState_HEALTH_UNKNOWN
	}
}

// PrimaryFromProto converts a proto PrimaryState enum to the internal
// PrimaryState value.
func PrimaryFromProto(p proto.PrimaryState) PrimaryState {
	switch p {
	case proto.PrimaryState_PRIMARY_STARTING:
		return PrimaryStarting
	case proto.PrimaryState_PRIMARY_ACTIVE:
		return PrimaryActive
	case proto.PrimaryState_PRIMARY_DRAINING:
		return PrimaryDraining
	case proto.PrimaryState_PRIMARY_REPLICA:
		return PrimaryReplica
	default:
		return ""
	}
}

// PrimaryToProto converts an internal PrimaryState to the proto enum.
func PrimaryToProto(p PrimaryState) proto.PrimaryState {
	switch p {
	case PrimaryStarting:
		return proto.PrimaryState_PRIMARY_STARTING
	case PrimaryActive:
		return proto.PrimaryState_PRIMARY_ACTIVE
	case PrimaryDraining:
		return proto.PrimaryState_PRIMARY_DRAINING
	case PrimaryReplica:
		return proto.PrimaryState_PRIMARY_REPLICA
	default:
		return proto.PrimaryState_PRIMARY_UNKNOWN
	}
}

// ClusterStateToProto converts the local Cluster State to a protobuf message.
// It omits the Primary when its Node ID is empty.
func ClusterStateToProto(cs ClusterState) *proto.ClusterState {
	result := &proto.ClusterState{
		PrimaryState: PrimaryToProto(cs.PrimaryState),
		PrimaryTerm:  cs.PrimaryTerm,
		NodeCount:    int32(cs.NodeCount),
	}
	if cs.Primary.NodeID != "" {
		result.Primary = &proto.NodeInfo{
			NodeId:               cs.Primary.NodeID,
			MemberId:             cs.Primary.MemberID,
			PeerAdvertiseAddress: cs.Primary.PeerAdvertiseAddr,
		}
	}
	return result
}

// ClusterStateFromProto converts a protobuf message to the local ClusterState
// type. It leaves the Primary empty if the message doesn't specify one.
func ClusterStateFromProto(cs *proto.ClusterState) ClusterState {
	result := ClusterState{
		PrimaryState: PrimaryFromProto(cs.GetPrimaryState()),
		PrimaryTerm:  cs.GetPrimaryTerm(),
		NodeCount:    int(cs.GetNodeCount()),
	}
	if cs.GetPrimary() != nil {
		result.Primary = NodeInfo{
			NodeID:            cs.GetPrimary().GetNodeId(),
			MemberID:          cs.GetPrimary().GetMemberId(),
			PeerAdvertiseAddr: cs.GetPrimary().GetPeerAdvertiseAddress(),
		}
	}
	return result
}
