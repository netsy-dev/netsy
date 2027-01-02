// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package discovery

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/podplane/adapters/storage"
)

// NodeRegistration is the JSON structure stored at nodes/{node_id}.json.
type NodeRegistration struct {
	NodeID                 string          `json:"node_id"`
	ClientAdvertiseAddress string          `json:"client_advertise_address"`
	PeerAdvertiseAddress   string          `json:"peer_advertise_address"`
	Generation             string          `json:"generation"`
	Version                storage.Version `json:"-"`
}

// Matches compares the Node's identity and addresses across registrations.
func (r NodeRegistration) Matches(other NodeRegistration) bool {
	return r.NodeID == other.NodeID && r.ClientAdvertiseAddress == other.ClientAdvertiseAddress && r.PeerAdvertiseAddress == other.PeerAdvertiseAddress
}

// NodePath returns the object storage path for a node registration file.
func NodePath(nodeID string) string {
	return "nodes/" + nodeID + ".json"
}

// WriteNodeRegistration creates a registration file or replaces it only if
// its version still matches. Each write uses a fresh generation so a delayed
// delete can't remove a newer registration with the same Node ID and addresses.
// On success, reg holds the new generation and object version.
func WriteNodeRegistration(ctx context.Context, store storage.Bucket, reg *NodeRegistration) error {
	next := *reg
	next.Generation = rand.Text()
	data, err := json.Marshal(next)
	if err != nil {
		return fmt.Errorf("discovery: marshal node registration: %w", err)
	}
	info, err := storage.PutBytes(ctx, store, NodePath(reg.NodeID), data, writeCondition(reg.Version))
	if err != nil {
		return fmt.Errorf("discovery: write node registration %s: %w", reg.NodeID, err)
	}
	if info.Version == "" {
		return fmt.Errorf("discovery: no version returned for registration %s", reg.NodeID)
	}
	next.Version = info.Version
	*reg = next
	return nil
}

// ReadNodeRegistration reads and unmarshals a node registration file from
// object storage. Returns storage.ErrNotFound if the file does not exist.
func ReadNodeRegistration(ctx context.Context, store storage.Bucket, nodeID string) (NodeRegistration, error) {
	path := NodePath(nodeID)

	data, info, err := storage.ReadAll(ctx, store, path)
	if err != nil {
		return NodeRegistration{}, err
	}

	var reg NodeRegistration
	if err := json.Unmarshal(data, &reg); err != nil {
		return NodeRegistration{}, fmt.Errorf("discovery: unmarshal node registration %s: %w", path, err)
	}
	reg.Version = info.Version
	return reg, nil
}

// DeleteNodeRegistration deletes the registration file only if its version
// still matches, so a delayed request can't remove a Node that has rejoined.
func DeleteNodeRegistration(ctx context.Context, store storage.Bucket, nodeID string, version storage.Version) error {
	if version == "" {
		return fmt.Errorf("discovery: cannot delete registration %s without a version", nodeID)
	}
	key := NodePath(nodeID)
	err := store.Delete(ctx, key, storage.IfMatch(version))
	if err != nil && ctx.Err() == nil && !errors.Is(err, storage.ErrPreconditionFailed) {
		// The first request may still arrive. Neither attempt may delete a replacement.
		err = store.Delete(ctx, key, storage.IfMatch(version))
	}
	if err != nil {
		return fmt.Errorf("discovery: delete node registration %s: %w", nodeID, err)
	}
	return nil
}

// ListNodeRegistrations reads each registration file under nodes/.
// An unreadable or invalid file fails the whole listing because skipping
// a Node could lower the quorum needed to elect a Primary.
func ListNodeRegistrations(ctx context.Context, store storage.Bucket) ([]NodeRegistration, error) {
	var registrations []NodeRegistration
	for obj, err := range storage.Objects(ctx, store, "nodes/") {
		if err != nil {
			return nil, fmt.Errorf("discovery: list node registrations: %w", err)
		}
		if !strings.HasSuffix(obj.Key, ".json") {
			continue
		}
		data, info, err := storage.ReadAll(ctx, store, obj.Key)
		if err != nil {
			return nil, fmt.Errorf("read registration %s: %w", obj.Key, err)
		}
		var reg NodeRegistration
		if err := json.Unmarshal(data, &reg); err != nil {
			return nil, fmt.Errorf("parse registration %s: %w", obj.Key, err)
		}
		if info.Version == "" || reg.NodeID == "" || obj.Key != NodePath(reg.NodeID) || reg.PeerAdvertiseAddress == "" {
			return nil, fmt.Errorf("invalid registration %s", obj.Key)
		}
		reg.Version = info.Version
		registrations = append(registrations, reg)
	}
	return registrations, nil
}
