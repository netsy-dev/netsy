// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package discovery

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/podplane/adapters/storage"
)

const membersFilePath = "members.json"

// MembersFile maps Node IDs to stable etcd member IDs in members.json.
// Version tracks the object version for conditional writes and isn't stored in JSON.
type MembersFile struct {
	ClusterID string            `json:"cluster_id"`
	Members   map[string]uint64 `json:"members"` // node_id -> member_id
	Version   storage.Version   `json:"-"`
}

// ReadMembersFile reads and unmarshals the members file from object storage.
// The returned MembersFile carries the version for subsequent conditional writes.
// Returns storage.ErrNotFound if the file does not exist.
func ReadMembersFile(ctx context.Context, store storage.Bucket) (MembersFile, error) {
	data, info, err := storage.ReadAll(ctx, store, membersFilePath)
	if err != nil {
		return MembersFile{}, err
	}

	var mf MembersFile
	if err := json.Unmarshal(data, &mf); err != nil {
		return MembersFile{}, fmt.Errorf("discovery: unmarshal members file: %w", err)
	}
	mf.Version = info.Version
	return mf, nil
}

// writeCondition creates a new object or replaces only the version we read.
func writeCondition(version storage.Version) storage.PutOption {
	if version == "" {
		return storage.IfNotExist()
	}
	return storage.IfMatch(version)
}

// WriteMembersFile replaces members.json only if its version still matches.
// With an empty Version, it creates the file only if it doesn't already exist.
func WriteMembersFile(ctx context.Context, store storage.Bucket, mf MembersFile) error {
	data, err := json.Marshal(mf)
	if err != nil {
		return fmt.Errorf("discovery: marshal members file: %w", err)
	}
	if _, err := storage.PutBytes(ctx, store, membersFilePath, data, writeCondition(mf.Version)); err != nil {
		return fmt.Errorf("discovery: write members file: %w", err)
	}
	return nil
}

// AllocateMemberID returns the next member ID by incrementing the highest
// existing member ID. The first allocated ID is 1.
func AllocateMemberID(existing MembersFile) uint64 {
	var max uint64
	for _, id := range existing.Members {
		if id > max {
			max = id
		}
	}
	return max + 1
}

// FindMemberID returns the member_id for a given node_id if it exists
// in the members file.
func FindMemberID(mf MembersFile, nodeID string) (uint64, bool) {
	id, ok := mf.Members[nodeID]
	return id, ok
}
