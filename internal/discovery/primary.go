// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/podplane/adapters/storage"
)

const (
	PrimaryKey = "leader/primary.json"
	PrimaryTTL = 15 * time.Second
)

// PrimaryLease records a nomination (no LastUpdated), a running Primary,
// or a release (no NodeID). Only a new nomination advances PrimaryTerm.
// The Elector and nominee both use the same Version chain, so a delayed
// nomination cannot overwrite a renewal, or vice versa.
type PrimaryLease struct {
	NodeID      string          `json:"node_id"`
	ElectorTerm uint64          `json:"elector_term"`
	PrimaryTerm uint64          `json:"primary_term"`
	LastUpdated time.Time       `json:"last_updated,omitzero"`
	Version     storage.Version `json:"-"`
}

// Held reserves the same eight seconds for clock skew as Elector takeover.
// The writer itself uses a monotonic deadline without this margin.
func (l PrimaryLease) Held() bool {
	return l.NodeID != "" && !l.LastUpdated.IsZero() && time.Since(l.LastUpdated) < PrimaryTTL+8*time.Second
}

// ReadPrimaryLease returns an empty record only for a fresh cluster.
func ReadPrimaryLease(ctx context.Context, store storage.Bucket) (PrimaryLease, error) {
	data, info, err := storage.ReadAll(ctx, store, PrimaryKey)
	if errors.Is(err, storage.ErrNotFound) {
		return PrimaryLease{}, nil
	}
	if err != nil {
		return PrimaryLease{}, err
	}
	var l PrimaryLease
	if err := json.Unmarshal(data, &l); err != nil {
		return PrimaryLease{}, fmt.Errorf("decode primary lease: %w", err)
	}
	if info.Version == "" || l.PrimaryTerm == 0 || l.ElectorTerm == 0 {
		return PrimaryLease{}, errors.New("invalid primary lease")
	}
	l.Version = info.Version
	return l, nil
}

// Release preserves the term so a delayed nomination cannot be reused.
func (l PrimaryLease) Release(ctx context.Context, store storage.Bucket) error {
	l.NodeID = ""
	l.LastUpdated = time.Time{}
	return l.Store(ctx, store)
}

// Store replaces only the version just read or written by this caller.
func (l *PrimaryLease) Store(ctx context.Context, store storage.Bucket) error {
	data, err := json.Marshal(l)
	if err != nil {
		return err
	}
	info, err := storage.PutBytes(ctx, store, PrimaryKey, data, writeCondition(l.Version))
	if err != nil {
		return err
	}
	if info.Version == "" {
		return errors.New("missing primary lease Version")
	}
	l.Version = info.Version
	return nil
}
