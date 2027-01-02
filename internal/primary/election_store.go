// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"fmt"

	"github.com/podplane/adapters/coordination"
	"github.com/podplane/adapters/storage"
)

// lockfileKey is shared by every Node in the Cluster.
const lockfileKey = "leader/primary.json"

// OpenElectionStore checks that the bucket supports conditional writes.
func OpenElectionStore(ctx context.Context, bucket storage.Bucket) (coordination.Store, error) {
	store := coordination.FromBucket(bucket)
	if err := coordination.Check(ctx, store, lockfileKey+".check"); err != nil {
		return nil, fmt.Errorf("check object storage: %w", err)
	}
	return store, nil
}
