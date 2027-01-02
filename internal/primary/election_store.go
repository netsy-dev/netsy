// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"fmt"

	"github.com/podplane/adapters/coordination"
	"github.com/podplane/adapters/coordination/awsdynamodb"
	"github.com/podplane/adapters/coordination/googlefirestore"
	"github.com/podplane/adapters/storage"

	"github.com/netsy-dev/netsy/v2/internal/config"
)

// lockfileKey is shared by every Node in the Cluster.
const lockfileKey = "leader/primary.json"

// OpenElectionStore opens the configured election backend and checks that
// both it and the bucket support conditional writes. Call the returned
// cleanup function after the election loop stops.
func OpenElectionStore(ctx context.Context, cfg config.ElectionConfig, bucket storage.Bucket) (coordination.Store, func(), error) {
	// Registrations and chunks still rely on conditional writes when the
	// Primary lease lives outside the bucket.
	bucketStore := coordination.FromBucket(bucket)
	if err := coordination.Check(ctx, bucketStore, lockfileKey+".check"); err != nil {
		return nil, nil, fmt.Errorf("check object storage: %w", err)
	}
	var store coordination.Store
	cleanup := func() {}
	switch cfg.Backend {
	case "", config.ElectionObjectStorage:
		return bucketStore, cleanup, nil
	case config.ElectionAWSDynamoDB:
		db, err := awsdynamodb.New(ctx, cfg.AWSDynamoDB)
		if err != nil {
			return nil, nil, fmt.Errorf("open DynamoDB election store: %w", err)
		}
		store = db
	case config.ElectionGoogleFirestore:
		db, err := googlefirestore.New(ctx, cfg.GoogleFirestore)
		if err != nil {
			return nil, nil, fmt.Errorf("open Firestore election store: %w", err)
		}
		store = db
		cleanup = func() { _ = db.Close() }
	default:
		return nil, nil, fmt.Errorf("unknown election backend %q", cfg.Backend)
	}
	if err := coordination.Check(ctx, store, lockfileKey+".check"); err != nil {
		cleanup()
		return nil, nil, fmt.Errorf("check %s election store: %w", cfg.Backend, err)
	}
	return store, cleanup, nil
}
