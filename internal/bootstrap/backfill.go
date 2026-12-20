// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package bootstrap

import (
	"context"
	"log/slog"

	"github.com/netsy-dev/netsy/v2/internal/datastore"
	"github.com/netsy-dev/netsy/v2/internal/localdb"
	"github.com/netsy-dev/netsy/v2/internal/metrics"
	"github.com/netsy-dev/netsy/v2/internal/proto"
	"github.com/netsy-dev/netsy/v2/internal/storage"
)

// restoreDurable reconciles even populated databases after restart. Only the
// contiguous prefix verified from storage is safe to serve before election.
func restoreDurable(ctx context.Context, logger *slog.Logger, db localdb.Database, store storage.ObjectStorage, snapshot *datastore.LatestSnapshotInfo, m *metrics.ObjectStorageMetrics) (int64, error) {
	var confirmed int64
	err := datastore.ReplayDurable(ctx, logger, store, snapshot, m, func(r *proto.Record) error {
		if _, err := db.ReplicateTentativeRecord(r, confirmed); err != nil {
			return err
		}
		if r.Revision == confirmed+1 {
			confirmed++
		}
		return nil
	})
	return confirmed, err
}
