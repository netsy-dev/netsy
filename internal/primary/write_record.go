// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"fmt"
	"time"

	"github.com/netsy-dev/netsy/internal/datastore"
	pb "github.com/netsy-dev/netsy/internal/proto"
	"github.com/netsy-dev/netsy/internal/storage"
)

// marshalSyncChunk encodes the records for one synchronous chunk write. The
// chunk is named after its last record. A single record keeps the plain
// single-record encoding used before buffered records could join it.
func (ps *Server) marshalSyncChunk(records []*pb.Record) (key string, data []byte, err error) {
	if len(records) == 1 {
		return datastore.MarshalChunk(records[0], ps.config.NodeID)
	}
	return datastore.MarshalChunkBatch(records, ps.config.NodeID)
}

// writeChunk creates an encoded chunk file in object storage, retrying once
// on failure. The retry accepts an existing object with identical contents,
// since a first attempt reported as failed may still have been stored.
func (ps *Server) writeChunk(ctx context.Context, key string, data []byte) error {
	start := time.Now()
	err := ps.storageClient.PutIfMatch(ctx, key, data, "")
	if err != nil {
		ps.logger.Debug("first upload attempt failed, retrying once", "error", err, "key", key)
		if ps.retryMetrics != nil {
			ps.retryMetrics.Inc("object_storage_write")
		}
		err = storage.PutIfAbsent(ctx, ps.storageClient, key, data)
		if err != nil {
			if ps.storageMetrics != nil {
				ps.storageMetrics.ObserveWrite("chunk", "sync", int64(len(data)), time.Since(start), err)
			}
			return fmt.Errorf("object storage upload failed after retry: %w", err)
		}
		ps.logger.Info("object storage upload succeeded on retry", "key", key)
	}

	if ps.storageMetrics != nil {
		ps.storageMetrics.ObserveWrite("chunk", "sync", int64(len(data)), time.Since(start), nil)
	}
	ps.logger.Debug("object_storage_write", "key", key, "kind", "chunk", "mode", "sync")
	return nil
}

// writeRecordIfMissing ensures a record's chunk file exists in object storage,
// tolerating an already-present identical file from an earlier retry.
func (ps *Server) writeRecordIfMissing(ctx context.Context, record *pb.Record) error {
	key, data, err := datastore.MarshalChunk(record, ps.config.NodeID)
	if err != nil {
		return err
	}
	start := time.Now()
	if err := storage.PutIfAbsent(ctx, ps.storageClient, key, data); err != nil {
		if ps.storageMetrics != nil {
			ps.storageMetrics.ObserveWrite("chunk", "sync", int64(len(data)), time.Since(start), err)
		}
		return err
	}
	if ps.storageMetrics != nil {
		ps.storageMetrics.ObserveWrite("chunk", "sync", int64(len(data)), time.Since(start), nil)
	}
	ps.logger.Debug("record durable in object storage",
		"revision", record.Revision,
		"key", key,
	)
	return nil
}
