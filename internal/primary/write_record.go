// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"fmt"
	"time"

	"github.com/podplane/adapters/storage"

	"github.com/netsy-dev/netsy/v2/internal/datastore"
	pb "github.com/netsy-dev/netsy/v2/internal/proto"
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

// writeChunk creates an encoded chunk in object storage, checking the write
// lease before each attempt. If the first PUT fails, writeChunk retries once
// while the lease is valid. The retry accepts an existing object with identical
// contents because the first PUT may have succeeded despite reporting an error.
//
// attempted is false only if the lease blocked the first PUT. In that case
// the caller can roll back without starting storage recovery.
func (ps *Server) writeChunk(ctx context.Context, key string, data []byte) (attempted bool, err error) {
	if err := ps.writeLease.check(); err != nil {
		return false, err
	}
	start := time.Now()
	if ps.storageMetrics != nil {
		defer func() {
			ps.storageMetrics.ObserveWrite("chunk", "sync", int64(len(data)), time.Since(start), err)
		}()
	}
	_, err = storage.PutBytes(ctx, ps.storageClient, key, data, storage.IfNotExist())
	if err == nil {
		return true, ps.CheckWriteLease()
	}
	if leaseErr := ps.writeLease.check(); leaseErr != nil {
		return true, fmt.Errorf("upload failed: %w; retry blocked: %w", err, leaseErr)
	}
	ps.logger.Debug("first upload attempt failed, retrying once", "error", err, "key", key)
	if ps.retryMetrics != nil {
		ps.retryMetrics.Inc("object_storage_write")
	}
	if err := ps.CheckWriteLease(); err != nil {
		return true, err
	}
	err = datastore.PutIfAbsent(ctx, ps.storageClient, key, data)
	if err == nil {
		err = ps.CheckWriteLease()
	}
	return true, err
}

// writeRecordIfMissing ensures a record's chunk file exists in object storage,
// tolerating an already-present identical file from an earlier retry.
func (ps *Server) writeRecordIfMissing(ctx context.Context, record *pb.Record) error {
	key, data, err := datastore.MarshalChunk(record, ps.config.NodeID)
	if err != nil {
		return err
	}
	return ps.writeChunkIfMissing(ctx, key, data)
}

// writeChunkIfMissing writes an encoded chunk during preflight or recovery.
// An existing chunk counts as success only if its contents match. Without a
// valid write lease, it returns before contacting storage or recording a write
// attempt in the storage metrics.
func (ps *Server) writeChunkIfMissing(ctx context.Context, key string, data []byte) error {
	if err := ps.writeLease.check(); err != nil {
		return err
	}
	start := time.Now()
	err := datastore.PutIfAbsent(ctx, ps.storageClient, key, data)
	if err == nil {
		err = ps.CheckWriteLease()
	}
	if ps.storageMetrics != nil {
		ps.storageMetrics.ObserveWrite("chunk", "sync", int64(len(data)), time.Since(start), err)
	}
	return err
}
