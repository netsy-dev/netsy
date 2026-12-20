// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/netsy-dev/netsy/v2/internal/datafile"
	"github.com/netsy-dev/netsy/v2/internal/metrics"
	pb "github.com/netsy-dev/netsy/v2/internal/proto"
	"github.com/netsy-dev/netsy/v2/internal/storage"
)

// downloadToTempFile streams a file into a temporary file and returns a file
// handle positioned at the start of the file.
func downloadToTempFile(ctx context.Context, store storage.ObjectStorage, key string, tempDir string) (*os.File, int64, error) {
	reader, err := store.GetStream(ctx, key)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to download file: %w", err)
	}
	defer func() { _ = reader.Close() }()

	if tempDir != "" {
		tempDir = filepath.Join(tempDir, "tmp")
		if err := os.MkdirAll(tempDir, 0o700); err != nil {
			return nil, 0, fmt.Errorf("failed to create temporary directory: %w", err)
		}
	}

	tempFile, err := os.CreateTemp(tempDir, "netsy_*.netsy")
	if err != nil {
		return nil, 0, fmt.Errorf("failed to create temporary file: %w", err)
	}
	removeTemp := true
	// Clean up the temp file only if copy or seek fails. On success, ownership of
	// the open file handle passes to the caller who is responsible for closing it.
	defer func() {
		if removeTemp {
			path := tempFile.Name()
			_ = tempFile.Close()
			_ = os.Remove(path)
		}
	}()

	size, err := io.Copy(tempFile, reader)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to write to temporary file: %w", err)
	}
	if _, err := tempFile.Seek(0, io.SeekStart); err != nil {
		return nil, 0, fmt.Errorf("failed to seek temporary file: %w", err)
	}

	removeTemp = false
	return tempFile, size, nil
}

// ReplayDurable visits the snapshot, then subsequent chunks. It skips chunk
// records at or below the snapshot revision.
func ReplayDurable(ctx context.Context, logger *slog.Logger, store storage.ObjectStorage, snapshot *LatestSnapshotInfo, m *metrics.ObjectStorageMetrics, replay func(*pb.Record) error) error {
	var floor int64
	if snapshot != nil && snapshot.Found {
		if err := DownloadAndReplayFile(ctx, logger, store, snapshot.Key, pb.FileKind_KIND_SNAPSHOT, m, replay); err != nil {
			return err
		}
		floor = snapshot.Revision
	}
	chunks, err := ListChunks(ctx, store, floor)
	if err != nil {
		return err
	}
	for _, chunk := range chunks {
		if err := DownloadAndReplayFile(ctx, logger, store, chunk.Key, pb.FileKind_KIND_CHUNK, m, func(r *pb.Record) error {
			if r.Revision <= floor {
				return nil
			}
			return replay(r)
		}); err != nil {
			return err
		}
	}
	return nil
}

// DownloadAndReplayFile downloads a Netsy chunk or snapshot file from object
// storage and passes each record to replay, in revision order.
func DownloadAndReplayFile(
	ctx context.Context,
	logger *slog.Logger,
	store storage.ObjectStorage,
	key string,
	expectedKind pb.FileKind,
	storageMetrics *metrics.ObjectStorageMetrics,
	replay func(record *pb.Record) error,
) error {
	readStart := time.Now()
	reader, err := store.GetStream(ctx, key)
	if storageMetrics != nil {
		storageMetrics.ObserveRead(time.Since(readStart), err)
	}
	if err != nil {
		return fmt.Errorf("download %s: failed to download file: %w", key, err)
	}
	defer func() { _ = reader.Close() }()

	dataReader, err := datafile.NewReader(bufio.NewReader(reader), &expectedKind)
	if err != nil {
		return fmt.Errorf("create datafile reader for %s: %w", key, err)
	}

	var recordCount int64
	for i := int64(0); i < dataReader.Count(); i++ {
		record, err := dataReader.Read()
		if err != nil {
			return fmt.Errorf("read record %d from %s: %w", i, key, err)
		}
		if err := replay(record); err != nil {
			return fmt.Errorf("replicate record %d from %s: %w", i, key, err)
		}
		recordCount++
	}

	results, err := dataReader.Close()
	if err != nil {
		return fmt.Errorf("close datafile reader for %s: %w", key, err)
	}

	logger.Info("imported datafile",
		"key", key,
		"kind", results.Kind,
		"records", recordCount,
		"first_revision", results.FirstRevision,
		"last_revision", results.LastRevision,
	)

	return nil
}
