// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/podplane/adapters/storage"
)

// Upload uploads a local file to object storage at the given key
func Upload(ctx context.Context, store storage.Bucket, key, filePath string) error {
	file, err := os.Open(filePath)
	if err != nil {
		return fmt.Errorf("failed to open file %s: %w", filePath, err)
	}
	defer func() { _ = file.Close() }()

	fileInfo, err := file.Stat()
	if err != nil {
		return fmt.Errorf("failed to stat file %s: %w", filePath, err)
	}

	if _, err := store.Put(ctx, key, file, fileInfo.Size()); err != nil {
		return fmt.Errorf("failed to upload %s: %w", key, err)
	}

	return nil
}

// PutIfAbsent writes a Chunk without overwriting an earlier upload.
func PutIfAbsent(ctx context.Context, bucket storage.Bucket, key string, data []byte) error {
	return putStreamIfAbsent(ctx, bucket, key, bytes.NewReader(data), int64(len(data)))
}

// putStreamIfAbsent accepts a duplicate upload only if the contents match.
func putStreamIfAbsent(ctx context.Context, bucket storage.Bucket, key string, data io.ReadSeeker, size int64) error {
	if _, err := data.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("seek %s before upload: %w", key, err)
	}
	_, err := bucket.Put(ctx, key, data, size, storage.IfNotExist())
	if err == nil {
		return nil
	}
	if !errors.Is(err, storage.ErrPreconditionFailed) {
		return fmt.Errorf("object storage upload %s: %w", key, err)
	}

	// Compare streams without loading a whole snapshot into memory.
	existing, _, err := bucket.Get(ctx, key)
	if err != nil {
		return fmt.Errorf("read existing object %s: %w", key, err)
	}
	defer func() { _ = existing.Close() }()
	if _, err := data.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("seek %s before comparison: %w", key, err)
	}
	want, got := sha256.New(), sha256.New()
	if _, err := io.Copy(want, data); err != nil {
		return fmt.Errorf("hash upload %s: %w", key, err)
	}
	if _, err := io.Copy(got, existing); err != nil {
		return fmt.Errorf("hash existing object %s: %w", key, err)
	}
	if !bytes.Equal(want.Sum(nil), got.Sum(nil)) {
		return fmt.Errorf("object %s already exists with different contents", key)
	}
	return nil
}
