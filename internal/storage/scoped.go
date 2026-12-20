// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"context"
	"io"
	"strings"
)

// scopedStorage wraps an ObjectStorage and prepends a prefix to all keys
type scopedStorage struct {
	underlying ObjectStorage
	prefix     string
}

func newScopedStorage(underlying ObjectStorage, prefix string) ObjectStorage {
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	return &scopedStorage{underlying: underlying, prefix: prefix}
}

func (s *scopedStorage) Get(ctx context.Context, key string) ([]byte, string, error) {
	return s.underlying.Get(ctx, s.prefix+key)
}

func (s *scopedStorage) Put(ctx context.Context, key string, data []byte) error {
	return s.underlying.Put(ctx, s.prefix+key, data)
}

func (s *scopedStorage) PutIfMatch(ctx context.Context, key string, data []byte, etag string) error {
	return s.underlying.PutIfMatch(ctx, s.prefix+key, data, etag)
}

// PutIfMatchETag conditionally writes the prefixed key and returns its new ETag.
func (s *scopedStorage) PutIfMatchETag(ctx context.Context, key string, data []byte, etag string) (string, error) {
	return s.underlying.PutIfMatchETag(ctx, s.prefix+key, data, etag)
}

func (s *scopedStorage) GetStream(ctx context.Context, key string) (io.ReadCloser, error) {
	return s.underlying.GetStream(ctx, s.prefix+key)
}

func (s *scopedStorage) PutStream(ctx context.Context, key string, r io.Reader, size int64) error {
	return s.underlying.PutStream(ctx, s.prefix+key, r, size)
}

func (s *scopedStorage) PutStreamIfMatch(ctx context.Context, key string, r io.Reader, size int64, etag string) error {
	return s.underlying.PutStreamIfMatch(ctx, s.prefix+key, r, size, etag)
}

func (s *scopedStorage) Delete(ctx context.Context, key string) error {
	return s.underlying.Delete(ctx, s.prefix+key)
}

// DeleteBatch deletes multiple prefixed keys via the underlying store,
// then strips the scope prefix back off any failed keys before returning.
func (s *scopedStorage) DeleteBatch(ctx context.Context, keys []string) ([]string, error) {
	prefixed := make([]string, len(keys))
	for i, key := range keys {
		prefixed[i] = s.prefix + key
	}
	failedKeys, err := s.underlying.DeleteBatch(ctx, prefixed)
	if err != nil {
		return nil, err
	}
	for i := range failedKeys {
		failedKeys[i] = strings.TrimPrefix(failedKeys[i], s.prefix)
	}
	return failedKeys, nil
}

// BulkDeleteLimit delegates to the underlying store.
func (s *scopedStorage) BulkDeleteLimit() int {
	return s.underlying.BulkDeleteLimit()
}

func (s *scopedStorage) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	results, err := s.underlying.List(ctx, s.prefix+prefix)
	if err != nil {
		return nil, err
	}
	// Strip the scope prefix from returned keys
	for i := range results {
		results[i].Key = strings.TrimPrefix(results[i].Key, s.prefix)
	}
	return results, nil
}
