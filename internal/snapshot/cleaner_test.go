// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package snapshot

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/podplane/adapters/storage"
	"github.com/podplane/adapters/storage/memory"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/netsy-dev/netsy/v2/internal/config"
	"github.com/netsy-dev/netsy/v2/internal/datastore"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

func testConfig(batchSize int, batchInterval time.Duration) *config.Config {
	cfg := &config.Config{}
	cfg.Snapshot.CleanupBatchSize = batchSize
	cfg.Snapshot.CleanupBatchInterval = config.Duration{Duration: batchInterval}
	return cfg
}

// seedChunks writes a placeholder Chunk for each Revision in the inclusive range.
func seedChunks(t *testing.T, store storage.Bucket, from, to int64) {
	t.Helper()
	for rev := from; rev <= to; rev++ {
		if _, err := storage.PutBytes(context.Background(), store, datastore.ChunkKey(rev), []byte("x")); err != nil {
			t.Fatalf("seed chunk %d: %v", rev, err)
		}
	}
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("condition not met within %s", timeout)
}

// blockingStore wraps a memory.Bucket and blocks the first call to List
// until the test closes release, letting a test deterministically enqueue
// more work while a cleanup run is in progress.
type blockingStore struct {
	memory.Bucket
	release chan struct{}
	started chan struct{}
	calls   atomic.Int32
}

func newBlockingStore() *blockingStore {
	return &blockingStore{
		release: make(chan struct{}),
		started: make(chan struct{}),
	}
}

// List pauses the first listing until the test releases it.
func (b *blockingStore) List(ctx context.Context, prefix string, opts ...storage.ListOption) (storage.ListPage, error) {
	if b.calls.Add(1) == 1 {
		close(b.started)
		<-b.release
	}
	return b.Bucket.List(ctx, prefix, opts...)
}

// recordingStore wraps a memory.Bucket and records the key-set and timestamp
// of every DeleteBatch call, so a test can assert on batch size and pacing.
type recordingStore struct {
	memory.Bucket
	mu      sync.Mutex
	batches [][]string
	times   []time.Time
}

func newRecordingStore() *recordingStore {
	return &recordingStore{}
}

// DeleteBatch records the keys and start time of each batch before deleting it.
func (r *recordingStore) DeleteBatch(ctx context.Context, keys []string) error {
	r.mu.Lock()
	r.batches = append(r.batches, append([]string(nil), keys...))
	r.times = append(r.times, time.Now())
	r.mu.Unlock()
	return r.Bucket.DeleteBatch(ctx, keys)
}

func (r *recordingStore) snapshot() (batches [][]string, times []time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]string(nil), r.batches...), append([]time.Time(nil), r.times...)
}

// flakyStore wraps a memory.Bucket and lets a test make DeleteBatch fail for
// specific keys exactly once, to exercise Cleaner's retry-on-failure path.
type flakyStore struct {
	memory.Bucket
	mu       sync.Mutex
	failOnce map[string]bool
}

func newFlakyStore() *flakyStore {
	return &flakyStore{failOnce: make(map[string]bool)}
}

func (f *flakyStore) failKeyOnce(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failOnce[key] = true
}

// DeleteBatch fails once for each selected key and deletes the rest.
func (f *flakyStore) DeleteBatch(ctx context.Context, keys []string) error {
	f.mu.Lock()
	failures := make(map[string]error)
	var toDelete []string
	for _, key := range keys {
		if f.failOnce[key] {
			failures[key] = errors.New("temporary failure")
			delete(f.failOnce, key)
		} else {
			toDelete = append(toDelete, key)
		}
	}
	f.mu.Unlock()

	if err := f.Bucket.DeleteBatch(ctx, toDelete); err != nil {
		return err
	}
	if len(failures) > 0 {
		return &storage.BatchDeleteError{Errs: failures}
	}
	return nil
}

// TestCleanerAutoStrategyThroughPrefix checks that a prefix preserves the bucket's cleanup strategy.
func TestCleanerAutoStrategyThroughPrefix(t *testing.T) {
	cfg := testConfig(250, 0)
	cfg.Snapshot.CleanupStrategy = "auto"
	for _, tc := range []struct {
		bucket storage.Bucket
		want   string
	}{
		{&memory.Bucket{}, "direct"},
		{struct{ storage.Bucket }{&memory.Bucket{}}, "list"},
	} {
		c := NewCleaner(testLogger(), cfg, storage.WithPrefix(tc.bucket, "cluster/"), nil)
		t.Cleanup(c.Stop)
		if got := c.resolveStrategy(); got != tc.want {
			t.Errorf("auto strategy = %s, want %s", got, tc.want)
		}
	}
}

// TestCleanerCountsPartialBatchThroughPrefix checks deletion counts when only some prefixed keys fail.
func TestCleanerCountsPartialBatchThroughPrefix(t *testing.T) {
	base := newFlakyStore()
	store := storage.WithPrefix(base, "cluster/")
	seedChunks(t, store, 1, 2)
	base.failKeyOnce("cluster/" + datastore.ChunkKey(1))
	m := NewMetrics()
	c := NewCleaner(testLogger(), testConfig(250, 0), store, m)
	t.Cleanup(c.Stop)
	c.performCleanup(2)
	if got := c.LastCleaned(); got != 0 {
		t.Fatalf("partial batch advanced cleanup to %d", got)
	}
	registry := prometheus.NewRegistry()
	registry.MustRegister(m.ChunksDeleted, m.ChunksFailed)
	counters, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, counter := range counters {
		if got := counter.Metric[0].GetCounter().GetValue(); got != 1 {
			t.Errorf("%s = %v, want 1", counter.GetName(), got)
		}
	}
}

func TestCleanerCoalescesRapidEnqueues(t *testing.T) {
	store := newBlockingStore()
	cfg := testConfig(250, 0)
	cfg.Snapshot.CleanupStrategy = "list"
	c := NewCleaner(testLogger(), cfg, store, nil)
	c.Start()
	defer c.Stop()

	c.Enqueue(100)
	<-store.started

	for _, rev := range []int64{200, 150, 500, 300} {
		c.Enqueue(rev)
	}
	close(store.release)

	waitFor(t, time.Second, func() bool { return c.LastCleaned() == 500 })

	if got := store.calls.Load(); got != 2 {
		t.Fatalf("expected exactly 2 cleanup runs (List calls), got %d", got)
	}
}

func TestCleanerBoundedBatchingAndRateLimiting(t *testing.T) {
	store := newRecordingStore()
	seedChunks(t, store, 1, 10)

	batchInterval := 20 * time.Millisecond
	cfg := testConfig(3, batchInterval)
	c := NewCleaner(testLogger(), cfg, store, nil)
	c.Start()
	defer c.Stop()

	c.Enqueue(10)
	waitFor(t, time.Second, func() bool { return c.LastCleaned() == 10 })

	batches, times := store.snapshot()
	wantSizes := []int{3, 3, 3, 1}
	if len(batches) != len(wantSizes) {
		t.Fatalf("expected %d batches, got %d: %v", len(wantSizes), len(batches), batches)
	}
	for i, want := range wantSizes {
		if len(batches[i]) != want {
			t.Errorf("batch %d: expected %d keys, got %d", i, want, len(batches[i]))
		}
	}

	for i := 1; i < len(times); i++ {
		gap := times[i].Sub(times[i-1])
		if gap < batchInterval/2 {
			t.Errorf("batch %d fired only %s after batch %d, expected roughly %s", i, gap, i-1, batchInterval)
		}
	}
}

func TestCleanerStopsPromptlyMidCleanup(t *testing.T) {
	store := &memory.Bucket{}
	seedChunks(t, store, 1, 200)

	cfg := testConfig(1, 50*time.Millisecond)
	c := NewCleaner(testLogger(), cfg, store, nil)
	c.Start()
	c.Enqueue(200)

	time.Sleep(20 * time.Millisecond)
	stopStart := time.Now()
	c.Stop()
	elapsed := time.Since(stopStart)

	if elapsed > 500*time.Millisecond {
		t.Fatalf("Stop() took %s, expected prompt interruption of an in-progress run", elapsed)
	}
}

func TestCleanerRetriesFailedChunksOnNextEnqueue(t *testing.T) {
	store := newFlakyStore()
	seedChunks(t, store, 1, 2)
	store.failKeyOnce(datastore.ChunkKey(1))

	cfg := testConfig(250, 0)
	c := NewCleaner(testLogger(), cfg, store, nil)
	c.Start()
	defer c.Stop()

	c.Enqueue(2)

	// Chunk 2 deletes fine, chunk 1 fails — so this run is partial and
	// lastCleaned must not advance past it.
	waitFor(t, time.Second, func() bool {
		_, err := store.Head(context.Background(), datastore.ChunkKey(2))
		return errors.Is(err, storage.ErrNotFound)
	})
	if got := c.LastCleaned(); got == 2 {
		t.Fatalf("LastCleaned() = %d, expected it to stay below 2 after a partial run", got)
	}
	if _, err := store.Head(context.Background(), datastore.ChunkKey(1)); err != nil {
		t.Fatalf("chunk at revision 1 was expected to still exist after its failed delete, got err=%v", err)
	}

	// A higher revision retries everything not yet cleaned, including
	// the still-present chunk from revision 1 — this time it succeeds.
	seedChunks(t, store, 3, 3)
	c.Enqueue(3)
	waitFor(t, time.Second, func() bool { return c.LastCleaned() == 3 })

	for _, rev := range []int64{1, 2, 3} {
		if _, err := store.Head(context.Background(), datastore.ChunkKey(rev)); !errors.Is(err, storage.ErrNotFound) {
			t.Errorf("chunk at revision %d should be deleted after the retry, got err=%v", rev, err)
		}
	}
}

func TestCleanerStaleEnqueueIsNoOp(t *testing.T) {
	store := newRecordingStore()
	seedChunks(t, store, 1, 5)

	cfg := testConfig(250, 0)
	c := NewCleaner(testLogger(), cfg, store, nil)
	c.Start()
	defer c.Stop()

	c.Enqueue(5)
	waitFor(t, time.Second, func() bool { return c.LastCleaned() == 5 })

	batchesBefore, _ := store.snapshot()

	c.Enqueue(5)
	c.Enqueue(3)
	time.Sleep(50 * time.Millisecond)

	batchesAfter, _ := store.snapshot()
	if len(batchesAfter) != len(batchesBefore) {
		t.Fatalf("expected no additional cleanup runs for stale revisions, got %d new batches", len(batchesAfter)-len(batchesBefore))
	}
}

func TestCleanerDoesNotAdvanceLastCleanedOnFailure(t *testing.T) {
	store := newFlakyStore()
	seedChunks(t, store, 1, 5)
	store.failKeyOnce(datastore.ChunkKey(3))

	cfg := testConfig(250, 0)
	c := NewCleaner(testLogger(), cfg, store, nil)
	c.Start()
	defer c.Stop()

	c.Enqueue(5)

	// Wait for the run to settle: chunks 1,2,4,5 gone, chunk 3 still present.
	waitFor(t, time.Second, func() bool {
		_, err3 := store.Head(context.Background(), datastore.ChunkKey(3))
		_, err5 := store.Head(context.Background(), datastore.ChunkKey(5))
		return errors.Is(err5, storage.ErrNotFound) && err3 == nil
	})

	if got := c.LastCleaned(); got == 5 {
		t.Fatalf("LastCleaned() = %d, expected it to stay below 5 since a chunk failed to delete", got)
	}

	// Re-enqueuing the SAME revision must not be treated as stale now —
	// it should retry and pick up the previously-failed chunk.
	c.Enqueue(5)
	waitFor(t, time.Second, func() bool { return c.LastCleaned() == 5 })

	if _, err := store.Head(context.Background(), datastore.ChunkKey(3)); !errors.Is(err, storage.ErrNotFound) {
		t.Errorf("chunk at revision 3 should be deleted after retry, got err=%v", err)
	}
}

func TestCleanerInitializeWithSnapshotSetsStartingPoint(t *testing.T) {
	c := NewCleaner(testLogger(), testConfig(250, 0), &memory.Bucket{}, nil)
	c.InitializeWithSnapshot(&datastore.LatestSnapshotInfo{Found: true, Revision: 42})

	if got := c.LastCleaned(); got != 42 {
		t.Fatalf("LastCleaned() = %d, want 42", got)
	}
}

func TestCleanerDirectStrategyDeletesWithoutListing(t *testing.T) {
	store := newRecordingStore()
	seedChunks(t, store, 1, 5)

	cfg := testConfig(250, 0)
	cfg.Snapshot.CleanupStrategy = "direct"
	c := NewCleaner(testLogger(), cfg, store, nil)
	c.Start()
	defer c.Stop()

	c.Enqueue(5)
	waitFor(t, time.Second, func() bool { return c.LastCleaned() == 5 })

	batches, _ := store.snapshot()
	if len(batches) != 1 || len(batches[0]) != 5 {
		t.Fatalf("expected one batch of 5 computed keys, got %v", batches)
	}
	for _, rev := range []int64{1, 2, 3, 4, 5} {
		if _, err := store.Head(context.Background(), datastore.ChunkKey(rev)); !errors.Is(err, storage.ErrNotFound) {
			t.Errorf("chunk at revision %d should be deleted, got err=%v", rev, err)
		}
	}
}

func TestCleanerStartupSweepRemovesLeftoverChunks(t *testing.T) {
	store := &memory.Bucket{}
	seedChunks(t, store, 10, 10)

	cfg := testConfig(250, 0)
	cfg.Snapshot.CleanupStrategy = "direct"
	c := NewCleaner(testLogger(), cfg, store, nil)
	c.InitializeWithSnapshot(&datastore.LatestSnapshotInfo{Found: true, Revision: 40})
	c.Start()
	defer c.Stop()

	c.Enqueue(50)
	waitFor(t, time.Second, func() bool { return c.LastCleaned() == 50 })
	if _, err := store.Head(context.Background(), datastore.ChunkKey(10)); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("chunk 10 left behind before startup should be swept, got err=%v", err)
	}

	// After ResetSweep (a new Primary term), the next direct-mode run lists
	// again and finds a chunk below its range.
	seedChunks(t, store, 20, 20)
	c.ResetSweep()
	c.Enqueue(60)
	waitFor(t, time.Second, func() bool { return c.LastCleaned() == 60 })
	if _, err := store.Head(context.Background(), datastore.ChunkKey(20)); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("chunk 20 should be swept after ResetSweep, got err=%v", err)
	}
}

// requestedKeys counts how often each key was sent to DeleteBatch.
func requestedKeys(store *recordingStore) map[string]int {
	batches, _ := store.snapshot()
	counts := make(map[string]int)
	for _, batch := range batches {
		for _, key := range batch {
			counts[key]++
		}
	}
	return counts
}

func TestCleanerHoldsAtCeilingUntilChunkIsWritten(t *testing.T) {
	store := newRecordingStore()
	seedChunks(t, store, 1, 90)

	cfg := testConfig(250, 0)
	cfg.Snapshot.CleanupStrategy = "direct"
	c := NewCleaner(testLogger(), cfg, store, nil)
	var ceiling atomic.Int64
	ceiling.Store(90)
	c.SetCeiling(ceiling.Load)
	c.Start()
	defer c.Stop()

	// Snapshot at 100 while records 91..100 are still in the chunk buffer.
	c.Enqueue(100)
	waitFor(t, time.Second, func() bool { return c.LastCleaned() == 90 })

	// The buffer flushes on a quiet cluster: one chunk named exactly at the
	// snapshot revision lands after the snapshot, then the ceiling moves.
	seedChunks(t, store, 100, 100)
	ceiling.Store(100)
	c.Wake()
	waitFor(t, time.Second, func() bool { return c.LastCleaned() == 100 })

	if _, err := store.Head(context.Background(), datastore.ChunkKey(100)); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("chunk 100 written after the snapshot should be deleted, got err=%v", err)
	}
	for key, n := range requestedKeys(store) {
		if n != 1 {
			t.Errorf("key %s requested %d times, want 1", key, n)
		}
	}
}

func TestCleanerCleansFlushLandingBelowSnapshotRevision(t *testing.T) {
	store := newRecordingStore()
	seedChunks(t, store, 1, 94)

	cfg := testConfig(250, 0)
	cfg.Snapshot.CleanupStrategy = "direct"
	c := NewCleaner(testLogger(), cfg, store, nil)
	var ceiling atomic.Int64
	ceiling.Store(94)
	c.SetCeiling(ceiling.Load)
	c.Start()
	defer c.Stop()

	// A flush holding 95..97 is in flight when the snapshot at 100 fires.
	c.Enqueue(100)
	waitFor(t, time.Second, func() bool { return c.LastCleaned() == 94 })

	// Its chunk lands, named 97, below the snapshot revision; the rest of
	// the buffer (98..100) flushes later as chunk 100.
	seedChunks(t, store, 97, 97)
	ceiling.Store(97)
	c.Wake()
	waitFor(t, time.Second, func() bool { return c.LastCleaned() == 97 })

	seedChunks(t, store, 100, 100)
	ceiling.Store(100)
	c.Wake()
	waitFor(t, time.Second, func() bool { return c.LastCleaned() == 100 })

	for _, rev := range []int64{97, 100} {
		if _, err := store.Head(context.Background(), datastore.ChunkKey(rev)); !errors.Is(err, storage.ErrNotFound) {
			t.Errorf("chunk %d should be deleted, got err=%v", rev, err)
		}
	}
	for key, n := range requestedKeys(store) {
		if n != 1 {
			t.Errorf("key %s requested %d times, want 1", key, n)
		}
	}
}

func TestCleanerDoesNotPassCeilingAboveSnapshot(t *testing.T) {
	store := &memory.Bucket{}
	seedChunks(t, store, 1, 20)

	c := NewCleaner(testLogger(), testConfig(250, 0), store, nil)
	c.SetCeiling(func() int64 { return 1000 })
	c.Start()
	defer c.Stop()

	c.Enqueue(10)
	waitFor(t, time.Second, func() bool { return c.LastCleaned() == 10 })

	if _, err := store.Head(context.Background(), datastore.ChunkKey(11)); err != nil {
		t.Fatalf("chunk 11 is above the snapshot and must be kept, got err=%v", err)
	}
}

func TestCleanerRetriesPartialRunWithoutNewSnapshot(t *testing.T) {
	store := newFlakyStore()
	seedChunks(t, store, 1, 3)
	store.failKeyOnce(datastore.ChunkKey(2))

	c := NewCleaner(testLogger(), testConfig(250, 0), store, nil)
	c.retryDelay = 10 * time.Millisecond
	c.Start()
	defer c.Stop()

	c.Enqueue(3)
	waitFor(t, time.Second, func() bool { return c.LastCleaned() == 3 })

	if _, err := store.Head(context.Background(), datastore.ChunkKey(2)); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("chunk 2 should be deleted by the retry, got err=%v", err)
	}
}
