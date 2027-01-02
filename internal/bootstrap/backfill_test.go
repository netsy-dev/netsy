// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package bootstrap

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/podplane/adapters/storage"
	"github.com/podplane/adapters/storage/memory"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/netsy-dev/netsy/v2/internal/config"
	"github.com/netsy-dev/netsy/v2/internal/datafile"
	"github.com/netsy-dev/netsy/v2/internal/datastore"
	"github.com/netsy-dev/netsy/v2/internal/localdb"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/proto"
	"github.com/netsy-dev/netsy/v2/internal/replication"
	"github.com/netsy-dev/netsy/v2/internal/watch"
)

// interruptedFollower models a role change while Start waits for CaughtUp.
type interruptedFollower struct {
	state  *nodestate.State
	holder string
}

// RequireInitialSync does nothing because Start always interrupts the first sync.
func (*interruptedFollower) RequireInitialSync() {}

// Stop has no background stream to close.
func (*interruptedFollower) Stop() {}

// Start simulates a new term interrupting the Follow stream.
func (f *interruptedFollower) Start(context.Context) error {
	f.state.SetClusterState(nodestate.ClusterState{Primary: nodestate.NodeInfo{NodeID: f.holder}, PrimaryTerm: 2})
	return context.Canceled
}

// TestBackfillInterruptedFollow checks that backfill tolerates cancellation
// only when the local Node takes over as Primary.
func TestBackfillInterruptedFollow(t *testing.T) {
	for _, holder := range []string{"local", "remote"} {
		t.Run(holder, func(t *testing.T) {
			db := openTestDB(t)
			logger := slog.Default()
			state := nodestate.New(logger)
			state.SetClusterState(nodestate.ClusterState{Primary: nodestate.NodeInfo{NodeID: "remote"}, PrimaryTerm: 1, PrimaryState: nodestate.PrimaryActive})
			f := &interruptedFollower{state: state, holder: holder}
			err := backfill(t.Context(), logger, "local", state, f, watch.NewManager(logger, db), db, &memory.Bucket{}, nil, nil)
			if holder == "local" && err != nil {
				t.Fatalf("local acquisition aborted bootstrap: %v", err)
			}
			if holder == "remote" && !errors.Is(err, context.Canceled) {
				t.Fatalf("got %v, want cancellation", err)
			}
		})
	}
}

// primaryLossFollower clears the Primary after bootstrap selects Follow.
type primaryLossFollower struct {
	*replication.Follower
	state          *nodestate.State
	resumeRevision int64
}

// RequireInitialSync removes the remote Primary before the first connection attempt.
func (f *primaryLossFollower) RequireInitialSync() {
	f.resumeRevision = f.state.Committed()
	f.Follower.RequireInitialSync()
	f.state.SetClusterState(nodestate.ClusterState{PrimaryTerm: 2})
}

// TestBackfillLosesPrimaryDuringCatchUp checks that bootstrap falls back to object storage.
func TestBackfillLosesPrimaryDuringCatchUp(t *testing.T) {
	db := openTestDB(t)
	store := &memory.Bucket{}
	key, data, err := datastore.MarshalChunk(testRecord(1), "remote")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := storage.PutBytes(t.Context(), store, key, data); err != nil {
		t.Fatal(err)
	}
	// A local row above the durable prefix must not move the resume point.
	if _, err := db.ReplicateRecord(testRecord(2)); err != nil {
		t.Fatal(err)
	}
	logger := slog.Default()
	state := nodestate.New(logger)
	state.SetClusterState(nodestate.ClusterState{Primary: nodestate.NodeInfo{NodeID: "remote"}, PrimaryTerm: 1, PrimaryState: nodestate.PrimaryActive})
	f := &primaryLossFollower{Follower: replication.NewFollower(logger, "local", state, nil, db, nil, nil, nil, nil, nil), state: state}
	t.Cleanup(f.Stop)
	watches := watch.NewManager(logger, db)
	if err := backfill(t.Context(), logger, "local", state, f, watches, db, store, nil, nil); err != nil {
		t.Fatal(err)
	}
	if f.resumeRevision != 1 {
		t.Fatalf("Follow resume revision = %d, want durable revision 1", f.resumeRevision)
	}
	if got := state.Committed(); got != 1 {
		t.Fatalf("committed = %d, want durable revision 1", got)
	}
	if got := watches.DeliveredRevision(); got != 1 {
		t.Fatalf("watch progress = %d, want durable revision 1", got)
	}
	if got, err := db.FindRecordByRev(1); err != nil || !bytes.Equal(got.GetValue(), testRecord(1).Value) {
		t.Fatalf("restored revision 1 = %v, %v", got, err)
	}
}

// TestBackfillChunksOnly verifies that backfillChunksFromRevision correctly
// imports chunk files into an empty local SQLite database when no snapshot
// exists, producing a contiguous revision sequence.
func TestBackfillChunksOnly(t *testing.T) {
	db := openTestDB(t)
	store := &memory.Bucket{}
	cfg := &config.Config{
		NodeConfig: config.NodeConfig{
			NodeID:  "node-a",
			DataDir: t.TempDir(),
		},
	}

	// Pre-load object storage with 3 chunk files.
	for i := int64(1); i <= 3; i++ {
		record := testRecord(i)
		key, data, err := datastore.MarshalChunk(record, cfg.NodeID)
		if err != nil {
			t.Fatalf("MarshalChunk(%d) error = %v", i, err)
		}
		if _, err := storage.PutBytes(context.Background(), store, key, data); err != nil {
			t.Fatalf("store.Put(%s) error = %v", key, err)
		}
	}

	if confirmed, err := restoreDurable(t.Context(), slog.Default(), db, store, nil, nil); confirmed != 3 || err != nil {
		t.Fatalf("restoreDurable = %d, %v", confirmed, err)
	}

	latestRevision, err := db.LatestRevision()
	if err != nil {
		t.Fatalf("LatestRevision() error = %v", err)
	}
	if latestRevision != 3 {
		t.Fatalf("LatestRevision() = %d, want 3", latestRevision)
	}
	if err := db.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity() error = %v", err)
	}
}

// TestBackfillFromSnapshotAndChunks verifies the full bootstrap replay
// path: a snapshot covering revisions 1–5 is imported first, then chunk
// files for revisions 6–8 are backfilled, producing a contiguous
// revision sequence with no gaps or duplicates.
func TestBackfillFromSnapshotAndChunks(t *testing.T) {
	db := openTestDB(t)
	store := &memory.Bucket{}
	cfg := &config.Config{
		NodeConfig: config.NodeConfig{
			NodeID:  "node-a",
			DataDir: t.TempDir(),
		},
	}

	// Pre-load a snapshot covering revisions 1-5.
	snapshotRecords := make([]*proto.Record, 5)
	for i := int64(1); i <= 5; i++ {
		snapshotRecords[i-1] = testRecord(i)
	}
	snapshotKey, snapshotData := marshalTestSnapshot(t, cfg.NodeID, snapshotRecords)
	if _, err := storage.PutBytes(context.Background(), store, snapshotKey, snapshotData); err != nil {
		t.Fatalf("store.Put(snapshot) error = %v", err)
	}

	snapshotInfo := &datastore.LatestSnapshotInfo{
		Revision: 5,
		Key:      snapshotKey,
		Size:     int64(len(snapshotData)),
		Found:    true,
	}

	// Pre-load chunk files for revisions 6-8.
	for i := int64(6); i <= 8; i++ {
		record := testRecord(i)
		key, data, err := datastore.MarshalChunk(record, cfg.NodeID)
		if err != nil {
			t.Fatalf("MarshalChunk(%d) error = %v", i, err)
		}
		if _, err := storage.PutBytes(context.Background(), store, key, data); err != nil {
			t.Fatalf("store.Put(%s) error = %v", key, err)
		}
	}

	// Revision 5 exists locally, but its value must come from the snapshot.
	stale := testRecord(5)
	stale.Value = []byte("rolled-back")
	if _, err := db.ReplicateRecord(stale); err != nil {
		t.Fatal(err)
	}
	if confirmed, err := restoreDurable(t.Context(), slog.Default(), db, store, snapshotInfo, nil); confirmed != 8 || err != nil {
		t.Fatalf("restoreDurable = %d, %v", confirmed, err)
	}
	if got, err := db.FindRecordByRev(5); err != nil || !bytes.Equal(got.Value, snapshotRecords[4].Value) {
		t.Fatalf("snapshot did not replace tentative record: %v, %v", got, err)
	}

	// Verify all 8 records imported.
	latestRevision, err := db.LatestRevision()
	if err != nil {
		t.Fatalf("LatestRevision() error = %v", err)
	}
	if latestRevision != 8 {
		t.Fatalf("LatestRevision() = %d, want 8", latestRevision)
	}

	// Verify no gaps.
	if err := db.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity() error = %v", err)
	}
}

// openTestDB creates and opens a SQLite database for bootstrap tests.
func openTestDB(t *testing.T) localdb.Database {
	t.Helper()

	db := localdb.New(filepath.Join(t.TempDir(), "test.sqlite3"))
	if err := db.Connect(); err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
	})

	return db
}

// testRecord builds a minimal record suitable for backfill tests.
func testRecord(revision int64) *proto.Record {
	return &proto.Record{
		Revision:       revision,
		Key:            []byte{byte('a' + revision)},
		Created:        true,
		Version:        1,
		CreateRevision: revision,
		CreatedAt:      timestamppb.New(time.Unix(revision, 0).UTC()),
		LeaderId:       "leader-1",
		Value:          []byte{byte('0' + revision)},
	}
}

// marshalTestSnapshot serialises records into the snapshot datafile format,
// returning the object-storage key and raw bytes.
func marshalTestSnapshot(t *testing.T, nodeID string, records []*proto.Record) (string, []byte) {
	t.Helper()

	var buf bytes.Buffer
	w, err := datafile.NewWriter(bufio.NewWriter(&buf), proto.FileKind_KIND_SNAPSHOT, int64(len(records)), nodeID)
	if err != nil {
		t.Fatalf("NewWriter(snapshot) error = %v", err)
	}
	for _, r := range records {
		if err := w.Write(r); err != nil {
			t.Fatalf("Write(rev %d) error = %v", r.Revision, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	lastRevision := records[len(records)-1].GetRevision()
	return datastore.SnapshotKey(lastRevision), buf.Bytes()
}
