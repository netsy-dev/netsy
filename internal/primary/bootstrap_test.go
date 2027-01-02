// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"bufio"
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/podplane/adapters/storage"
	"github.com/podplane/adapters/storage/memory"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/netsy-dev/netsy/v2/internal/datafile"
	"github.com/netsy-dev/netsy/v2/internal/datastore"
	"github.com/netsy-dev/netsy/v2/internal/discovery"
	"github.com/netsy-dev/netsy/v2/internal/proto"
)

// TestBootstrapFirstPrimaryPromotesBootstrapSnapshotBeforeMembersFile checks
// that the first Primary saves the bootstrap snapshot in snapshots/.
func TestBootstrapFirstPrimaryPromotesBootstrapSnapshotBeforeMembersFile(t *testing.T) {
	store := &memory.Bucket{}
	snapshotData := marshalPrimaryTestSnapshot(t, []*proto.Record{
		primaryTestRecord(1),
		primaryTestRecord(2),
	})
	if _, err := storage.PutBytes(t.Context(), store, datastore.BootstrapSnapshotKey, snapshotData); err != nil {
		t.Fatalf("Put(%s) error = %v", datastore.BootstrapSnapshotKey, err)
	}

	srv := newElectionTestServer(t, "test-node")
	srv.storageClient = store
	if err := srv.bootstrap(t.Context(), discovery.NodeRegistration{NodeID: "test-node", PeerAdvertiseAddress: "test:2381"}); err != nil {
		t.Fatalf("bootstrap() error = %v", err)
	}

	if _, err := discovery.ReadMembersFile(context.Background(), store); err != nil {
		t.Fatalf("ReadMembersFile() error = %v", err)
	}
	promoted, _, err := storage.ReadAll(t.Context(), store, datastore.SnapshotKey(2))
	if err != nil {
		t.Fatalf("Get(promoted snapshot) error = %v", err)
	}
	if !bytes.Equal(promoted, snapshotData) {
		t.Fatal("promoted snapshot data differs from bootstrap snapshot data")
	}
}

// TestBootstrapFirstPrimaryDoesNotWriteMembersFileWhenBootstrapSnapshotInvalid
// checks that an invalid snapshot leaves the Cluster uninitialised.
func TestBootstrapFirstPrimaryDoesNotWriteMembersFileWhenBootstrapSnapshotInvalid(t *testing.T) {
	store := &memory.Bucket{}
	_, chunkData, err := datastore.MarshalChunk(primaryTestRecord(1), "node-a")
	if err != nil {
		t.Fatalf("MarshalChunk() error = %v", err)
	}
	if _, err := storage.PutBytes(t.Context(), store, datastore.BootstrapSnapshotKey, chunkData); err != nil {
		t.Fatalf("Put(%s) error = %v", datastore.BootstrapSnapshotKey, err)
	}

	srv := newElectionTestServer(t, "test-node")
	srv.storageClient = store
	if err := srv.bootstrap(t.Context(), discovery.NodeRegistration{NodeID: "test-node", PeerAdvertiseAddress: "test:2381"}); err == nil {
		t.Fatal("bootstrap() succeeded with invalid bootstrap snapshot")
	}
	if _, err := discovery.ReadMembersFile(context.Background(), store); err == nil {
		t.Fatal("members.json was written despite invalid bootstrap snapshot")
	}
}

// marshalPrimaryTestSnapshot encodes Records as a bootstrap Snapshot.
func marshalPrimaryTestSnapshot(t *testing.T, records []*proto.Record) []byte {
	t.Helper()

	var buf bytes.Buffer
	writer, err := datafile.NewWriter(bufio.NewWriter(&buf), proto.FileKind_KIND_SNAPSHOT, int64(len(records)), "node-a")
	if err != nil {
		t.Fatalf("NewWriter(snapshot) error = %v", err)
	}
	for _, record := range records {
		if err := writer.Write(record); err != nil {
			t.Fatalf("Write(snapshot record %d) error = %v", record.GetRevision(), err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("Close(snapshot writer) error = %v", err)
	}

	return buf.Bytes()
}

// primaryTestRecord builds a Record with the reserved _netsy key at Revision 1.
func primaryTestRecord(revision int64) *proto.Record {
	key := string([]byte{byte('a' + revision)})
	if revision == 1 {
		key = "_netsy"
	}
	return &proto.Record{
		Revision:       revision,
		Key:            []byte(key),
		Created:        true,
		Version:        1,
		CreateRevision: revision,
		CreatedAt:      timestamppb.New(time.Unix(revision, 0).UTC()),
		LeaderId:       "leader-1",
		Value:          []byte{byte('0' + revision)},
	}
}
