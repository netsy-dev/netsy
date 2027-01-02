// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"bufio"
	"bytes"
	"context"
	"testing"
	"time"

	"log/slog"

	"github.com/podplane/adapters/storage"
	"github.com/podplane/adapters/storage/memory"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/netsy-dev/netsy/v2/internal/datafile"
	pb "github.com/netsy-dev/netsy/v2/internal/proto"
)

// TestDownloadAndReplayFile downloads a chunk file from object storage and
// passes its records to the replay function.
func TestDownloadAndReplayFile(t *testing.T) {
	store := &memory.Bucket{}
	record := &pb.Record{
		Revision:       1,
		Key:            []byte("key"),
		Value:          []byte("value"),
		Created:        true,
		CreateRevision: 1,
		Version:        1,
		CreatedAt:      timestamppb.New(time.Unix(1, 0).UTC()),
		LeaderId:       "leader-1",
	}

	payload := encodeDatastoreTestFile(t, pb.FileKind_KIND_CHUNK, record)
	if _, err := storage.PutBytes(context.Background(), store, ChunkKey(record.GetRevision()), payload); err != nil {
		t.Fatalf("store.Put() error = %v", err)
	}

	var replayed []*pb.Record
	if err := DownloadAndReplayFile(
		context.Background(),
		slog.Default(),
		store,
		ChunkKey(record.GetRevision()),
		pb.FileKind_KIND_CHUNK,
		nil,
		func(r *pb.Record) error {
			replayed = append(replayed, r)
			return nil
		},
	); err != nil {
		t.Fatalf("DownloadAndReplayFile() error = %v", err)
	}

	if len(replayed) != 1 {
		t.Fatalf("replayed %d records, want 1", len(replayed))
	}
	got := replayed[0]
	if string(got.GetKey()) != string(record.GetKey()) {
		t.Fatalf("FindRecordByRev().Key = %q, want %q", got.GetKey(), record.GetKey())
	}
	if string(got.GetValue()) != string(record.GetValue()) {
		t.Fatalf("FindRecordByRev().Value = %q, want %q", got.GetValue(), record.GetValue())
	}
}

// encodeDatastoreTestFile encodes records into a single Netsy file payload for
// datastore import tests.
func encodeDatastoreTestFile(t *testing.T, kind pb.FileKind, records ...*pb.Record) []byte {
	t.Helper()

	buffer := &bytes.Buffer{}
	writer, err := datafile.NewWriter(bufio.NewWriter(buffer), kind, int64(len(records)), "leader-1")
	if err != nil {
		t.Fatalf("NewWriter() error = %v", err)
	}
	for _, record := range records {
		if err := writer.Write(record); err != nil {
			t.Fatalf("Write() error = %v", err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	return buffer.Bytes()
}
