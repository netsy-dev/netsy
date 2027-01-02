// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/podplane/adapters/coordination"
	"github.com/podplane/adapters/storage"
	"github.com/podplane/adapters/storage/memory"
	"github.com/podplane/s3lect/v3"

	"github.com/netsy-dev/netsy/v2/internal/datastore"
	"github.com/netsy-dev/netsy/v2/internal/discovery"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
)

// newDrainElection prepares an Active Primary with a registration and two buffered Records.
func newDrainElection(t *testing.T, bucket storage.Bucket) (*Election, discovery.NodeRegistration) {
	t.Helper()
	s := newChunkBufferTestServer(t, bucket)
	s.config.NodeID = "node-a"
	s.storageClient = bucket
	reg := discovery.NodeRegistration{NodeID: s.config.NodeID, PeerAdvertiseAddress: "node-a:2381"}
	if err := discovery.WriteNodeRegistration(t.Context(), bucket, &reg); err != nil {
		t.Fatal(err)
	}
	s.addNode(reg, 1)
	for _, rev := range []int64{1, 2} {
		if err := s.chunkBuffer.bufferRecord(t.Context(), testReplicatedRecord(rev, nil)); err != nil {
			t.Fatal(err)
		}
	}
	return &Election{server: s, started: true}, reg
}

// drainBucket captures the Chunk visible when the Primary deletes its registration.
type drainBucket struct {
	memory.Bucket
	chunk []byte
}

// Delete saves the Chunk before removing the registration so a later flush can't mask an early delete.
func (b *drainBucket) Delete(ctx context.Context, key string, opts ...storage.DeleteOption) error {
	data, _, err := storage.ReadAll(ctx, &b.Bucket, datastore.ChunkKey(2))
	if err != nil {
		return err
	}
	b.chunk = data
	return b.Bucket.Delete(ctx, key, opts...)
}

// TestDrainFlushesBeforeDeregistration checks that both Records are durable before the Primary deregisters.
func TestDrainFlushesBeforeDeregistration(t *testing.T) {
	bucket := &drainBucket{}
	election, reg := newDrainElection(t, bucket)
	if err := election.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := discovery.ReadNodeRegistration(t.Context(), bucket, reg.NodeID); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("registration after drain: %v, want not found", err)
	}
	records := decodeChunkRecords(t, bucket.chunk)
	if len(records) != 2 || records[0].Revision != 1 || records[1].Revision != 2 {
		t.Fatalf("Records at deregistration = %v, want Revisions 1 and 2", records)
	}
}

// TestDrainPreservesRegistrationOnFlushFailure checks that a failed upload leaves the Primary registered.
func TestDrainPreservesRegistrationOnFlushFailure(t *testing.T) {
	bucket := &failingPutStore{err: context.DeadlineExceeded}
	election, reg := newDrainElection(t, &bucket.Bucket)
	election.server.chunkBuffer.storageClient = bucket
	if err := election.Drain(t.Context()); !errors.Is(err, bucket.err) {
		t.Fatalf("Drain = %v, want upload error %v", err, bucket.err)
	}
	if got, err := discovery.ReadNodeRegistration(t.Context(), bucket, reg.NodeID); err != nil || got != reg {
		t.Fatalf("registration after failed flush = %+v, %v; want %+v", got, err, reg)
	}
}

// TestDrainPreservesReplacementRegistration checks that a delayed shutdown can't delete a newer registration.
func TestDrainPreservesReplacementRegistration(t *testing.T) {
	bucket := &memory.Bucket{}
	election, reg := newDrainElection(t, bucket)
	if err := discovery.WriteNodeRegistration(t.Context(), bucket, &reg); err != nil {
		t.Fatal(err)
	}
	if err := election.Drain(t.Context()); !errors.Is(err, storage.ErrPreconditionFailed) {
		t.Fatalf("Drain = %v, want version mismatch", err)
	}
	if got, err := discovery.ReadNodeRegistration(t.Context(), bucket, reg.NodeID); err != nil || got != reg {
		t.Fatalf("replacement registration = %+v, %v; want %+v", got, err, reg)
	}
}

// TestHandover checks which Replica the Primary names in its resignation record.
func TestHandover(t *testing.T) {
	for _, tc := range []struct {
		name      string
		committed int64
		want      string
	}{
		{"newest healthy caught-up Replica", 10, "newer"},
		{"only older Replica caught up", 11, "older"},
		{"no eligible Replica", 12, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newElectionTestServer(t, "primary")
			s.state.SetCommitted(tc.committed)
			s.nodeMap.Add(nodeEntry{NodeID: "older", StartTime: 1, LatestRevision: 11, HealthState: nodestate.HealthHealthy, PrimaryState: nodestate.PrimaryReplica})
			s.nodeMap.Add(nodeEntry{NodeID: "newer", StartTime: 2, LatestRevision: 10, HealthState: nodestate.HealthHealthy, PrimaryState: nodestate.PrimaryReplica})
			s.nodeMap.Add(nodeEntry{NodeID: "degraded", StartTime: 3, LatestRevision: 12, HealthState: nodestate.HealthDegraded, PrimaryState: nodestate.PrimaryReplica})
			s.nodeMap.Add(nodeEntry{NodeID: "draining", StartTime: 4, LatestRevision: 12, HealthState: nodestate.HealthHealthy, PrimaryState: nodestate.PrimaryDraining})
			s.nodeMap.Add(nodeEntry{NodeID: "primary", StartTime: 5, LatestRevision: 12, HealthState: nodestate.HealthHealthy, PrimaryState: nodestate.PrimaryReplica})

			store := coordination.FromBucket(s.storageClient)
			lease, err := s3lect.New(s3lect.Options{
				Config: &s3lect.Config{ServerID: s.config.NodeID, LockfileKey: lockfileKey},
				Store:  store,
			})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := lease.Start(ctx); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = lease.Stop() })
			if err := lease.WaitForLeadership(ctx); err != nil {
				t.Fatal(err)
			}
			election := &Election{server: s, lease: lease}
			election.Handover()
			if lease.IsLeader() {
				t.Fatal("Primary did not resign")
			}
			// Handover returns before s3lect finishes writing the resignation.
			if err := lease.Stop(); err != nil {
				t.Fatal(err)
			}
			record, err := store.Get(ctx, lockfileKey)
			if err != nil {
				t.Fatal(err)
			}
			var leader s3lect.LeaderRecord
			if err := json.Unmarshal(record.Value, &leader); err != nil {
				t.Fatal(err)
			}
			if leader.ResignedAt == nil || leader.Successor != tc.want {
				t.Fatalf("resigned at %v with successor %q, want resignation with %q", leader.ResignedAt, leader.Successor, tc.want)
			}
		})
	}
}
