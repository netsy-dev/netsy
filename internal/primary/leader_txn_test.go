// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/podplane/adapters/storage"
	"github.com/podplane/adapters/storage/memory"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"

	"github.com/netsy-dev/netsy/v2/internal/config"
	"github.com/netsy-dev/netsy/v2/internal/datastore"
	"github.com/netsy-dev/netsy/v2/internal/localdb"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
	"github.com/netsy-dev/netsy/v2/internal/proto"
)

// TestLeaderTxnRequiresActivePrimary verifies that client writes are rejected
// while the Primary is still in the Starting state.
func TestLeaderTxnRequiresActivePrimary(t *testing.T) {
	state := nodestate.New(slog.Default())
	srv := newTestServer(t, state, 100, 2)

	if err := state.SetPrimary(nodestate.PrimaryStarting); err != nil {
		t.Fatalf("SetPrimary(Starting) error = %v", err)
	}

	_, _, err := srv.LeaderTxn(context.Background(), &pb.TxnRequest{})
	if err == nil {
		t.Fatal("LeaderTxn() error = nil, want write admission failure")
	}
	if !strings.Contains(err.Error(), "not accepting writes") {
		t.Fatalf("LeaderTxn() error = %v, want write admission failure", err)
	}
}

// TestLeaderTxnRejectsDeniedLeaseBeforeClusterStatePush checks that a denial
// stops writes without triggering storage recovery on an otherwise Active node.
func TestLeaderTxnRejectsDeniedLeaseBeforeClusterStatePush(t *testing.T) {
	state := nodestate.New(slog.Default())
	srv := newTestServer(t, state, time.Second, 2)
	if err := state.SetPrimary(nodestate.PrimaryStarting); err != nil {
		t.Fatal(err)
	}
	if err := state.SetPrimary(nodestate.PrimaryActive); err != nil {
		t.Fatal(err)
	}
	srv.writeLease.term.Load().cancel()
	_, _, err := srv.LeaderTxn(t.Context(), createTxnRequest("key", "value", 0))
	if !errors.Is(err, errWriteLeaseExpired) {
		t.Fatalf("LeaderTxn after denial = %v, want expired lease", err)
	}
	if got := srv.state.Primary(); got != nodestate.PrimaryActive {
		t.Fatalf("denied write triggered recovery: state = %s", got)
	}
}

// TestParseTxnRequest covers the supported etcd operations and malformed requests.
func TestParseTxnRequest(t *testing.T) {
	tests := []struct {
		name        string
		request     *pb.TxnRequest
		expected    *proto.Record
		expectError bool
		errorMsg    string
	}{
		// Valid create operation (compare mod_revision = 0)
		{
			name: "valid_create_operation",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 0,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestPut{
						RequestPut: &pb.PutRequest{
							Key:   []byte("test-key"),
							Value: []byte("test-value"),
							Lease: 123,
						},
					},
				}},
				Failure: []*pb.RequestOp{},
			},
			expected: &proto.Record{
				Key:     []byte("test-key"),
				Value:   []byte("test-value"),
				Lease:   123,
				Created: true,
				Deleted: false,
			},
			expectError: false,
		},
		// Valid update operation (compare mod_revision > 0)
		{
			name: "valid_update_operation",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 5,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestPut{
						RequestPut: &pb.PutRequest{
							Key:   []byte("test-key"),
							Value: []byte("updated-value"),
							Lease: 456,
						},
					},
				}},
				Failure: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestRange{
						RequestRange: &pb.RangeRequest{
							Key: []byte("test-key"),
						},
					},
				}},
			},
			expected: &proto.Record{
				Key:     []byte("test-key"),
				Value:   []byte("updated-value"),
				Lease:   456,
				Created: false,
				Deleted: false,
			},
			expectError: false,
		},
		// Valid delete operation
		{
			name: "valid_delete_operation",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 3,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestDeleteRange{
						RequestDeleteRange: &pb.DeleteRangeRequest{
							Key: []byte("test-key"),
						},
					},
				}},
				Failure: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestRange{
						RequestRange: &pb.RangeRequest{
							Key: []byte("test-key"),
						},
					},
				}},
			},
			expected: &proto.Record{
				Key:     []byte("test-key"),
				Value:   nil,
				Created: false,
				Deleted: true,
			},
			expectError: false,
		},
		// Valid: Create with a failure operation
		{
			name: "create_with_failure",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("new-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 0,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestPut{
						RequestPut: &pb.PutRequest{
							Key:   []byte("new-key"),
							Value: []byte("new-value"),
						},
					},
				}},
				Failure: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestRange{
						RequestRange: &pb.RangeRequest{
							Key: []byte("new-key"),
						},
					},
				}},
			},
			expected: &proto.Record{
				Key:     []byte("new-key"),
				Value:   []byte("new-value"),
				Lease:   0,
				Created: true,
				Deleted: false,
			},
			expectError: false,
		},
		// Invalid: Missing compare
		{
			name: "missing_compare",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestPut{
						RequestPut: &pb.PutRequest{
							Key:   []byte("test-key"),
							Value: []byte("test-value"),
						},
					},
				}},
			},
			expectError: true,
			errorMsg:    "invalid request - missing required fields",
		},
		// Invalid: Multiple compare operations
		{
			name: "multiple_compare",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{
					{
						Key:    []byte("key1"),
						Target: pb.Compare_MOD,
						Result: pb.Compare_EQUAL,
						TargetUnion: &pb.Compare_ModRevision{
							ModRevision: 0,
						},
					},
					{
						Key:    []byte("key2"),
						Target: pb.Compare_MOD,
						Result: pb.Compare_EQUAL,
						TargetUnion: &pb.Compare_ModRevision{
							ModRevision: 0,
						},
					},
				},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestPut{
						RequestPut: &pb.PutRequest{
							Key:   []byte("key1"),
							Value: []byte("value1"),
						},
					},
				}},
			},
			expectError: true,
			errorMsg:    "invalid request - missing required fields",
		},
		// Invalid: Missing success operation
		{
			name: "missing_success",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 0,
					},
				}},
				Success: []*pb.RequestOp{},
			},
			expectError: true,
			errorMsg:    "invalid request - missing required fields",
		},
		// Invalid: Multiple success operations
		{
			name: "multiple_success",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 0,
					},
				}},
				Success: []*pb.RequestOp{
					{
						Request: &pb.RequestOp_RequestPut{
							RequestPut: &pb.PutRequest{
								Key:   []byte("test-key"),
								Value: []byte("value1"),
							},
						},
					},
					{
						Request: &pb.RequestOp_RequestPut{
							RequestPut: &pb.PutRequest{
								Key:   []byte("test-key"),
								Value: []byte("value2"),
							},
						},
					},
				},
			},
			expectError: true,
			errorMsg:    "invalid request - missing required fields",
		},
		// Invalid: Multiple failure operations
		{
			name: "multiple_failure",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 5,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestPut{
						RequestPut: &pb.PutRequest{
							Key:   []byte("test-key"),
							Value: []byte("test-value"),
						},
					},
				}},
				Failure: []*pb.RequestOp{
					{
						Request: &pb.RequestOp_RequestRange{
							RequestRange: &pb.RangeRequest{
								Key: []byte("test-key"),
							},
						},
					},
					{
						Request: &pb.RequestOp_RequestRange{
							RequestRange: &pb.RangeRequest{
								Key: []byte("test-key"),
							},
						},
					},
				},
			},
			expectError: true,
			errorMsg:    "invalid request - missing required fields",
		},
		// Invalid: Wrong compare target
		{
			name: "wrong_compare_target",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_VERSION,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 0,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestPut{
						RequestPut: &pb.PutRequest{
							Key:   []byte("test-key"),
							Value: []byte("test-value"),
						},
					},
				}},
			},
			expectError: true,
			errorMsg:    "invalid request - missing required fields",
		},
		// Invalid: Wrong compare result
		{
			name: "wrong_compare_result",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_GREATER,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 0,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestPut{
						RequestPut: &pb.PutRequest{
							Key:   []byte("test-key"),
							Value: []byte("test-value"),
						},
					},
				}},
			},
			expectError: true,
			errorMsg:    "invalid request - missing required fields",
		},
		// Invalid: Key mismatch between compare and success put
		{
			name: "key_mismatch_put",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("compare-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 0,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestPut{
						RequestPut: &pb.PutRequest{
							Key:   []byte("different-key"),
							Value: []byte("test-value"),
						},
					},
				}},
			},
			expectError: true,
			errorMsg:    "invalid request - key mismatch between compare and success operations",
		},
		// Invalid: Key mismatch between compare and success delete
		{
			name: "key_mismatch_delete",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("compare-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 5,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestDeleteRange{
						RequestDeleteRange: &pb.DeleteRangeRequest{
							Key: []byte("different-key"),
						},
					},
				}},
			},
			expectError: true,
			errorMsg:    "invalid request - key mismatch between compare and success operations",
		},
		// Invalid: Key mismatch between compare and failure operations
		{
			name: "key_mismatch_failure",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("compare-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 5,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestPut{
						RequestPut: &pb.PutRequest{
							Key:   []byte("compare-key"),
							Value: []byte("test-value"),
						},
					},
				}},
				Failure: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestRange{
						RequestRange: &pb.RangeRequest{
							Key: []byte("different-key"),
						},
					},
				}},
			},
			expectError: true,
			errorMsg:    "invalid request - key mismatch between compare and failure operations",
		},
		// Invalid: PrevKv in success put
		{
			name: "prevkv_in_put",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 0,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestPut{
						RequestPut: &pb.PutRequest{
							Key:    []byte("test-key"),
							Value:  []byte("test-value"),
							PrevKv: true,
						},
					},
				}},
			},
			expectError: true,
			errorMsg:    "invalid request - prevKv not supported for success put operations",
		},
		// Invalid: PrevKv in success delete
		{
			name: "prevkv_in_delete",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 5,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestDeleteRange{
						RequestDeleteRange: &pb.DeleteRangeRequest{
							Key:    []byte("test-key"),
							PrevKv: true,
						},
					},
				}},
			},
			expectError: true,
			errorMsg:    "invalid request - prevKv not supported for success delete operations",
		},
		// Invalid: RangeEnd in failure range
		{
			name: "rangeend_in_failure",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 5,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestPut{
						RequestPut: &pb.PutRequest{
							Key:   []byte("test-key"),
							Value: []byte("test-value"),
						},
					},
				}},
				Failure: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestRange{
						RequestRange: &pb.RangeRequest{
							Key:      []byte("test-key"),
							RangeEnd: []byte("test-key-end"),
						},
					},
				}},
			},
			expectError: true,
			errorMsg:    "invalid request - rangeEnd not supported for failure range operations",
		},
		// Valid delete operation (this was incorrectly marked as invalid in previous version)
		{
			name: "valid_delete_with_failure",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 5,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestDeleteRange{
						RequestDeleteRange: &pb.DeleteRangeRequest{
							Key: []byte("test-key"),
						},
					},
				}},
				Failure: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestRange{
						RequestRange: &pb.RangeRequest{
							Key: []byte("test-key"),
						},
					},
				}},
			},
			expected: &proto.Record{
				Key:     []byte("test-key"),
				Value:   nil,
				Created: false,
				Deleted: true,
			},
			expectError: false,
		},
		// Invalid: Indeterminate request - delete with mod_revision = 0
		{
			name: "indeterminate_delete_zero_revision",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 0,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestDeleteRange{
						RequestDeleteRange: &pb.DeleteRangeRequest{
							Key: []byte("test-key"),
						},
					},
				}},
			},
			expectError: true,
			errorMsg:    ErrUnsupported.Error(),
		},
		// Edge case: Create with empty value
		{
			name: "create_empty_value",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 0,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestPut{
						RequestPut: &pb.PutRequest{
							Key:   []byte("test-key"),
							Value: []byte(""),
						},
					},
				}},
			},
			expected: &proto.Record{
				Key:     []byte("test-key"),
				Value:   []byte(""),
				Lease:   0,
				Created: true,
				Deleted: false,
			},
			expectError: false,
		},
		// Edge case: Create with nil value
		{
			name: "create_nil_value",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 0,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestPut{
						RequestPut: &pb.PutRequest{
							Key:   []byte("test-key"),
							Value: nil,
						},
					},
				}},
			},
			expected: &proto.Record{
				Key:     []byte("test-key"),
				Value:   nil,
				Lease:   0,
				Created: true,
				Deleted: false,
			},
			expectError: false,
		},
		// Edge case: Empty key
		{
			name: "empty_key",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte(""),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 0,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestPut{
						RequestPut: &pb.PutRequest{
							Key:   []byte(""),
							Value: []byte("test-value"),
						},
					},
				}},
			},
			expected: &proto.Record{
				Key:     []byte(""),
				Value:   []byte("test-value"),
				Lease:   0,
				Created: true,
				Deleted: false,
			},
			expectError: false,
		},
		// Invalid: Failure operation with nil range request (regression test for nil pointer dereference)
		{
			name: "failure_with_nil_range_request",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 5,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestPut{
						RequestPut: &pb.PutRequest{
							Key:   []byte("test-key"),
							Value: []byte("test-value"),
						},
					},
				}},
				Failure: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestPut{
						RequestPut: &pb.PutRequest{
							Key:   []byte("test-key"),
							Value: []byte("failure-value"),
						},
					},
				}},
			},
			expectError: true,
			errorMsg:    "invalid request - failure operation must contain a range request",
		},
		// Invalid: Success operation with nil put request (regression test for potential nil pointer dereference)
		{
			name: "success_with_nil_put_request",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 0,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestRange{
						RequestRange: &pb.RangeRequest{
							Key: []byte("test-key"),
						},
					},
				}},
			},
			expectError: true,
			errorMsg:    ErrUnsupported.Error(),
		},
		// Invalid: Success operation with nil delete request (regression test for potential nil pointer dereference)
		{
			name: "success_with_nil_delete_request",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 5,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestRange{
						RequestRange: &pb.RangeRequest{
							Key: []byte("test-key"),
						},
					},
				}},
				Failure: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestRange{
						RequestRange: &pb.RangeRequest{
							Key: []byte("test-key"),
						},
					},
				}},
			},
			expectError: true,
			errorMsg:    ErrUnsupported.Error(),
		},
		// Invalid: Success operation is neither put nor delete
		{
			name: "invalid_success_operation",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 0,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestRange{
						RequestRange: &pb.RangeRequest{
							Key: []byte("test-key"),
						},
					},
				}},
			},
			expectError: true,
			errorMsg:    ErrUnsupported.Error(),
		},
		// Invalid: Update with zero mod revision (indeterminate)
		{
			name: "update_zero_revision",
			request: &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key:    []byte("test-key"),
					Target: pb.Compare_MOD,
					Result: pb.Compare_EQUAL,
					TargetUnion: &pb.Compare_ModRevision{
						ModRevision: 0,
					},
				}},
				Success: []*pb.RequestOp{{
					Request: &pb.RequestOp_RequestPut{
						RequestPut: &pb.PutRequest{
							Key:   []byte("test-key"),
							Value: []byte("test-value"),
						},
					},
				}},
			},
			expected: &proto.Record{
				Key:     []byte("test-key"),
				Value:   []byte("test-value"),
				Lease:   0,
				Created: true, // This is actually create, not update
				Deleted: false,
			},
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := ParseTxnRequest(tt.request)

			if tt.expectError {
				if err == nil {
					t.Errorf("ParseTxnRequest() expected error but got none")
					return
				}
				if tt.errorMsg != "" && !strings.Contains(err.Error(), tt.errorMsg) {
					t.Errorf("ParseTxnRequest() error = %v, want error containing %v", err.Error(), tt.errorMsg)
				}
				return
			}

			if err != nil {
				t.Errorf("ParseTxnRequest() unexpected error = %v", err)
				return
			}

			if result == nil {
				t.Errorf("ParseTxnRequest() returned nil result")
				return
			}

			// Compare the result with expected
			if string(result.Key) != string(tt.expected.Key) {
				t.Errorf("ParseTxnRequest() key = %v, want %v", string(result.Key), string(tt.expected.Key))
			}
			if string(result.Value) != string(tt.expected.Value) {
				t.Errorf("ParseTxnRequest() value = %v, want %v", string(result.Value), string(tt.expected.Value))
			}
			if result.Lease != tt.expected.Lease {
				t.Errorf("ParseTxnRequest() lease = %v, want %v", result.Lease, tt.expected.Lease)
			}
			if result.Created != tt.expected.Created {
				t.Errorf("ParseTxnRequest() created = %v, want %v", result.Created, tt.expected.Created)
			}
			if result.Deleted != tt.expected.Deleted {
				t.Errorf("ParseTxnRequest() deleted = %v, want %v", result.Deleted, tt.expected.Deleted)
			}
		})
	}
}

// TestBuildTxnResponse checks how writes and failed comparisons map to etcd responses.
func TestBuildTxnResponse(t *testing.T) {
	tests := []struct {
		name        string
		record      *proto.Record
		rangeResp   *pb.RangeResponse
		expected    *pb.TxnResponse
		expectError bool
		errorMsg    string
	}{
		// Case 1: Range response provided (failure case)
		{
			name: "range_response_failure",
			record: &proto.Record{
				Revision: 100,
				Key:      []byte("test-key"),
				Value:    []byte("test-value"),
			},
			rangeResp: &pb.RangeResponse{
				Header: &pb.ResponseHeader{
					Revision: 99,
				},
				Kvs: []*mvccpb.KeyValue{
					{
						Key:            []byte("test-key"),
						Value:          []byte("existing-value"),
						ModRevision:    99,
						CreateRevision: 50,
						Version:        5,
					},
				},
				Count: 1,
			},
			expected: &pb.TxnResponse{
				Header: &pb.ResponseHeader{
					Revision: 99,
				},
				Succeeded: false,
				Responses: []*pb.ResponseOp{
					{
						Response: &pb.ResponseOp_ResponseRange{
							ResponseRange: &pb.RangeResponse{
								Header: &pb.ResponseHeader{
									Revision: 99,
								},
								Kvs: []*mvccpb.KeyValue{
									{
										Key:            []byte("test-key"),
										Value:          []byte("existing-value"),
										ModRevision:    99,
										CreateRevision: 50,
										Version:        5,
									},
								},
								Count: 1,
							},
						},
					},
				},
			},
			expectError: false,
		},
		// Case 2: Delete operation (record.Deleted = true)
		{
			name: "delete_operation_success",
			record: &proto.Record{
				Revision: 150,
				Key:      []byte("delete-key"),
				Value:    nil,
				Deleted:  true,
			},
			rangeResp: nil,
			expected: &pb.TxnResponse{
				Header: &pb.ResponseHeader{
					Revision: 150,
				},
				Succeeded: true,
				Responses: []*pb.ResponseOp{
					{
						Response: &pb.ResponseOp_ResponseDeleteRange{
							ResponseDeleteRange: &pb.DeleteRangeResponse{
								Header: &pb.ResponseHeader{
									Revision: 150,
								},
								Deleted: 1,
							},
						},
					},
				},
			},
			expectError: false,
		},
		// Case 3: Create operation
		{
			name: "put_operation_success",
			record: &proto.Record{
				Revision: 200,
				Key:      []byte("put-key"),
				Value:    []byte("put-value"),
				Created:  true,
				Deleted:  false,
			},
			rangeResp: nil,
			expected: &pb.TxnResponse{
				Header: &pb.ResponseHeader{
					Revision: 200,
				},
				Succeeded: true,
				Responses: []*pb.ResponseOp{
					{
						Response: &pb.ResponseOp_ResponsePut{
							ResponsePut: &pb.PutResponse{
								Header: &pb.ResponseHeader{
									Revision: 200,
								},
							},
						},
					},
				},
			},
			expectError: false,
		},
		// Case 4: Update operation (Created=false, Deleted=false)
		{
			name: "update_operation_success",
			record: &proto.Record{
				Revision: 250,
				Key:      []byte("update-key"),
				Value:    []byte("updated-value"),
				Created:  false,
				Deleted:  false,
				Lease:    456,
			},
			rangeResp: nil,
			expected: &pb.TxnResponse{
				Header: &pb.ResponseHeader{
					Revision: 250,
				},
				Succeeded: true,
				Responses: []*pb.ResponseOp{
					{
						Response: &pb.ResponseOp_ResponsePut{
							ResponsePut: &pb.PutResponse{
								Header: &pb.ResponseHeader{
									Revision: 250,
								},
							},
						},
					},
				},
			},
			expectError: false,
		},
		// Case 5: Empty range response (no kvs)
		{
			name: "empty_range_response",
			record: &proto.Record{
				Revision: 75,
				Key:      []byte("nonexistent-key"),
			},
			rangeResp: &pb.RangeResponse{
				Header: &pb.ResponseHeader{
					Revision: 74,
				},
				Kvs:   []*mvccpb.KeyValue{},
				Count: 0,
			},
			expected: &pb.TxnResponse{
				Header: &pb.ResponseHeader{
					Revision: 74,
				},
				Succeeded: false,
				Responses: []*pb.ResponseOp{
					{
						Response: &pb.ResponseOp_ResponseRange{
							ResponseRange: &pb.RangeResponse{
								Header: &pb.ResponseHeader{
									Revision: 74,
								},
								Kvs:   []*mvccpb.KeyValue{},
								Count: 0,
							},
						},
					},
				},
			},
			expectError: false,
		},
		// Case 6: Zero revision
		{
			name: "zero_revision",
			record: &proto.Record{
				Revision: 0,
				Key:      []byte("zero-key"),
				Value:    []byte("zero-value"),
				Created:  true,
			},
			rangeResp: nil,
			expected: &pb.TxnResponse{
				Header: &pb.ResponseHeader{
					Revision: 0,
				},
				Succeeded: true,
				Responses: []*pb.ResponseOp{
					{
						Response: &pb.ResponseOp_ResponsePut{
							ResponsePut: &pb.PutResponse{
								Header: &pb.ResponseHeader{
									Revision: 0,
								},
							},
						},
					},
				},
			},
			expectError: false,
		},
		// Case 7: High revision number
		{
			name: "high_revision",
			record: &proto.Record{
				Revision: 9223372036854775807, // max int64
				Key:      []byte("high-key"),
				Value:    []byte("high-value"),
			},
			rangeResp: nil,
			expected: &pb.TxnResponse{
				Header: &pb.ResponseHeader{
					Revision: 9223372036854775807,
				},
				Succeeded: true,
				Responses: []*pb.ResponseOp{
					{
						Response: &pb.ResponseOp_ResponsePut{
							ResponsePut: &pb.PutResponse{
								Header: &pb.ResponseHeader{
									Revision: 9223372036854775807,
								},
							},
						},
					},
				},
			},
			expectError: false,
		},
		// Case 8: Delete with empty key
		{
			name: "delete_empty_key",
			record: &proto.Record{
				Revision: 123,
				Key:      []byte(""),
				Value:    nil,
				Deleted:  true,
			},
			rangeResp: nil,
			expected: &pb.TxnResponse{
				Header: &pb.ResponseHeader{
					Revision: 123,
				},
				Succeeded: true,
				Responses: []*pb.ResponseOp{
					{
						Response: &pb.ResponseOp_ResponseDeleteRange{
							ResponseDeleteRange: &pb.DeleteRangeResponse{
								Header: &pb.ResponseHeader{
									Revision: 123,
								},
								Deleted: 1,
							},
						},
					},
				},
			},
			expectError: false,
		},
		// Case 9: Put with empty value
		{
			name: "put_empty_value",
			record: &proto.Record{
				Revision: 300,
				Key:      []byte("empty-value-key"),
				Value:    []byte(""),
				Created:  true,
			},
			rangeResp: nil,
			expected: &pb.TxnResponse{
				Header: &pb.ResponseHeader{
					Revision: 300,
				},
				Succeeded: true,
				Responses: []*pb.ResponseOp{
					{
						Response: &pb.ResponseOp_ResponsePut{
							ResponsePut: &pb.PutResponse{
								Header: &pb.ResponseHeader{
									Revision: 300,
								},
							},
						},
					},
				},
			},
			expectError: false,
		},
		// Case 10: Put with nil value
		{
			name: "put_nil_value",
			record: &proto.Record{
				Revision: 350,
				Key:      []byte("nil-value-key"),
				Value:    nil,
				Created:  true,
			},
			rangeResp: nil,
			expected: &pb.TxnResponse{
				Header: &pb.ResponseHeader{
					Revision: 350,
				},
				Succeeded: true,
				Responses: []*pb.ResponseOp{
					{
						Response: &pb.ResponseOp_ResponsePut{
							ResponsePut: &pb.PutResponse{
								Header: &pb.ResponseHeader{
									Revision: 350,
								},
							},
						},
					},
				},
			},
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := BuildTxnResponse(tt.record, tt.rangeResp)

			if tt.expectError {
				if err == nil {
					t.Errorf("BuildTxnResponse() expected error but got none")
					return
				}
				if tt.errorMsg != "" && !strings.Contains(err.Error(), tt.errorMsg) {
					t.Errorf("BuildTxnResponse() error = %v, want error containing %v", err.Error(), tt.errorMsg)
				}
				return
			}

			if err != nil {
				t.Errorf("BuildTxnResponse() unexpected error = %v", err)
				return
			}

			if result == nil {
				t.Errorf("BuildTxnResponse() returned nil result")
				return
			}

			// Compare header
			if result.Header == nil {
				t.Errorf("BuildTxnResponse() header is nil")
				return
			}
			if result.Header.Revision != tt.expected.Header.Revision {
				t.Errorf("BuildTxnResponse() header revision = %v, want %v", result.Header.Revision, tt.expected.Header.Revision)
			}

			// Compare succeeded flag
			if result.Succeeded != tt.expected.Succeeded {
				t.Errorf("BuildTxnResponse() succeeded = %v, want %v", result.Succeeded, tt.expected.Succeeded)
			}

			// Compare responses length
			if len(result.Responses) != len(tt.expected.Responses) {
				t.Errorf("BuildTxnResponse() responses length = %v, want %v", len(result.Responses), len(tt.expected.Responses))
				return
			}

			// Compare response content
			if len(result.Responses) > 0 {
				actualResp := result.Responses[0]
				expectedResp := tt.expected.Responses[0]

				// Check range response
				if expectedResp.GetResponseRange() != nil {
					actualRange := actualResp.GetResponseRange()
					expectedRange := expectedResp.GetResponseRange()
					if actualRange == nil {
						t.Errorf("BuildTxnResponse() expected range response but got nil")
						return
					}
					if actualRange.Header.Revision != expectedRange.Header.Revision {
						t.Errorf("BuildTxnResponse() range response revision = %v, want %v", actualRange.Header.Revision, expectedRange.Header.Revision)
					}
					if actualRange.Count != expectedRange.Count {
						t.Errorf("BuildTxnResponse() range response count = %v, want %v", actualRange.Count, expectedRange.Count)
					}
					if len(actualRange.Kvs) != len(expectedRange.Kvs) {
						t.Errorf("BuildTxnResponse() range response kvs length = %v, want %v", len(actualRange.Kvs), len(expectedRange.Kvs))
					}
				}

				// Check delete response
				if expectedResp.GetResponseDeleteRange() != nil {
					actualDelete := actualResp.GetResponseDeleteRange()
					expectedDelete := expectedResp.GetResponseDeleteRange()
					if actualDelete == nil {
						t.Errorf("BuildTxnResponse() expected delete response but got nil")
						return
					}
					if actualDelete.Header.Revision != expectedDelete.Header.Revision {
						t.Errorf("BuildTxnResponse() delete response revision = %v, want %v", actualDelete.Header.Revision, expectedDelete.Header.Revision)
					}
					if actualDelete.Deleted != expectedDelete.Deleted {
						t.Errorf("BuildTxnResponse() delete response deleted count = %v, want %v", actualDelete.Deleted, expectedDelete.Deleted)
					}
				}

				// Check put response
				if expectedResp.GetResponsePut() != nil {
					actualPut := actualResp.GetResponsePut()
					expectedPut := expectedResp.GetResponsePut()
					if actualPut == nil {
						t.Errorf("BuildTxnResponse() expected put response but got nil")
						return
					}
					if actualPut.Header.Revision != expectedPut.Header.Revision {
						t.Errorf("BuildTxnResponse() put response revision = %v, want %v", actualPut.Header.Revision, expectedPut.Header.Revision)
					}
				}
			}
		})
	}
}

// TestAmbiguousCommitTransitionsToDraining verifies that when a synchronous
// object storage write succeeds but the SQLite commit fails, the Primary
// transitions to Draining to prevent further writes.
func TestAmbiguousCommitTransitionsToDraining(t *testing.T) {
	rawDB := openPrimaryTestDB(t)
	failingDB := localdb.NewFailingDB(rawDB)
	store := &memory.Bucket{}
	state := nodestate.New(slog.Default())
	cfg := &config.Config{
		NodeConfig: config.NodeConfig{
			NodeID:  "node-a",
			DataDir: t.TempDir(),
		},
		ClusterConfig: config.ClusterConfig{
			Replication: config.ReplicationConfig{
				Quorum:      intPtr(0),
				ChunkBuffer: config.ChunkBufferConfig{},
			},
		},
	}

	if err := state.SetPrimary(nodestate.PrimaryStarting); err != nil {
		t.Fatalf("SetPrimary(Starting) error = %v", err)
	}
	if err := state.SetPrimary(nodestate.PrimaryActive); err != nil {
		t.Fatalf("SetPrimary(Active) error = %v", err)
	}

	srv := &Server{
		writeLease:           heldLease(),
		logger:               slog.Default(),
		config:               cfg,
		db:                   failingDB,
		storageClient:        store,
		state:                state,
		replicas:             NewReplicas(),
		followStreams:        make(map[string]*followSession),
		leaderTxnGate:        make(chan struct{}, 1),
		quorumReceiptTimeout: time.Second,
	}
	srv.chunkBuffer = newChunkBuffer(slog.Default(), state, store, cfg.NodeID, 0, 0, nil, srv.writeLease)
	if err := srv.initializeRevisionCounter(); err != nil {
		t.Fatalf("initializeRevisionCounter() error = %v", err)
	}

	// First write succeeds normally.
	req1 := createTxnRequest("key-1", "value-1", 0)
	_, _, err := srv.LeaderTxn(context.Background(), req1)
	if err != nil {
		t.Fatalf("first LeaderTxn error = %v", err)
	}

	// Enable commit failure — S3 write will succeed, SQLite commit will fail.
	failingDB.SetFailCommit(true)

	req2 := createTxnRequest("key-2", "value-2", 0)
	_, _, err = srv.LeaderTxn(context.Background(), req2)
	if err == nil {
		t.Fatal("second LeaderTxn should fail with ambiguous commit")
	}

	// Primary should have transitioned to Draining.
	if state.Primary() != nodestate.PrimaryDraining {
		t.Fatalf("Primary state = %s, want Draining", state.Primary())
	}

	// Further writes should be rejected.
	failingDB.SetFailCommit(false)
	req3 := createTxnRequest("key-3", "value-3", 0)
	_, _, err = srv.LeaderTxn(context.Background(), req3)
	if err == nil {
		t.Fatal("LeaderTxn should reject writes in Draining state")
	}
	if !strings.Contains(err.Error(), "not accepting writes") {
		t.Fatalf("expected write rejection error, got: %v", err)
	}
}

// TestLeaderTxnObjectStorageWriteIgnoresClientCancellation verifies that the
// synchronous object storage write uses a server-owned context instead of the
// client RPC context. If the client cancels while the Primary is committing a
// transaction, the Primary must still finish the durable write instead of
// treating it as failed and demoting itself.
func TestLeaderTxnObjectStorageWriteIgnoresClientCancellation(t *testing.T) {
	state := nodestate.New(slog.Default())
	if err := state.SetPrimary(nodestate.PrimaryStarting); err != nil {
		t.Fatalf("SetPrimary(Starting) error = %v", err)
	}
	if err := state.SetPrimary(nodestate.PrimaryActive); err != nil {
		t.Fatalf("SetPrimary(Active) error = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	store := &cancelDuringPutStore{cancel: cancel}
	cfg := &config.Config{
		NodeConfig: config.NodeConfig{
			NodeID:  "node-a",
			DataDir: t.TempDir(),
		},
		ClusterConfig: config.ClusterConfig{
			Replication: config.ReplicationConfig{
				Quorum:      intPtr(0),
				ChunkBuffer: config.ChunkBufferConfig{},
			},
		},
	}
	srv := &Server{
		writeLease:           heldLease(),
		logger:               slog.Default(),
		config:               cfg,
		db:                   openPrimaryTestDB(t),
		storageClient:        store,
		state:                state,
		replicas:             NewReplicas(),
		followStreams:        make(map[string]*followSession),
		leaderTxnGate:        make(chan struct{}, 1),
		quorumReceiptTimeout: time.Second,
	}
	srv.chunkBuffer = newChunkBuffer(slog.Default(), state, store, cfg.NodeID, 0, 0, nil, srv.writeLease)
	if err := srv.initializeRevisionCounter(); err != nil {
		t.Fatalf("initializeRevisionCounter() error = %v", err)
	}

	_, _, err := srv.LeaderTxn(ctx, createTxnRequest("key-1", "value-1", 0))
	if err != nil {
		t.Fatalf("LeaderTxn() error = %v", err)
	}
	if state.Primary() != nodestate.PrimaryActive {
		t.Fatalf("Primary state = %s, want Active", state.Primary())
	}
}

// TestLeaderTxnSyncWriteFlushesBufferedRecords verifies that a synchronous
// write uploads records still buffered from earlier quorum writes in the same
// chunk as its own record, so they reach object storage with one upload
// instead of after the age threshold.
func TestLeaderTxnSyncWriteFlushesBufferedRecords(t *testing.T) {
	state := nodestate.New(slog.Default())
	if err := state.SetPrimary(nodestate.PrimaryStarting); err != nil {
		t.Fatalf("SetPrimary(Starting) error = %v", err)
	}
	if err := state.SetPrimary(nodestate.PrimaryActive); err != nil {
		t.Fatalf("SetPrimary(Active) error = %v", err)
	}

	store := &memory.Bucket{}
	cfg := &config.Config{
		NodeConfig: config.NodeConfig{
			NodeID:  "node-a",
			DataDir: t.TempDir(),
		},
		ClusterConfig: config.ClusterConfig{
			Replication: config.ReplicationConfig{
				Quorum:      intPtr(-1),
				ChunkBuffer: config.ChunkBufferConfig{},
			},
		},
	}
	db := openPrimaryTestDB(t)
	srv := &Server{
		writeLease:           heldLease(),
		logger:               slog.Default(),
		config:               cfg,
		db:                   db,
		storageClient:        store,
		state:                state,
		replicas:             NewReplicas(),
		followStreams:        make(map[string]*followSession),
		leaderTxnGate:        make(chan struct{}, 1),
		quorumReceiptTimeout: time.Second,
	}
	srv.chunkBuffer = newChunkBuffer(slog.Default(), state, store, cfg.NodeID, 0, time.Hour, nil, srv.writeLease)

	// Revision 1 was committed by quorum and is still only in the buffer.
	buffered := testReplicatedRecord(1, nil)
	if _, err := db.ReplicateTentativeRecord(buffered, 0); err != nil {
		t.Fatalf("ReplicateTentativeRecord() error = %v", err)
	}
	if err := srv.chunkBuffer.bufferRecord(context.Background(), buffered); err != nil {
		t.Fatalf("bufferRecord() error = %v", err)
	}
	if err := srv.initializeRevisionCounter(); err != nil {
		t.Fatalf("initializeRevisionCounter() error = %v", err)
	}

	// No Healthy Replicas, so this write falls back to a synchronous write.
	if _, _, err := srv.LeaderTxn(context.Background(), createTxnRequest("key-2", "value-2", 0)); err != nil {
		t.Fatalf("LeaderTxn() error = %v", err)
	}

	data, _, err := storage.ReadAll(context.Background(), store, datastore.ChunkKey(2))
	if err != nil {
		t.Fatalf("Get(chunk 2) error = %v", err)
	}
	records := decodeChunkRecords(t, data)
	if len(records) != 2 || records[0].GetRevision() != 1 || records[1].GetRevision() != 2 {
		t.Fatalf("chunk 2 holds %d records, want revisions [1 2]", len(records))
	}
	if got := len(srv.chunkBuffer.records); got != 0 {
		t.Fatalf("buffered records after sync write = %d, want 0", got)
	}
}

// TestLeaderTxnSyncWriteFailureKeepsBufferedRecords verifies that when the
// combined chunk upload fails, the buffered quorum records stay buffered for a
// later flush instead of being dropped.
func TestLeaderTxnSyncWriteFailureKeepsBufferedRecords(t *testing.T) {
	state := nodestate.New(slog.Default())
	if err := state.SetPrimary(nodestate.PrimaryStarting); err != nil {
		t.Fatalf("SetPrimary(Starting) error = %v", err)
	}
	if err := state.SetPrimary(nodestate.PrimaryActive); err != nil {
		t.Fatalf("SetPrimary(Active) error = %v", err)
	}

	store := &failingPutStore{err: errors.New("upload failed")}
	cfg := &config.Config{
		NodeConfig: config.NodeConfig{
			NodeID:  "node-a",
			DataDir: t.TempDir(),
		},
		ClusterConfig: config.ClusterConfig{
			Replication: config.ReplicationConfig{
				Quorum:      intPtr(-1),
				ChunkBuffer: config.ChunkBufferConfig{},
			},
		},
	}
	db := openPrimaryTestDB(t)
	srv := &Server{
		writeLease:           heldLease(),
		logger:               slog.Default(),
		config:               cfg,
		db:                   db,
		storageClient:        store,
		state:                state,
		replicas:             NewReplicas(),
		followStreams:        make(map[string]*followSession),
		leaderTxnGate:        make(chan struct{}, 1),
		quorumReceiptTimeout: time.Second,
	}
	srv.chunkBuffer = newChunkBuffer(slog.Default(), state, store, cfg.NodeID, 0, time.Hour, nil, srv.writeLease)

	buffered := testReplicatedRecord(1, nil)
	if _, err := db.ReplicateTentativeRecord(buffered, 0); err != nil {
		t.Fatalf("ReplicateTentativeRecord() error = %v", err)
	}
	if err := srv.chunkBuffer.bufferRecord(context.Background(), buffered); err != nil {
		t.Fatalf("bufferRecord() error = %v", err)
	}
	if err := srv.initializeRevisionCounter(); err != nil {
		t.Fatalf("initializeRevisionCounter() error = %v", err)
	}

	if _, _, err := srv.LeaderTxn(context.Background(), createTxnRequest("key-2", "value-2", 0)); err == nil {
		t.Fatal("LeaderTxn() error = nil, want upload failure")
	}

	srv.chunkBuffer.mu.Lock()
	defer srv.chunkBuffer.mu.Unlock()
	if len(srv.chunkBuffer.records) != 1 || srv.chunkBuffer.records[0].GetRevision() != 1 {
		t.Fatalf("buffered records after failed sync write = %d, want revision 1 still buffered", len(srv.chunkBuffer.records))
	}
	if srv.chunkBuffer.flushing {
		t.Fatal("chunk buffer still marked flushing after failed sync write")
	}
}

// storedThenFailedStore reports its first successful write as failed, like
// an upload that reached object storage but whose response was lost. The
// next transientFailures writes then fail without storing anything.
type storedThenFailedStore struct {
	memory.Bucket
	failed            atomic.Bool
	transientFailures atomic.Int32
}

// Put stores the object and fails the first write that succeeded,
// then fails the configured number of later writes.
func (s *storedThenFailedStore) Put(ctx context.Context, key string, body io.Reader, size int64, opts ...storage.PutOption) (storage.ObjectInfo, error) {
	if s.failed.Load() && s.transientFailures.Add(-1) >= 0 {
		return storage.ObjectInfo{}, errors.New("transient upload failure")
	}
	info, err := s.Bucket.Put(ctx, key, body, size, opts...)
	if err == nil && !s.failed.Swap(true) {
		return storage.ObjectInfo{}, errors.New("response lost after upload")
	}
	return info, err
}

// TestSyncWriteAcceptsChunkAlreadyStored verifies that a synchronous upload
// reported as failed but actually stored is recognised: by the immediate
// retry, so the write commits, or, when that retry also fails, by recovery,
// so the Primary resigns instead of retrying forever.
func TestSyncWriteAcceptsChunkAlreadyStored(t *testing.T) {
	tests := []struct {
		name              string
		transientFailures int32
		wantPrimary       nodestate.PrimaryState
	}{
		{name: "immediate retry", transientFailures: 0, wantPrimary: nodestate.PrimaryActive},
		{name: "recovery", transientFailures: 1, wantPrimary: nodestate.PrimaryReplica},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state := nodestate.New(slog.Default())
			if err := state.SetPrimary(nodestate.PrimaryStarting); err != nil {
				t.Fatalf("SetPrimary(Starting) error = %v", err)
			}
			if err := state.SetPrimary(nodestate.PrimaryActive); err != nil {
				t.Fatalf("SetPrimary(Active) error = %v", err)
			}

			store := &storedThenFailedStore{}
			store.transientFailures.Store(tt.transientFailures)
			cfg := &config.Config{
				NodeConfig: config.NodeConfig{NodeID: "node-a", DataDir: t.TempDir()},
				ClusterConfig: config.ClusterConfig{
					Replication: config.ReplicationConfig{Quorum: intPtr(0)},
				},
			}
			srv := &Server{
				writeLease:           heldLease(),
				logger:               slog.Default(),
				config:               cfg,
				db:                   openPrimaryTestDB(t),
				storageClient:        store,
				state:                state,
				replicas:             NewReplicas(),
				followStreams:        make(map[string]*followSession),
				leaderTxnGate:        make(chan struct{}, 1),
				quorumReceiptTimeout: time.Second,
			}
			srv.chunkBuffer = newChunkBuffer(slog.Default(), state, store, cfg.NodeID, 0, 0, nil, srv.writeLease)
			if err := srv.initializeRevisionCounter(); err != nil {
				t.Fatalf("initializeRevisionCounter() error = %v", err)
			}

			resigned := make(chan nodestate.PrimaryState, 1)
			srv.onResign = func() { resigned <- state.Primary() }
			record, _, err := srv.LeaderTxn(context.Background(), createTxnRequest("key-1", "value-1", 0))
			if tt.wantPrimary == nodestate.PrimaryActive {
				if err != nil {
					t.Fatalf("LeaderTxn() error = %v, want the retry to find the stored chunk", err)
				}
				if state.Primary() != nodestate.PrimaryActive || state.Committed() != record.Revision {
					t.Fatalf("Primary = %s, Committed = %d; want Active, %d", state.Primary(), state.Committed(), record.Revision)
				}
				return
			}
			if err == nil {
				t.Fatal("LeaderTxn() error = nil, want the reported upload failure")
			}
			select {
			case got := <-resigned:
				if got != tt.wantPrimary || srv.CheckWriteLease() == nil {
					t.Fatalf("resignation callback ran with state %s, gate error %v", got, srv.CheckWriteLease())
				}
			case <-time.After(3 * time.Second):
				t.Fatal("no resignation after recovery found the stored chunk")
			}
		})
	}
}

// TestLeaderTxnContextCanceledBeforeAdmissionDoesNotWrite checks that a client
// can abandon a queued transaction while another upload is in progress.
func TestLeaderTxnContextCanceledBeforeAdmissionDoesNotWrite(t *testing.T) {
	state := nodestate.New(slog.Default())
	if err := state.SetPrimary(nodestate.PrimaryStarting); err != nil {
		t.Fatalf("SetPrimary(Starting) error = %v", err)
	}
	if err := state.SetPrimary(nodestate.PrimaryActive); err != nil {
		t.Fatalf("SetPrimary(Active) error = %v", err)
	}

	store := &blockingPutStore{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	cfg := &config.Config{
		NodeConfig: config.NodeConfig{
			NodeID:  "node-a",
			DataDir: t.TempDir(),
		},
		ClusterConfig: config.ClusterConfig{
			Replication: config.ReplicationConfig{
				Quorum:      intPtr(0),
				ChunkBuffer: config.ChunkBufferConfig{},
			},
		},
	}
	db := openPrimaryTestDB(t)
	srv := &Server{
		writeLease:           heldLease(),
		logger:               slog.Default(),
		config:               cfg,
		db:                   db,
		storageClient:        store,
		state:                state,
		replicas:             NewReplicas(),
		followStreams:        make(map[string]*followSession),
		leaderTxnGate:        make(chan struct{}, 1),
		quorumReceiptTimeout: time.Second,
	}
	srv.chunkBuffer = newChunkBuffer(slog.Default(), state, store, cfg.NodeID, 0, 0, nil, srv.writeLease)
	if err := srv.initializeRevisionCounter(); err != nil {
		t.Fatalf("initializeRevisionCounter() error = %v", err)
	}

	firstDone := make(chan error, 1)
	go func() {
		_, _, err := srv.LeaderTxn(context.Background(), createTxnRequest("key-1", "value-1", 0))
		firstDone <- err
	}()

	select {
	case <-store.entered:
	case <-time.After(time.Second):
		t.Fatal("first write did not reach object storage")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := srv.LeaderTxn(ctx, createTxnRequest("key-2", "value-2", 0))
	if err == nil {
		t.Fatal("LeaderTxn() error = nil, want context cancellation")
	}
	if err != context.Canceled {
		t.Fatalf("LeaderTxn() error = %v, want %v", err, context.Canceled)
	}

	close(store.release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first LeaderTxn() error = %v", err)
	}

	count, err := db.RecordCount()
	if err != nil {
		t.Fatalf("RecordCount() error = %v", err)
	}
	if count != 1 {
		t.Fatalf("RecordCount() = %d, want 1", count)
	}
}

type cancelDuringPutStore struct {
	memory.Bucket
	cancel context.CancelFunc
}

// Put cancels the client while the durable write is in flight.
func (s *cancelDuringPutStore) Put(ctx context.Context, key string, body io.Reader, size int64, opts ...storage.PutOption) (storage.ObjectInfo, error) {
	s.cancel()
	select {
	case <-ctx.Done():
		return storage.ObjectInfo{}, ctx.Err()
	case <-time.After(10 * time.Millisecond):
		return s.Bucket.Put(ctx, key, body, size, opts...)
	}
}

type blockingPutStore struct {
	memory.Bucket
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

// Put holds the first upload until the test releases it.
func (s *blockingPutStore) Put(ctx context.Context, key string, body io.Reader, size int64, opts ...storage.PutOption) (storage.ObjectInfo, error) {
	s.once.Do(func() {
		close(s.entered)
		<-s.release
	})
	return s.Bucket.Put(ctx, key, body, size, opts...)
}

// createTxnRequest builds a valid etcd-compatible create TxnRequest.
func createTxnRequest(key, value string, modRevision int64) *pb.TxnRequest {
	req := &pb.TxnRequest{
		Compare: []*pb.Compare{{
			Key:         []byte(key),
			Target:      pb.Compare_MOD,
			Result:      pb.Compare_EQUAL,
			TargetUnion: &pb.Compare_ModRevision{ModRevision: modRevision},
		}},
		Success: []*pb.RequestOp{{
			Request: &pb.RequestOp_RequestPut{
				RequestPut: &pb.PutRequest{
					Key:   []byte(key),
					Value: []byte(value),
				},
			},
		}},
	}
	if modRevision > 0 {
		req.Failure = []*pb.RequestOp{{
			Request: &pb.RequestOp_RequestRange{
				RequestRange: &pb.RangeRequest{Key: []byte(key)},
			},
		}}
	}
	return req
}
