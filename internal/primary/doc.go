// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

// Package primary runs leader election with s3lect and implements the Primary
// gRPC service. It manages Cluster membership, transaction processing, the
// Follow replication stream and chunk buffering for asynchronous writes to
// object storage. It tracks Replica Heartbeats and Receipts and marks Replicas
// Degraded when they miss too many Heartbeats.
package primary
