// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

// Package node implements the Node gRPC service hosted by every Node.
// It handles Cluster State updates from the Primary, Node state queries
// during elections, handover notices, and compaction requests.
package node
