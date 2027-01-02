// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

// Package nodestate tracks each Node's Health, Primary state and current
// Cluster State. It also tracks the Committed Revision and Compaction Revision
// that determine which Records Clients can read or Watch.
package nodestate
