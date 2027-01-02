// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

// Package heartbeat manages the outbound Heartbeat sender goroutine.
// Each Replica sends a standalone Heartbeat to the Primary at regular
// intervals unless it has already sent one in a Receipt during that interval.
package heartbeat
