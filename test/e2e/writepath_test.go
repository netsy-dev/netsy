// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package e2e

import "testing"

// TestWritePath checks which object storage write path the Primary uses:
// sync on a single node, and quorum on three nodes with majority quorum,
// even when the Primary was elected before its Replicas registered.
func TestWritePath(t *testing.T) {
	t.Parallel()

	t.Run("single node uses sync writes", func(t *testing.T) {
		t.Parallel()
		c := newCluster(t, clusterOptions{nodes: 1})
		c.startAll()
		p := c.waitPrimary()
		keys := c.writeKeys(p, "k", 3)

		if got := p.metric(`netsy_primary_write_path{path="sync"}`); got != 1 {
			t.Fatalf("sync write path = %v, want 1", got)
		}
		if got := p.metric("netsy_primary_required_receipts"); got != 0 {
			t.Fatalf("required receipts = %v, want 0", got)
		}
		c.assertSameData(keys)
	})

	t.Run("three nodes use quorum writes when Primary starts first", func(t *testing.T) {
		t.Parallel()
		c := newCluster(t, clusterOptions{nodes: 3})
		// startAll elects node 1 while it is the only registered node.
		c.startAll()
		c.waitQuorumPath(1)
		keys := c.writeKeys(c.waitPrimary(), "k", 3)
		c.assertSameData(keys)
	})
}
