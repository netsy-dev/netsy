// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package e2e

import (
	"fmt"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// restartAll starts every stopped node without waiting in between, as a
// whole cluster coming back after an outage, then waits for a Primary and
// for every node to be healthy.
func (c *cluster) restartAll() {
	c.t.Helper()
	for _, n := range c.nodes {
		n.start()
	}
	c.waitPrimary()
	c.waitHealthy()
}

// stopAll stops every node with sig, the Primary first so a graceful
// shutdown drains its Chunk Buffer while the Replicas are still up.
func (c *cluster) stopAll(sig syscall.Signal) {
	c.t.Helper()
	p := c.waitPrimary()
	p.stop(sig)
	for _, n := range c.nodes {
		n.stop(sig)
	}
}

// TestShutdownDuringCleanup checks that SIGTERM interrupts a slow cleanup
// run promptly, and that no acknowledged write is lost across a SIGTERM
// or SIGKILL restart.
func TestShutdownDuringCleanup(t *testing.T) {
	t.Parallel()
	c := newCluster(t, clusterOptions{nodes: 1, cleanupBatchSize: 2, cleanupBatchInterval: "300ms"})
	c.startAll()
	n := c.node(1)

	s1 := c.writeUntilSnapshot(n, "a")
	waitFor(t, 10*time.Second, "cleanup to start", func() (bool, string) {
		return n.logContains("chunk cleanup starting"), "no chunk cleanup starting log"
	})
	if !hasChunkAtOrBelow(c.chunkRevisions(), s1) {
		t.Fatal("cleanup finished before SIGTERM; the batch settings no longer make it slow")
	}

	if took, _ := n.stop(syscall.SIGTERM); took > 5*time.Second {
		t.Fatalf("SIGTERM during cleanup took %s to exit, want under 5s", took)
	}
	if !n.logContains("chunk cleanup interrupted by shutdown") {
		t.Fatal("cleanup was not interrupted by shutdown")
	}

	// Restart with normal cleanup speed: the startup sweep must remove
	// what the interrupted run left behind.
	c.opts.cleanupBatchSize, c.opts.cleanupBatchInterval = 250, "100ms"
	c.writeConfig()
	n.start()
	c.waitPrimary()
	c.assertSameData(nil)
	s2 := c.writeUntilSnapshot(n, "b")
	c.waitCleanedThrough(s2)

	keys := c.writeKeys(n, "c", 5)
	n.stop(syscall.SIGKILL)
	n.start()
	c.waitPrimary()
	c.assertSameData(keys)
}

// TestCrashRecovery kills all three nodes at once while acknowledged
// quorum writes are still in the Primary's Chunk Buffer, then checks the
// restarted cluster serves every acknowledged write and cleans up after
// its next snapshot.
func TestCrashRecovery(t *testing.T) {
	t.Parallel()
	c := newCluster(t, clusterOptions{nodes: 3})
	c.startAll()
	c.waitQuorumPath(1)
	p := c.waitPrimary()

	c.writeUntilSnapshot(p, "a")
	buffered := c.writeKeys(p, "b", 5) // well inside the 1s age flush
	for _, n := range c.nodes {
		n.stop(syscall.SIGKILL)
	}

	c.restartAll()
	c.assertSameData(buffered)

	p = c.waitPrimary()
	s2 := c.writeUntilSnapshot(p, "c")
	c.waitCleanedThrough(s2)
	c.assertSameData(buffered)
}

// TestScaleDownAndRejoin leaves only the two newest Nodes with the last
// write. One must become Primary and the other must serve it as a Replica.
func TestScaleDownAndRejoin(t *testing.T) {
	t.Parallel()
	c := newCluster(t, clusterOptions{nodes: 5, deregistrationTimeout: "5s"})
	old, stale, newest := c.node(1), c.node(3), c.node(5)
	old.proxy = newFaultProxy(t, suite.endpoint)
	newest.proxy = newFaultProxy(t, suite.endpoint)
	for _, n := range c.nodes {
		n.start()
		c.waitHealthy()
	}
	// Keep the five-member quorum, but leave only Nodes 4 and 5 able to reply.
	c.node(2).stop(syscall.SIGKILL)
	stale.stop(syscall.SIGKILL)
	c.waitQuorumPath(2)
	old.proxy.setMode("block-chunks")
	rev := old.write("buffered")
	if got := old.metric("netsy_primary_required_receipts"); got != 2 {
		t.Fatalf("buffered write required %v receipts, want 2", got)
	}
	for _, n := range c.nodes[3:] {
		waitFor(t, 3*time.Second, "durable replica write", func() (bool, string) {
			keys, _, err := n.readAll()
			return err == nil && keys["buffered"] == "v-buffered", fmt.Sprintf("node %d: %v", n.num, err)
		})
	}
	c.proxy.setMode("block-leadership")
	old.stop(syscall.SIGKILL)
	if chunks := c.chunkRevisions(); len(chunks) > 0 && chunks[len(chunks)-1] >= rev {
		t.Fatalf("revision %d was already in object storage", rev)
	}
	stale.start()
	if c.waitPrimary() != newest {
		t.Fatal("expected Node 5 to take over")
	}
	c.proxy.setMode("")
	waitCount := func(want float64) {
		t.Helper()
		waitFor(t, 15*time.Second, "registered membership", func() (bool, string) {
			got := newest.metric("netsy_primary_registered_nodes")
			return got == want, fmt.Sprintf("got %v, want %v", got, want)
		})
	}
	waitCount(3)
	newest.write("three")
	c.assertSameData([]string{"buffered", "three"})
	old.proxy.setMode("")
	for _, n := range c.nodes[:2] {
		n.wipe()
		n.start()
	}
	waitCount(5)
	c.waitHealthy()
	newest.write("five")
	c.assertSameData([]string{"buffered", "three", "five"})
}

// TestScaleDownToZero retires the oldest Node first and waits for an Active
// Primary between removals. No local disk survives the restart.
func TestScaleDownToZero(t *testing.T) {
	t.Parallel()
	c := newCluster(t, clusterOptions{nodes: 5})
	c.startAll()
	c.waitQuorumPath(2)
	var keys []string
	for i, key := range []string{"five", "four", "three", "two", "one"} {
		p := c.waitPrimary()
		p.write(key)
		keys = append(keys, key)
		if i == 2 {
			c.assertSameData(keys)
		}
		if i == 4 && p.metric(`netsy_primary_write_path{path="sync"}`) != 1 {
			t.Fatal("last Node did not write synchronously")
		}
		if _, code := c.nodes[i].stop(syscall.SIGTERM); code != 0 {
			t.Fatalf("node %d exited with code %d, want 0 before wiping its disk", i+1, code)
		}
		regs, err := suite.s3.ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{
			Bucket: aws.String(suite.bucket), Prefix: aws.String(c.prefix + "/nodes/"),
		})
		if err != nil {
			t.Fatal(err)
		}
		if got, want := len(regs.Contents), len(c.nodes)-i-1; got != want {
			t.Fatalf("after stopping node %d: %d registrations, want %d", i+1, got, want)
		}
		c.nodes[i].wipe()
	}
	// The first Node to restart left before the last four writes.
	c.startAll()
	c.assertSameData(keys)
}

// TestRestoreFromObjectStorage stops the cluster cleanly, deletes every
// node's local data, and checks the cluster rebuilds the same data from
// the snapshot and chunks in object storage alone. It also shows cleanup
// never deleted a chunk the snapshot did not cover.
func TestRestoreFromObjectStorage(t *testing.T) {
	t.Parallel()
	forEachClusterSize(t, clusterOptions{}, func(t *testing.T, c *cluster) {
		p := c.waitPrimary()
		s1 := c.writeUntilSnapshot(p, "a")
		c.waitCleanedThrough(s1)
		after := c.writeKeys(p, "b", 5)
		_, before, err := p.readAll()
		if err != nil {
			t.Fatal(err)
		}

		c.stopAll(syscall.SIGTERM)
		chunks := c.chunkRevisions()
		if len(chunks) == 0 || hasChunkAtOrBelow(chunks, s1) {
			t.Fatalf("after shutdown want only chunks above snapshot %d, got %v", s1, chunks)
		}
		for _, n := range c.nodes {
			n.wipe()
		}

		c.restartAll()
		c.assertSameData(after)
		_, restored, err := c.waitPrimary().readAll()
		if err != nil {
			t.Fatal(err)
		}
		if restored != before {
			t.Fatal("restored data differs from the data before shutdown")
		}
	})
}
