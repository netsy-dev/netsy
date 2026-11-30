// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package e2e

import (
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"
)

const (
	cleanupRequested = "netsy_primary_snapshot_cleanup_chunks_requested_total"
	cleanupListed    = "netsy_primary_snapshot_cleanup_chunks_listed_total"
	cleanupDeleted   = "netsy_primary_snapshot_cleanup_chunks_deleted_total"
	cleanupFailed    = "netsy_primary_snapshot_cleanup_chunks_failed_total"
	cleanupPartial   = `netsy_primary_snapshot_cleanup_runs_total{result="partial"}`
	cleanupLast      = "netsy_primary_snapshot_cleanup_last_revision"
)

// forEachClusterSize runs fn as parallel subtests on a 1-node cluster
// (sync object storage writes, one chunk per revision) and a 3-node
// cluster (quorum writes, batched chunks), both started and ready.
func forEachClusterSize(t *testing.T, opts clusterOptions, fn func(t *testing.T, c *cluster)) {
	t.Helper()
	for _, nodes := range []int{1, 3} {
		t.Run(fmt.Sprintf("%d nodes", nodes), func(t *testing.T) {
			t.Parallel()
			o := opts
			o.nodes = nodes
			c := newCluster(t, o)
			c.startAll()
			if nodes > 1 {
				c.waitQuorumPath(1)
			}
			fn(t, c)
		})
	}
}

// TestSnapshotCleanup checks that chunk cleanup removes every chunk a
// snapshot covers, including a batched chunk that lands after the
// snapshot, and that direct mode requests each revision exactly once.
func TestSnapshotCleanup(t *testing.T) {
	t.Parallel()
	forEachClusterSize(t, clusterOptions{}, func(t *testing.T, c *cluster) {
		p := c.waitPrimary()

		// On 3 nodes the chunk holding s1 is still in the Chunk Buffer when
		// the snapshot fires, so this waits for the age flush to land and
		// for cleanup to remove it.
		s1 := c.writeUntilSnapshot(p, "a")
		c.waitCleanedThrough(s1)

		requested := p.metric(cleanupRequested)
		s2 := c.writeUntilSnapshot(p, "b")
		c.waitCleanedThrough(s2)

		if got, want := p.metric(cleanupRequested)-requested, float64(s2-s1); got != want {
			t.Fatalf("direct cleanup requested %v keys for revisions (%d, %d], want %v", got, s1, s2, want)
		}
		if got := p.metric(cleanupFailed); got != 0 {
			t.Fatalf("%s = %v, want 0", cleanupFailed, got)
		}
		c.assertSameData(nil)
	})
}

// TestCleanupRetry checks that a cleanup run with failed deletes does not
// advance, and is retried without any new writes or snapshots.
func TestCleanupRetry(t *testing.T) {
	t.Parallel()
	forEachClusterSize(t, clusterOptions{}, func(t *testing.T, c *cluster) {
		p := c.waitPrimary()
		s1 := c.writeUntilSnapshot(p, "a")
		c.waitCleanedThrough(s1)

		for i, mode := range []string{"key-errors", "server-error"} {
			c.proxy.setMode(mode)
			partial := p.metric(cleanupPartial)
			s := c.writeUntilSnapshot(p, fmt.Sprintf("f%d", i))

			waitFailedRun := func(after float64) float64 {
				var got float64
				waitFor(t, 15*time.Second, mode+" cleanup run to fail", func() (bool, string) {
					got = p.metric(cleanupPartial)
					return got > after, fmt.Sprintf("%s = %v", cleanupPartial, got)
				})
				return got
			}

			// Once every write is in object storage nothing but the retry
			// timer wakes the cleaner, so another failed run proves the
			// timer fired.
			waitFor(t, 15*time.Second, "writes in object storage", func() (bool, string) {
				got := p.metric("netsy_primary_object_storage_revision")
				return got >= float64(s), fmt.Sprintf("netsy_primary_object_storage_revision=%v", got)
			})
			waitFailedRun(waitFailedRun(partial))
			if last := p.metric(cleanupLast); last >= float64(s) {
				t.Fatalf("%s: cleanup advanced to %v despite failed deletes", mode, last)
			}
			if !hasChunkAtOrBelow(c.chunkRevisions(), s) {
				t.Fatalf("%s: no chunk at or below snapshot %d left, so the fault did not apply", mode, s)
			}

			// No more writes: only the retry timer can finish cleanup.
			c.proxy.setMode("")
			c.waitCleanedThrough(s)
		}
	})
}

// TestCleanupListStrategy checks that cleanup_strategy list lists before
// deleting, still uses bulk delete, and only moves the list-mode counters.
func TestCleanupListStrategy(t *testing.T) {
	t.Parallel()
	c := newCluster(t, clusterOptions{nodes: 1, cleanupStrategy: "list"})
	c.startAll()
	p := c.waitPrimary()

	s1 := c.writeUntilSnapshot(p, "a")
	c.waitCleanedThrough(s1)
	s2 := c.writeUntilSnapshot(p, "b")
	c.waitCleanedThrough(s2)

	// A single node writes one chunk per revision, 1 through s2.
	for _, series := range []string{cleanupListed, cleanupDeleted} {
		if got := p.metric(series); got != float64(s2) {
			t.Fatalf("%s = %v, want %d", series, got, s2)
		}
	}
	if got := p.metric(cleanupRequested); got != 0 {
		t.Fatalf("%s = %v, want 0 in list mode", cleanupRequested, got)
	}
	if got := c.proxy.bulkDeletes.Load(); got < 2 {
		t.Fatalf("bulk delete requests = %d, want at least one per cleanup run", got)
	}
}

// TestConfigValidation checks that --validate accepts the e2e config and
// rejects an unknown cleanup_strategy.
func TestConfigValidation(t *testing.T) {
	t.Parallel()
	c := newCluster(t, clusterOptions{})

	validate := func() ([]byte, error) {
		cmd := exec.Command(suite.bin, "--validate", c.configPath())
		cmd.Env = []string{"NETSY_NODE_ID=dev-node-1"}
		return cmd.CombinedOutput()
	}
	if out, err := validate(); err != nil {
		t.Fatalf("--validate rejected the e2e config: %v\n%s", err, out)
	}

	c.opts.cleanupStrategy = "direc"
	c.writeConfig()
	out, err := validate()
	if err == nil {
		t.Fatalf("--validate accepted cleanup_strategy %q\n%s", c.opts.cleanupStrategy, out)
	}
	if !strings.Contains(string(out), `invalid snapshot.cleanup_strategy "direc"`) {
		t.Fatalf("--validate error does not name the bad cleanup_strategy:\n%s", out)
	}
}

// hasChunkAtOrBelow reports whether any revision in revs is <= rev.
func hasChunkAtOrBelow(revs []int64, rev int64) bool {
	for _, r := range revs {
		if r <= rev {
			return true
		}
	}
	return false
}
