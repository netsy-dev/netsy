// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package e2e

import (
	"fmt"
	"os"
	"regexp"
	"strconv"
	"syscall"
	"testing"
	"time"
)

// waitElector waits for exactly one running node other than skip to report
// itself the Elector, and returns it. skip may be nil.
func (c *cluster) waitElector(timeout time.Duration, skip *node) *node {
	c.t.Helper()
	var elector *node
	waitFor(c.t, timeout, "one Elector", func() (bool, string) {
		var leaders []int
		for _, n := range c.nodes {
			if n != skip && n.running() && n.metric(`netsy_state_elector{state="leader"}`) == 1 {
				elector = n
				leaders = append(leaders, n.num)
			}
		}
		return len(leaders) == 1, fmt.Sprintf("nodes reporting Elector: %v", leaders)
	})
	return elector
}

// waitRoles waits until elector is the only node reporting itself the
// Elector, and exactly one node reports an active Primary.
func (c *cluster) waitRoles(elector *node) {
	c.t.Helper()
	waitFor(c.t, 60*time.Second, fmt.Sprintf("node %d as the only Elector, and one active Primary", elector.num), func() (bool, string) {
		var leaders, primaries []int
		for _, n := range c.nodes {
			m := n.metrics()
			if m[`netsy_state_elector{state="leader"}`] == 1 {
				leaders = append(leaders, n.num)
			}
			if m[`netsy_state_primary{state="active"}`] == 1 {
				primaries = append(primaries, n.num)
			}
		}
		ok := len(leaders) == 1 && leaders[0] == elector.num && len(primaries) == 1
		return ok, fmt.Sprintf("Electors %v, active Primaries %v", leaders, primaries)
	})
}

var electorTermRE = regexp.MustCompile(`elector_term=(\d+)`)

// electorTerm returns the highest Elector term in the node's log.
func (n *node) electorTerm() uint64 {
	data, _ := os.ReadFile(n.logPath)
	var highest uint64
	for _, m := range electorTermRE.FindAllSubmatch(data, -1) {
		if term, err := strconv.ParseUint(string(m[1]), 10, 64); err == nil && term > highest {
			highest = term
		}
	}
	return highest
}

// TestElectorRestart kills a single-node cluster and restarts it. With a
// server token, the restarted node reclaims its own Elector record straight
// away. Without one, it can't tell its old record from another instance
// with the same ID, so it must wait for the record to time out rather than
// act as the Elector or crash.
func TestElectorRestart(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		noToken bool
	}{
		{"with server token", false},
		{"without server token", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := newCluster(t, clusterOptions{noServerToken: tc.noToken, primaryPriorTimeout: 10 * time.Second})
			c.startAll()
			n := c.node(1)
			keys := c.writeKeys(n, "a", 5)

			n.stop(syscall.SIGKILL)
			start := time.Now()
			n.start()
			c.waitElector(60*time.Second, nil)
			took := time.Since(start)
			c.waitPrimary()
			// Reclaiming the Elector record doesn't reclaim the Primary lease.
			if elapsed := time.Since(start); elapsed < 15*time.Second {
				t.Fatalf("Primary active after %v, before the old lease could expire", elapsed)
			}
			c.assertSameData(keys)

			if n.logContains("bootstrap failed") {
				t.Fatal("restarted node failed to bootstrap")
			}
			if tc.noToken {
				// Netsy's record timeout is 15s, plus 8s before another
				// instance may take over, less up to 5s since its last renewal.
				if took < 10*time.Second {
					t.Fatalf("became Elector %s after restart without a server token, want it to wait for its old record to time out", took)
				}
				if !n.logContains("waiting for the elector record to time out") {
					t.Fatal("restarted node didn't wait for its old record")
				}
			} else if took > 10*time.Second {
				t.Fatalf("became Elector %s after restart with a server token, want it to reclaim its record straight away", took)
			}
		})
	}
}

// TestElectorFailover kills the Elector, which is also the Primary, in a
// three-node cluster. Another node must take over with a higher term, the
// cluster must keep every acknowledged write and accept new ones, and the
// old node must rejoin as a follower.
func TestElectorFailover(t *testing.T) {
	t.Parallel()
	c := newCluster(t, clusterOptions{nodes: 3})
	c.startAll()
	c.waitQuorumPath(1)
	old := c.waitElector(10*time.Second, nil)
	oldTerm := old.electorTerm()
	keys := c.writeKeys(c.waitPrimary(), "a", 5)

	old.stop(syscall.SIGKILL)
	elector := c.waitElector(60*time.Second, nil)
	if term := elector.electorTerm(); term <= oldTerm {
		t.Fatalf("new Elector has term %d, want above the old Elector's %d", term, oldTerm)
	}
	keys = append(keys, c.writeKeys(c.waitPrimary(), "b", 5)...)

	old.start()
	c.waitHealthy()
	c.waitRoles(elector)
	c.assertSameData(keys)
}

// TestSingleNodePause checks that missing heartbeats during a short pause
// doesn't leave the only node unable to write.
func TestSingleNodePause(t *testing.T) {
	t.Parallel()
	c := newCluster(t, clusterOptions{nodes: 1})
	c.startAll()
	n := c.node(1)
	keys := c.writeKeys(n, "before", 1)
	n.mu.Lock()
	exited := n.exited
	n.mu.Unlock()

	// The heartbeat deadline expires after 1s, but both leases remain valid.
	n.signal(syscall.SIGSTOP)
	time.Sleep(3 * time.Second)
	n.signal(syscall.SIGCONT)

	// The local role can still read Active after the Elector clears the
	// Primary, so exercise the write path rather than relying on metrics.
	keys = append(keys, c.writeKeys(n, "after", 1)...)
	c.assertSameData(keys)
	select {
	case <-exited:
		t.Fatal("node needed a restart to resume writes")
	default:
	}
}

// TestWritesWithoutElector blocks only Elector renewals. The same Primary
// must keep writing and replicating across a full lease and the next term.
func TestWritesWithoutElector(t *testing.T) {
	t.Parallel()
	c := newCluster(t, clusterOptions{nodes: 3})
	c.startAll()
	c.waitQuorumPath(1)
	p := c.waitPrimary()
	oldTerm := p.electorTerm()
	c.proxy.setMode("elector-outage")
	waitFor(t, 30*time.Second, "Elector leadership loss", func() (bool, string) {
		return p.logContains("lost elector leadership"), "Elector still holds its lease"
	})
	var keys []string
	for i := range 17 {
		key := fmt.Sprintf("outage-%d", i)
		start := time.Now()
		p.write(key)
		if time.Since(start) > time.Second {
			t.Fatalf("write %s stalled during Elector outage", key)
		}
		keys = append(keys, key)
		time.Sleep(time.Second)
	}
	c.assertSameData(keys)
	c.proxy.setMode("")
	e := c.waitElector(60*time.Second, nil)
	c.waitRoles(e)
	if e.electorTerm() <= oldTerm || c.waitPrimary() != p {
		t.Fatal("expected a new Elector term with the same Primary")
	}
	keys = append(keys, c.writeKeys(p, "after", 1)...)
	c.assertSameData(keys)
}

// TestPausedElector stops the Elector, which is also the Primary, with
// SIGSTOP until another node replaces it, then resumes it. This is the
// simplest way to cut a node off from the cluster and bring it back. The
// returning node still believes it leads until it notices its lease has run
// out, and Nodes must reject anything it pushes meanwhile.
// The cluster must settle on the new Elector and one Primary, with every
// acknowledged write.
func TestPausedElector(t *testing.T) {
	t.Parallel()
	c := newCluster(t, clusterOptions{nodes: 3, primaryPriorTimeout: 10 * time.Second})
	c.startAll()
	c.waitQuorumPath(1)
	old := c.waitElector(10*time.Second, nil)
	oldTerm := old.electorTerm()
	keys := c.writeKeys(c.waitPrimary(), "a", 5)

	old.mu.Lock()
	exited := old.exited
	old.mu.Unlock()
	old.signal(syscall.SIGSTOP)
	elector := c.waitElector(60*time.Second, old)
	if term := elector.electorTerm(); term <= oldTerm {
		t.Fatalf("new Elector has term %d, want above the old Elector's %d", term, oldTerm)
	}
	keys = append(keys, c.writeKeys(c.waitPrimary(), "b", 5)...)

	old.signal(syscall.SIGCONT)
	select {
	case <-exited:
	case <-time.After(15 * time.Second):
		t.Fatal("replaced Primary did not exit")
	}
	if old.logContains("drain_started") {
		t.Fatal("replaced Primary tried to drain its old buffer")
	}
	c.waitRoles(elector)
	c.waitHealthy()
	keys = append(keys, c.writeKeys(c.waitPrimary(), "c", 5)...)
	c.assertSameData(keys)

	for _, n := range c.nodes {
		if n.logContains("rejected cluster state push from a replaced elector") {
			t.Logf("node %d rejected a push from the resumed Elector", n.num)
		}
	}
}
