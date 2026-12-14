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
			c := newCluster(t, clusterOptions{noServerToken: tc.noToken})
			c.startAll()
			n := c.node(1)
			keys := c.writeKeys(n, "a", 5)

			n.stop(syscall.SIGKILL)
			start := time.Now()
			n.start()
			c.waitElector(60*time.Second, nil)
			took := time.Since(start)
			c.waitPrimary()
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

// TestPausedElector pauses the Elector, which is also the Primary, until
// another node replaces it, then resumes it, as a long GC pause or a frozen
// VM would. The resumed node still believes it leads until it notices its
// lease has run out, and Nodes must reject anything it pushes meanwhile.
// The cluster must settle on the new Elector and one Primary, with every
// acknowledged write.
func TestPausedElector(t *testing.T) {
	t.Parallel()
	c := newCluster(t, clusterOptions{nodes: 3})
	c.startAll()
	c.waitQuorumPath(1)
	old := c.waitElector(10*time.Second, nil)
	oldTerm := old.electorTerm()
	keys := c.writeKeys(c.waitPrimary(), "a", 5)

	old.signal(syscall.SIGSTOP)
	elector := c.waitElector(60*time.Second, old)
	if term := elector.electorTerm(); term <= oldTerm {
		t.Fatalf("new Elector has term %d, want above the old Elector's %d", term, oldTerm)
	}
	keys = append(keys, c.writeKeys(c.waitPrimary(), "b", 5)...)

	old.signal(syscall.SIGCONT)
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
