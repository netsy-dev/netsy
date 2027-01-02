// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// primaryRecord holds the fields election tests read from the s3lect lease.
type primaryRecord struct {
	Term        uint64    `json:"term"`
	LeaderID    string    `json:"leaderID"`
	Successor   string    `json:"successor"`
	LastUpdated time.Time `json:"lastUpdated"`
	ResignedAt  time.Time `json:"resignedAt"`
}

// primaryRecord reads the persisted lease independently of the nodes' proxies.
func (c *cluster) primaryRecord() primaryRecord {
	c.t.Helper()
	obj, err := suite.s3.GetObject(c.t.Context(), &s3.GetObjectInput{
		Bucket: aws.String(suite.bucket), Key: aws.String(c.prefix + "/leader/primary.json"),
	})
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = obj.Body.Close() }()
	var record primaryRecord
	if err := json.NewDecoder(obj.Body).Decode(&record); err != nil {
		c.t.Fatal(err)
	}
	return record
}

// primaryTerm checks that the active node owns the current lease.
func (n *node) primaryTerm() uint64 {
	n.c.t.Helper()
	r := n.c.primaryRecord()
	if r.Term == 0 || r.LeaderID != fmt.Sprintf("dev-node-%d", n.num) || !r.ResignedAt.IsZero() {
		n.c.t.Fatalf("active node %d does not hold a live Primary record: %+v", n.num, r)
	}
	return r.Term
}

// TestStorageRecoveryResignation checks that the same process can win again
// and replay a write that reached storage only after the client saw an error.
func TestStorageRecoveryResignation(t *testing.T) {
	t.Parallel()
	c := newCluster(t, clusterOptions{nodes: 1})
	c.startAll()
	p := c.waitPrimary()
	term := p.primaryTerm()
	p.mu.Lock()
	exited := p.exited
	p.mu.Unlock()
	p.write("before")
	c.proxy.setMode("block-chunks")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err := p.etcdClient().Txn(ctx).
		If(clientv3.Compare(clientv3.ModRevision("recovered"), "=", 0)).
		Then(clientv3.OpPut("recovered", "v-recovered")).Commit()
	if err == nil || !p.logContains("starting recovery") {
		t.Fatalf("expected storage recovery after failed write, got %v", err)
	}
	c.proxy.setMode("")
	waitFor(t, 15*time.Second, "published resignation", func() (bool, string) {
		select {
		case <-exited:
			t.Fatal("Primary exited during storage recovery")
		default:
		}
		r := c.primaryRecord()
		return r.Term == term && !r.ResignedAt.IsZero(), fmt.Sprint(r)
	})
	c.waitPrimary()
	if p.primaryTerm() <= term {
		t.Fatal("reused the resigned term")
	}
	p.write("after")
	c.assertSameData([]string{"before", "recovered", "after"})
	select {
	case <-exited:
		t.Fatal("Primary restarted instead of reacquiring the lease")
	default:
	}
}

// TestPrimaryRestart kills and restarts a single-Node Cluster. With its
// original server token, the Node can reclaim the lease immediately. Without
// it, the Node can't distinguish its old lease from another instance's lease
// and must wait for the takeover timeout.
func TestPrimaryRestart(t *testing.T) {
	for _, tc := range []struct {
		name    string
		persist bool
	}{
		{"fresh token", false},
		{"persisted token", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := newCluster(t, clusterOptions{persistServerToken: tc.persist})
			c.startAll()
			n := c.waitPrimary()
			term := n.primaryTerm()
			keys := c.writeKeys(n, "before", 5)
			n.stop(syscall.SIGKILL)
			last := c.primaryRecord().LastUpdated
			n.start()
			c.waitPrimary()

			// Other instances wait for the lease (15s), shutdown (3s) and skew (5s).
			elapsed := c.primaryRecord().LastUpdated.Sub(last)
			if tc.persist && elapsed >= 15*time.Second {
				t.Fatalf("reclaimed lease after %s, want before expiry", elapsed)
			}
			if !tc.persist && (last.IsZero() || elapsed < 23*time.Second) {
				t.Fatalf("new lease recorded %s after renewal, want at least 23s", elapsed)
			}
			if got := n.primaryTerm(); got <= term {
				t.Fatalf("restarted Primary term %d, want above %d", got, term)
			}
			if n.metric(`netsy_primary_elections_total{result="success"}`) < 1 {
				t.Fatal("restarted Primary skipped the revision audit")
			}
			keys = append(keys, c.writeKeys(n, "after", 1)...)
			c.assertSameData(keys)
		})
	}
}

// TestShutdownDuringRegistration keeps the old process's lease live while
// the replacement is waiting for its first election.
func TestShutdownDuringRegistration(t *testing.T) {
	t.Parallel()
	c := newCluster(t, clusterOptions{})
	c.startAll()
	n := c.waitPrimary()
	n.stop(syscall.SIGKILL)
	n.start()
	waitFor(t, 5*time.Second, "registration retry", func() (bool, string) {
		return n.metric(`netsy_state_health{state="loading"}`) == 1, "not loading"
	})
	elapsed, code := n.stop(syscall.SIGTERM)
	if elapsed >= 5*time.Second {
		t.Fatalf("shutdown during registration took %s", elapsed)
	}
	if code != 1 {
		t.Fatalf("shutdown during registration exited with code %d, want 1", code)
	}
}

// TestShutdownWithoutDeregistration keeps the Replica's registration in storage.
func TestShutdownWithoutDeregistration(t *testing.T) {
	t.Parallel()
	c := newCluster(t, clusterOptions{nodes: 3})
	c.startAll()
	c.waitQuorumPath(1)
	c.proxy.setMode("block-deregistration")
	if _, code := c.node(2).stop(syscall.SIGTERM); code != 1 {
		t.Fatalf("Replica exited with code %d after failed deregistration, want 1", code)
	}
}

// TestDelayedDeregistration replays a delete after the same Node rejoins
// at the same addresses without a change of Primary.
func TestDelayedDeregistration(t *testing.T) {
	t.Parallel()
	c := newCluster(t, clusterOptions{nodes: 3})
	c.startAll()
	p, replica := c.waitPrimary(), c.node(2)
	term := p.primaryTerm()
	c.proxy.setMode("delay-deregistration")
	if _, code := replica.stop(syscall.SIGTERM); code != 0 {
		t.Fatalf("Replica exited with code %d after retry", code)
	}
	c.proxy.setMode("")
	replica.start()
	c.waitHealthy()
	if p.primaryTerm() != term {
		t.Fatal("Primary changed during rejoin")
	}
	req := c.proxy.delayedDelete.Load()
	if req == nil {
		t.Fatal("no delayed delete")
	}
	resp := httptest.NewRecorder()
	c.proxy.srv.Config.Handler.ServeHTTP(resp, req)
	if resp.Code != http.StatusPreconditionFailed {
		t.Fatalf("delayed delete returned %d, want 412", resp.Code)
	}
	if _, err := suite.s3.HeadObject(t.Context(), &s3.HeadObjectInput{
		Bucket: aws.String(suite.bucket), Key: aws.String(c.prefix + "/nodes/dev-node-2.json"),
	}); err != nil {
		t.Fatalf("replacement registration: %v", err)
	}
}

// TestSingleNodePause checks that the only Node can still accept writes
// after a pause shorter than the lease.
func TestSingleNodePause(t *testing.T) {
	t.Parallel()
	c := newCluster(t, clusterOptions{})
	c.startAll()
	n := c.waitPrimary()
	term := n.primaryTerm()
	keys := c.writeKeys(n, "before", 1)
	n.signal(syscall.SIGSTOP)
	time.Sleep(3 * time.Second)
	n.signal(syscall.SIGCONT)
	keys = append(keys, c.writeKeys(n, "after", 1)...)
	if got := n.primaryTerm(); got != term {
		t.Fatalf("short pause changed Primary term from %d to %d", term, got)
	}
	c.assertSameData(keys)
}

// TestPrimaryFailover checks that a three-Node Cluster elects a new Primary
// in a higher term, keeps every acknowledged write and accepts new ones.
// The old Primary must rejoin as a Replica, even if it was paused long
// enough to lose its lease and still thinks it's Primary when it resumes.
func TestPrimaryFailover(t *testing.T) {
	t.Parallel()
	for _, fault := range []string{"crash", "pause", "partition", "graceful"} {
		t.Run(fault, func(t *testing.T) {
			t.Parallel()
			c := newCluster(t, clusterOptions{nodes: 3})
			old := c.node(1)
			old.proxy = newFaultProxy(t, suite.endpoint)
			c.startAll()
			c.waitQuorumPath(1)
			term := old.primaryTerm()
			keys := c.writeKeys(old, "before", 5)
			old.mu.Lock()
			exited := old.exited
			old.mu.Unlock()

			switch fault {
			case "crash":
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				replica := c.node(2)
				for _, n := range []*node{old, replica} {
					resp, err := n.etcdClient().MemberList(ctx)
					if err != nil || len(resp.Members) != len(c.nodes) {
						t.Fatalf("node %d MemberList = %v, %v; want all three members", n.num, resp, err)
					}
				}
				old.stop(syscall.SIGKILL)
				// Bypass etcd's MemberList retries to see the Replica's first response.
				client := pb.NewClusterClient(replica.etcdClient().ActiveConnection())
				if _, err := client.MemberList(ctx, &pb.MemberListRequest{}); status.Code(err) != codes.Unavailable {
					t.Fatalf("MemberList on disconnected Replica returned %v, want Unavailable", err)
				}
			case "pause":
				old.signal(syscall.SIGSTOP)
			case "partition":
				// Only the holder loses access to lease writes. Peer RPCs
				// and data storage are still available to all nodes.
				old.proxy.setMode("block-leadership")
				waitFor(t, 45*time.Second, "Primary to step down", func() (bool, string) {
					return old.metric(`netsy_state_primary{state="active"}`) == 0, "still active"
				})
			case "graceful":
				// Hold contenders back so the resignation can't be overwritten.
				c.proxy.setMode("block-leadership")
				old.stop(syscall.SIGTERM)
				if r := c.primaryRecord(); r.Term != term || r.ResignedAt.IsZero() {
					t.Fatalf("expected resignation in term %d, got %+v", term, r)
				}
				c.proxy.setMode("")
			}

			next := c.waitPrimary()
			nextTerm := next.primaryTerm()
			if next == old || nextTerm <= term {
				t.Fatalf("got node %d term %d, want a different node above term %d", next.num, nextTerm, term)
			}
			keys = append(keys, c.writeKeys(next, "during", 5)...)

			switch fault {
			case "pause":
				old.signal(syscall.SIGCONT)
				select {
				case <-exited:
				case <-time.After(15 * time.Second):
					t.Fatal("replaced Primary did not exit")
				}
			case "partition":
				old.proxy.setMode("")
			default:
				old.start()
			}
			c.waitHealthy()
			if c.waitPrimary() != next || next.primaryTerm() != nextTerm {
				t.Fatal("Primary changed when the old node rejoined")
			}
			if (fault == "pause" || fault == "partition") && old.logContains("drain_started") {
				t.Fatal("replaced Primary tried to drain its old buffer")
			}
			keys = append(keys, c.writeKeys(next, "after", 5)...)
			c.assertSameData(keys)
		})
	}
}

// TestStalePrimaryHandoff forces a Replica missing the latest write to win
// the lease first. It must resign without ever becoming Active.
func TestStalePrimaryHandoff(t *testing.T) {
	for _, asymmetric := range []bool{false, true} {
		t.Run(fmt.Sprintf("asymmetric=%t", asymmetric), func(t *testing.T) {
			t.Parallel()
			c := newCluster(t, clusterOptions{nodes: 3})
			old, fresh, stale := c.node(1), c.node(2), c.node(3)
			if asymmetric {
				// The holder can query fresh, but fresh cannot heartbeat back.
				stale.advertisePeer = "127.0.0.1:1"
			}
			fresh.proxy = newFaultProxy(t, suite.endpoint)
			c.startAll()
			c.waitQuorumPath(1)
			term := old.primaryTerm()
			fresh.proxy.setMode("block-leadership")

			// Only fresh can acknowledge the write. Kill the Primary before its
			// chunk flushes and restart stale before the lease expires.
			stale.stop(syscall.SIGKILL)
			rev := old.write("buffered")
			waitFor(t, time.Second, "replica commit", func() (bool, string) {
				keys, _, err := fresh.readAll()
				_, ok := keys["buffered"]
				return ok && err == nil, fmt.Sprint(err)
			})
			old.stop(syscall.SIGKILL)
			stale.start()
			if chunks := c.chunkRevisions(); len(chunks) > 0 && chunks[len(chunks)-1] >= rev {
				t.Fatalf("revision %d already flushed before crash", rev)
			}

			var acquired time.Time
			waitFor(t, 60*time.Second, "stale holder to resign", func() (bool, string) {
				if stale.metric(`netsy_state_primary{state="active"}`) == 1 {
					t.Fatal("stale holder became active")
				}
				r := c.primaryRecord()
				if r.Term > term && acquired.IsZero() {
					acquired = r.LastUpdated
				}
				if !asymmetric && r.Term > term && !r.ResignedAt.IsZero() && r.Successor != fmt.Sprintf("dev-node-%d", fresh.num) {
					t.Fatalf("stale holder did not nominate the fresh replica: %+v", r)
				}
				return r.Term > term && !r.ResignedAt.IsZero(), fmt.Sprintf("record: %+v", r)
			})
			if time.Since(acquired) < 5*time.Second {
				t.Fatal("restarted holder skipped the previous Primary check")
			}
			if asymmetric {
				// Restore a second reachable voter for fresh's own audit.
				c.proxy.setMode("block-leadership")
				old.start()
			}
			fresh.proxy.setMode("")
			if c.waitPrimary() != fresh || fresh.primaryTerm() <= term+1 {
				t.Fatal("fresh replica did not take over after resignation")
			}
			if !asymmetric {
				old.start()
			}
			c.waitHealthy()
			c.assertSameData([]string{"buffered"})
		})
	}
}

// TestReplicaRejoinsAfterTimeout checks recovery without restarting the Replica.
func TestReplicaRejoinsAfterTimeout(t *testing.T) {
	t.Parallel()
	c := newCluster(t, clusterOptions{nodes: 3, deregistrationTimeout: "3s"})
	c.startAll()
	c.waitQuorumPath(1)
	p, replica := c.node(1), c.node(2)
	waitCount := func(want float64) {
		t.Helper()
		waitFor(t, 12*time.Second, "registration count", func() (bool, string) {
			got := p.metric("netsy_primary_registered_nodes")
			return got == want, fmt.Sprintf("got %v, want %v", got, want)
		})
	}
	waitCount(3)
	replica.signal(syscall.SIGSTOP)
	waitCount(2)
	p.write("while-away")
	replica.signal(syscall.SIGCONT)
	waitCount(3)
	c.assertSameData([]string{"while-away"})
}
