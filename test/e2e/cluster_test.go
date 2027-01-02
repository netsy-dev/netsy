// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package e2e

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// clusterOptions are the per-test cluster config values. Zero values take
// the defaults set in newCluster, which keep every timer short.
type clusterOptions struct {
	nodes                 int
	deregistrationTimeout string
	persistServerToken    bool
	quorum                int // -1 majority (default), 0 disabled, positive static
	thresholdRecords      int
	cleanupStrategy       string
	cleanupBatchSize      int
	cleanupBatchInterval  string
}

// cluster is one isolated Netsy cluster: its own bucket, config, fault
// proxy, ports and data directories.
type cluster struct {
	t      *testing.T
	dir    string
	prefix string // storage.key_prefix within the shared bucket
	opts   clusterOptions
	proxy  *faultProxy
	nodes  []*node
}

// node is one Netsy process. If the process exits without stop being
// called it is restarted, like the make start restart loop.
type node struct {
	c                                  *cluster
	proxy                              *faultProxy
	num                                int
	client, peer, election, healthPort int
	advertisePeer                      string
	dataDir, logPath                   string

	mu       sync.Mutex
	cmd      *exec.Cmd
	exited   chan struct{}
	stopping bool
	etcd     *clientv3.Client
}

var clusterSeq atomic.Int64

// newCluster creates a cluster with fresh storage but starts no nodes.
func newCluster(t *testing.T, opts clusterOptions) *cluster {
	t.Helper()
	if opts.nodes == 0 {
		opts.nodes = 1
	}
	if opts.quorum == 0 {
		opts.quorum = -1
	}
	if opts.thresholdRecords == 0 {
		opts.thresholdRecords = 20
	}
	if opts.cleanupStrategy == "" {
		opts.cleanupStrategy = "auto"
	}
	if opts.cleanupBatchSize == 0 {
		opts.cleanupBatchSize = 250
	}
	if opts.cleanupBatchInterval == "" {
		opts.cleanupBatchInterval = "100ms"
	}

	// Unique per cluster, so -count=N reruns never share data or a prefix.
	name := fmt.Sprintf("%s-%d", strings.ToLower(regexp.MustCompile(`[^A-Za-z0-9]+`).ReplaceAllString(t.Name(), "-")), clusterSeq.Add(1))
	c := &cluster{
		t:      t,
		dir:    filepath.Join(suite.root, name),
		prefix: time.Now().Format("20060102-150405") + "-" + name,
		opts:   opts,
	}
	if err := os.MkdirAll(c.dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"aws-config", "aws-credentials"} {
		if err := os.WriteFile(filepath.Join(c.dir, f), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	c.proxy = newFaultProxy(t, suite.endpoint)
	c.writeConfig()

	for i := 1; i <= opts.nodes; i++ {
		ports, err := freePorts(4)
		if err != nil {
			t.Fatal(err)
		}
		c.nodes = append(c.nodes, &node{
			c: c, num: i, proxy: c.proxy,
			client: ports[0], peer: ports[1], election: ports[2], healthPort: ports[3],
			dataDir: filepath.Join(c.dir, fmt.Sprintf("data-%d", i)),
			logPath: filepath.Join(c.dir, fmt.Sprintf("netsy-%d.log", i)),
		})
	}

	t.Cleanup(func() {
		for _, n := range c.nodes {
			n.stop(syscall.SIGKILL)
		}
		if t.Failed() {
			for _, n := range c.nodes {
				t.Logf("node %d log: %s\n%s", n.num, n.logPath, tail(n.logPath, 25))
			}
		}
		if os.Getenv("NETSY_E2E_S3_ENDPOINT") != "" {
			c.deleteObjects()
		}
	})
	return c
}

// writeConfig writes the cluster config file from c.opts. Timers are short
// so a test spends seconds, not minutes, waiting on flushes and retries.
func (c *cluster) writeConfig() {
	c.t.Helper()
	cfg := map[string]any{
		"cluster_id": "dev-cluster",
		"storage": map[string]any{
			"provider": "s3", "bucket_name": suite.bucket, "key_prefix": c.prefix,
			"class": "STANDARD", "encryption": "provider-managed",
		},
		"membership": map[string]any{"heartbeat_interval": "500ms"},
		"replication": map[string]any{
			"quorum":       c.opts.quorum,
			"chunk_buffer": map[string]any{"threshold_size_mb": 4, "threshold_age": "1s"},
		},
		"snapshot": map[string]any{
			"threshold_records":      c.opts.thresholdRecords,
			"threshold_size_mb":      10000,
			"cleanup_batch_size":     c.opts.cleanupBatchSize,
			"cleanup_batch_interval": c.opts.cleanupBatchInterval,
			"cleanup_retry_interval": "1s",
			"cleanup_strategy":       c.opts.cleanupStrategy,
		},
		"compaction_interval": "5m",
	}
	if c.opts.deregistrationTimeout != "" {
		cfg["membership"] = map[string]any{"heartbeat_interval": "500ms", "deregistration_timeout": c.opts.deregistrationTimeout}
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		c.t.Fatal(err)
	}
	if err := os.WriteFile(c.configPath(), data, 0o600); err != nil {
		c.t.Fatal(err)
	}
}

func (c *cluster) configPath() string { return filepath.Join(c.dir, "config.json") }

// node returns node num (1-based).
func (c *cluster) node(num int) *node { return c.nodes[num-1] }

// startAll starts node 1, waits for it to become Primary, then starts the
// rest and waits for every node to be healthy.
func (c *cluster) startAll() {
	c.t.Helper()
	c.node(1).start()
	c.waitPrimary()
	for _, n := range c.nodes[1:] {
		n.start()
	}
	c.waitHealthy()
}

// waitPrimary waits for exactly one active Primary and returns it.
func (c *cluster) waitPrimary() *node {
	c.t.Helper()
	var primary *node
	waitFor(c.t, 60*time.Second, "one active Primary", func() (bool, string) {
		var active []int
		for _, n := range c.nodes {
			if n.running() && n.metric(`netsy_state_primary{state="active"}`) == 1 {
				primary = n
				active = append(active, n.num)
			}
		}
		return len(active) == 1, fmt.Sprintf("active Primaries: %v", active)
	})
	return primary
}

// waitHealthy waits for every running node to report Healthy.
func (c *cluster) waitHealthy() {
	c.t.Helper()
	waitFor(c.t, 30*time.Second, "all nodes healthy", func() (bool, string) {
		for _, n := range c.nodes {
			if n.running() && n.metric(`netsy_state_health{state="healthy"}`) != 1 {
				return false, fmt.Sprintf("node %d not healthy", n.num)
			}
		}
		return true, ""
	})
}

// waitQuorumPath waits for the Primary to use the quorum write path with
// want required receipts. Each probe write lets it re-evaluate.
func (c *cluster) waitQuorumPath(want float64) {
	c.t.Helper()
	p := c.waitPrimary()
	i := 0
	waitFor(c.t, 15*time.Second, "quorum write path", func() (bool, string) {
		i++
		p.write(fmt.Sprintf("probe-quorum-%d", i))
		path := p.metric(`netsy_primary_write_path{path="quorum"}`)
		receipts := p.metric("netsy_primary_required_receipts")
		return path == 1 && receipts == want, fmt.Sprintf("quorum=%v required_receipts=%v", path, receipts)
	})
}

// writeKeys writes count new keys named prefix-N through node n and returns
// their names.
func (c *cluster) writeKeys(n *node, prefix string, count int) []string {
	c.t.Helper()
	keys := make([]string, count)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s-%03d", prefix, i)
		n.write(keys[i])
	}
	return keys
}

// writeUntilSnapshot writes keys up to exactly the revision that crosses
// the snapshot record threshold, then waits for that snapshot to be in
// object storage and returns its revision. Writing nothing after the
// triggering revision leaves the cluster quiet, the case where a batched
// chunk lands after its snapshot.
func (c *cluster) writeUntilSnapshot(n *node, prefix string) int64 {
	c.t.Helper()
	before := c.latestSnapshot()
	want := before + int64(c.opts.thresholdRecords)
	for i := 0; ; i++ {
		if rev := n.write(fmt.Sprintf("%s-%03d", prefix, i)); rev >= want {
			want = rev
			break
		}
		if i > 2*c.opts.thresholdRecords {
			c.t.Fatalf("wrote %d keys without reaching revision %d", i, want)
		}
	}
	waitFor(c.t, 10*time.Second, fmt.Sprintf("snapshot at revision %d", want), func() (bool, string) {
		rev := c.latestSnapshot()
		return rev >= want, fmt.Sprintf("latest snapshot %d", rev)
	})
	return want
}

// waitCleanedThrough waits until every revision through snapshot rev is in
// object storage, then until the Primary reports cleanup complete through
// rev and no chunk at or below rev remains. Waiting for the write first
// matters on a quiet cluster, where the chunk holding rev lands after the
// snapshot: checking earlier would pass before a leaked chunk appears.
func (c *cluster) waitCleanedThrough(rev int64) {
	c.t.Helper()
	p := c.waitPrimary()
	waitFor(c.t, 15*time.Second, fmt.Sprintf("revision %d in object storage", rev), func() (bool, string) {
		got := p.metric("netsy_primary_object_storage_revision")
		return got >= float64(rev), fmt.Sprintf("netsy_primary_object_storage_revision=%v", got)
	})
	waitFor(c.t, 15*time.Second, fmt.Sprintf("cleanup through revision %d", rev), func() (bool, string) {
		last := p.metric("netsy_primary_snapshot_cleanup_last_revision")
		var leaked []int64
		for _, r := range c.chunkRevisions() {
			if r <= rev {
				leaked = append(leaked, r)
			}
		}
		return last >= float64(rev) && len(leaked) == 0,
			fmt.Sprintf("cleanup_last_revision=%v chunks<=%d: %v", last, rev, leaked)
	})
}

// assertSameData waits for every running node to serve exactly keys
// (plus any probe keys) with the same contents.
func (c *cluster) assertSameData(keys []string) {
	c.t.Helper()
	want := map[string]bool{}
	for _, k := range keys {
		want[k] = true
	}
	waitFor(c.t, 15*time.Second, "all nodes to serve the same data", func() (bool, string) {
		var first string
		for _, n := range c.nodes {
			if !n.running() {
				continue
			}
			got, digest, err := n.readAll()
			if err != nil {
				return false, fmt.Sprintf("node %d: %v", n.num, err)
			}
			for k := range want {
				if _, ok := got[k]; !ok {
					return false, fmt.Sprintf("node %d missing key %s", n.num, k)
				}
			}
			if first == "" {
				first = digest
			} else if digest != first {
				return false, fmt.Sprintf("node %d digest differs", n.num)
			}
		}
		return true, ""
	})
}

// latestSnapshot returns the highest snapshot revision in the bucket.
func (c *cluster) latestSnapshot() int64 {
	revs := c.revisions("snapshots/")
	if len(revs) == 0 {
		return 0
	}
	return revs[len(revs)-1]
}

// chunkRevisions returns the revisions of all chunk files in the bucket.
func (c *cluster) chunkRevisions() []int64 { return c.revisions("chunks/") }

// revisions lists .netsy objects under prefix and returns their revisions,
// sorted.
func (c *cluster) revisions(prefix string) []int64 {
	c.t.Helper()
	var revs []int64
	p := s3.NewListObjectsV2Paginator(suite.s3, &s3.ListObjectsV2Input{Bucket: aws.String(suite.bucket), Prefix: aws.String(c.prefix + "/" + prefix)})
	for p.HasMorePages() {
		page, err := p.NextPage(c.t.Context())
		if err != nil {
			c.t.Fatalf("list %s: %v", prefix, err)
		}
		for _, obj := range page.Contents {
			base := strings.TrimSuffix(filepath.Base(aws.ToString(obj.Key)), ".netsy")
			if rev, err := strconv.ParseInt(base, 10, 64); err == nil {
				revs = append(revs, rev)
			}
		}
	}
	sort.Slice(revs, func(i, j int) bool { return revs[i] < revs[j] })
	return revs
}

// deleteObjects deletes every object under the cluster's key prefix.
func (c *cluster) deleteObjects() {
	ctx := context.Background()
	p := s3.NewListObjectsV2Paginator(suite.s3, &s3.ListObjectsV2Input{Bucket: aws.String(suite.bucket), Prefix: aws.String(c.prefix + "/")})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return
		}
		var ids []types.ObjectIdentifier
		for _, obj := range page.Contents {
			ids = append(ids, types.ObjectIdentifier{Key: obj.Key})
		}
		if len(ids) > 0 {
			_, _ = suite.s3.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: aws.String(suite.bucket), Delete: &types.Delete{Objects: ids}})
		}
	}
}

// start launches the node's process and keeps it running until stop.
func (n *node) start() {
	n.c.t.Helper()
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd != nil {
		n.c.t.Fatalf("node %d already running", n.num)
	}
	n.stopping = false
	n.launchLocked()
}

// launchLocked starts the process and a goroutine that restarts it if it
// exits on its own. Netsy exits after some startup failures and expects
// to be restarted by its supervisor.
func (n *node) launchLocked() {
	if err := os.MkdirAll(n.dataDir, 0o755); err != nil {
		n.c.t.Error(err)
		return
	}
	logFile, err := os.OpenFile(n.logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		n.c.t.Error(err)
		return
	}
	certs := suite.certsDir
	id := fmt.Sprintf("dev-node-%d", n.num)
	addr := func(port int) string { return fmt.Sprintf("127.0.0.1:%d", port) }
	peer := n.advertisePeer
	if peer == "" {
		peer = addr(n.peer)
	}
	cmd := exec.Command(suite.bin)
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + n.c.dir,
		"AWS_CONFIG_FILE=" + filepath.Join(n.c.dir, "aws-config"),
		"AWS_SHARED_CREDENTIALS_FILE=" + filepath.Join(n.c.dir, "aws-credentials"),
		"AWS_ACCESS_KEY_ID=" + suite.accessKey,
		"AWS_SECRET_ACCESS_KEY=" + suite.secretKey,
		"AWS_REGION=us-east-1",
		"AWS_EC2_METADATA_DISABLED=true",
		"AWS_S3_USE_PATH_STYLE=true",
		"AWS_ENDPOINT_URL=" + n.proxy.URL(),
		"NETSY_CONFIG=" + n.c.configPath(),
		"NETSY_NODE_ID=" + id,
		"NETSY_DATA_DIR=" + n.dataDir,
		"NETSY_BIND_CLIENT=" + addr(n.client), "NETSY_ADVERTISE_CLIENT=" + addr(n.client),
		"NETSY_BIND_PEER=" + addr(n.peer), "NETSY_ADVERTISE_PEER=" + peer,
		"NETSY_BIND_ELECTION=" + addr(n.election), "NETSY_ADVERTISE_ELECTION=" + addr(n.election),
		"NETSY_BIND_HEALTH=" + addr(n.healthPort),
		"NETSY_TLS_CA_CERT=" + filepath.Join(certs, "ca.crt"),
		"NETSY_TLS_SERVER_CERT=" + filepath.Join(certs, id, "server.crt"),
		"NETSY_TLS_SERVER_KEY=" + filepath.Join(certs, id, "server.key"),
		"NETSY_TLS_CLIENT_CERT=" + filepath.Join(certs, id, "peer.crt"),
		"NETSY_TLS_CLIENT_KEY=" + filepath.Join(certs, id, "peer.key"),
	}
	if n.c.opts.persistServerToken {
		cmd.Env = append(cmd.Env, "NETSY_SERVER_TOKEN_PATH="+filepath.Join(n.dataDir, "server-token"))
	}
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		n.c.t.Errorf("start node %d: %v", n.num, err)
		return
	}
	exited := make(chan struct{})
	n.cmd, n.exited = cmd, exited
	go func() {
		_ = cmd.Wait()
		_ = logFile.Close()
		close(exited)
		time.Sleep(500 * time.Millisecond)
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.cmd == cmd && !n.stopping {
			n.launchLocked()
		}
	}()
}

// stop sends sig to the node and waits for it to exit, killing it after
// 10s. It returns the elapsed time and exit code (-1 if killed or absent).
func (n *node) stop(sig syscall.Signal) (time.Duration, int) {
	n.mu.Lock()
	cmd, exited := n.cmd, n.exited
	n.stopping = true
	n.cmd = nil
	if n.etcd != nil {
		_ = n.etcd.Close()
		n.etcd = nil
	}
	n.mu.Unlock()
	if cmd == nil {
		return 0, -1
	}
	start := time.Now()
	_ = cmd.Process.Signal(sig)
	select {
	case <-exited:
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		<-exited
	}
	return time.Since(start), cmd.ProcessState.ExitCode()
}

// signal sends sig to the running process without stopping the node, such
// as SIGSTOP and SIGCONT to pause and resume it.
func (n *node) signal(sig syscall.Signal) {
	n.c.t.Helper()
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd == nil {
		n.c.t.Fatalf("node %d is not running", n.num)
	}
	if err := n.cmd.Process.Signal(sig); err != nil {
		n.c.t.Fatalf("signal node %d: %v", n.num, err)
	}
}

// running reports whether the node has been started and not stopped.
func (n *node) running() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.cmd != nil
}

// wipe deletes the node's data directory. The node must be stopped.
func (n *node) wipe() {
	n.c.t.Helper()
	if err := os.RemoveAll(n.dataDir); err != nil {
		n.c.t.Fatal(err)
	}
}

// metrics returns the node's Prometheus metrics keyed by series, such as
// `netsy_primary_write_path{path="quorum"}`. It is empty if the node is
// not answering.
func (n *node) metrics() map[string]float64 {
	out := map[string]float64{}
	client := http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", n.healthPort))
	if err != nil {
		return out
	}
	defer func() { _ = resp.Body.Close() }()
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 1024*1024), 1024*1024)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		i := strings.LastIndexByte(line, ' ')
		if v, err := strconv.ParseFloat(line[i+1:], 64); err == nil {
			out[line[:i]] = v
		}
	}
	return out
}

// metric returns one series, or 0 when it is missing.
func (n *node) metric(series string) float64 { return n.metrics()[series] }

// etcdClient returns a client for the node's Client API.
func (n *node) etcdClient() *clientv3.Client {
	n.c.t.Helper()
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.etcd != nil {
		return n.etcd
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(suite.certsDir, "client.crt"), filepath.Join(suite.certsDir, "client.key"))
	if err != nil {
		n.c.t.Fatal(err)
	}
	caPEM, err := os.ReadFile(filepath.Join(suite.certsDir, "ca.crt"))
	if err != nil {
		n.c.t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{fmt.Sprintf("127.0.0.1:%d", n.client)},
		DialTimeout: 5 * time.Second,
		TLS:         &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: pool, MinVersion: tls.VersionTLS12},
	})
	if err != nil {
		n.c.t.Fatal(err)
	}
	n.etcd = cli
	return cli
}

// write creates key through the node and returns its revision, retrying
// briefly while the cluster settles. Netsy implements writes as Txn only,
// so this is a create-if-absent Txn, like kube-apiserver's.
func (n *node) write(key string) (revision int64) {
	n.c.t.Helper()
	var lastErr error
	for range 50 {
		ctx, cancel := context.WithTimeout(n.c.t.Context(), 5*time.Second)
		resp, err := n.etcdClient().Txn(ctx).
			If(clientv3.Compare(clientv3.ModRevision(key), "=", 0)).
			Then(clientv3.OpPut(key, "v-"+key)).
			Commit()
		cancel()
		if err == nil {
			if !resp.Succeeded {
				n.c.t.Fatalf("write %s: key already exists", key)
			}
			return resp.Header.Revision
		}
		lastErr = err
		time.Sleep(100 * time.Millisecond)
	}
	n.c.t.Fatalf("write %s through node %d: %v", key, n.num, lastErr)
	return 0
}

// readAll returns every key and value the node serves, and a digest of
// them. Reads are served from the node's own database.
func (n *node) readAll() (kvs map[string]string, digest string, err error) {
	ctx, cancel := context.WithTimeout(n.c.t.Context(), 5*time.Second)
	defer cancel()
	resp, err := n.etcdClient().Get(ctx, "", clientv3.WithPrefix())
	if err != nil {
		return nil, "", err
	}
	kvs = map[string]string{}
	lines := make([]string, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		kvs[string(kv.Key)] = string(kv.Value)
		lines = append(lines, string(kv.Key)+"="+string(kv.Value))
	}
	sort.Strings(lines)
	sum := sha256.Sum256([]byte(strings.Join(lines, "\n")))
	return kvs, hex.EncodeToString(sum[:]), nil
}

// logContains reports whether the node's log contains s.
func (n *node) logContains(s string) bool {
	data, _ := os.ReadFile(n.logPath)
	return bytes.Contains(data, []byte(s))
}

// faultProxy sits between the nodes and object storage, counts list and
// bulk delete requests, and can make deletes or leadership writes fail.
type faultProxy struct {
	srv           *httptest.Server
	mode          atomic.Value // empty passes requests through
	delayedDelete atomic.Pointer[http.Request]
	lists         atomic.Int64
	bulkDeletes   atomic.Int64
}

// newFaultProxy starts a proxy to upstream that is closed with the test.
func newFaultProxy(t *testing.T, upstream string) *faultProxy {
	u, err := url.Parse(upstream)
	if err != nil {
		t.Fatal(err)
	}
	p := &faultProxy{}
	p.mode.Store("")
	rp := httputil.NewSingleHostReverseProxy(u)
	p.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if p.mode.Load() == "delay-deregistration" && r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "/nodes/") {
			// Let the Primary retry while the original request is still in flight.
			pending := r.Clone(context.Background())
			pending.Body = http.NoBody
			if p.delayedDelete.CompareAndSwap(nil, pending) {
				w.WriteHeader(http.StatusGatewayTimeout)
				return
			}
		}
		if p.mode.Load() == "block-deregistration" && strings.Contains(r.URL.Path, "/nodes/") && r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if p.mode.Load() == "block-chunks" && strings.Contains(r.URL.Path, "/chunks/") && r.Method == http.MethodPut {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if p.mode.Load() == "block-leadership" && strings.HasSuffix(r.URL.Path, "/leader/primary.json") && r.Method == http.MethodPut {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		_, isBulkDelete := r.URL.Query()["delete"]
		isBulkDelete = isBulkDelete && r.Method == http.MethodPost
		if r.Method == http.MethodGet && r.URL.Query().Get("list-type") != "" {
			p.lists.Add(1)
		}
		if isBulkDelete {
			p.bulkDeletes.Add(1)
		}
		if isBulkDelete || r.Method == http.MethodDelete {
			switch p.mode.Load().(string) {
			case "server-error":
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>InternalError</Code><Message>injected</Message></Error>`)
				return
			case "key-errors":
				if isBulkDelete {
					writeKeyErrors(w, r)
					return
				}
			}
		}
		rp.ServeHTTP(w, r)
	}))
	t.Cleanup(p.srv.Close)
	return p
}

// URL returns the proxy's endpoint.
func (p *faultProxy) URL() string { return p.srv.URL }

// setMode selects a storage fault; "" passes requests through.
func (p *faultProxy) setMode(mode string) { p.mode.Store(mode) }

// writeKeyErrors answers a DeleteObjects request with an AccessDenied
// error for every key, deleting nothing.
func writeKeyErrors(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Objects []struct {
			Key string `xml:"Key"`
		} `xml:"Object"`
	}
	body, _ := io.ReadAll(r.Body)
	_ = xml.Unmarshal(body, &req)
	var sb strings.Builder
	sb.WriteString(`<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
	for _, o := range req.Objects {
		fmt.Fprintf(&sb, "<Error><Key>%s</Key><Code>AccessDenied</Code><Message>injected</Message></Error>", o.Key)
	}
	sb.WriteString("</DeleteResult>")
	w.Header().Set("Content-Type", "application/xml")
	_, _ = io.WriteString(w, sb.String())
}

// waitFor polls cond every 100ms until it returns true, failing the test
// with cond's last detail after timeout.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ok, detail := cond()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s: %s", timeout, what, detail)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// tail returns the last n lines of the file at path.
func tail(path string, n int) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return err.Error()
	}
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}
