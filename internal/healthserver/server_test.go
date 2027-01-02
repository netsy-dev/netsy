// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package healthserver

import (
	"errors"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/netsy-dev/netsy/v2/internal/nodestate"
)

// fakeDB is a local database whose reads return err.
type fakeDB struct{ err error }

func (f fakeDB) LatestRevision() (int64, error) { return 0, f.err }

// node describes the Node state a request is answered from.
type node struct {
	degraded   bool
	noPrimary  bool
	starting   bool
	catchingUp bool
	noDB       bool
	dbErr      error
}

// TestEndpoints checks each endpoint's status and body against etcd's for
// the same situation, as served by etcd's server/etcdserver/api/etcdhttp.
// Failures end in a blank line there too, as http.Error adds a newline.
func TestEndpoints(t *testing.T) {
	tests := []struct {
		name       string
		node       node
		method     string
		path       string
		wantStatus int
		wantBody   string // exact body, or substring if wantSub
		wantSub    bool
	}{
		// /health: alarms, then leader, then a read.
		{"health ok", node{}, "GET", "/health", 200, `{"health":"true","reason":""}`, false},
		{"health no primary", node{noPrimary: true}, "GET", "/health", 503, `{"health":"false","reason":"RAFT NO LEADER"}` + "\n", false},
		{"health serializable skips primary", node{noPrimary: true}, "GET", "/health?serializable=true", 200, `{"health":"true","reason":""}`, false},
		{"health degraded is an alarm", node{degraded: true}, "GET", "/health", 503, `{"health":"false","reason":"ALARM CORRUPT"}` + "\n", false},
		{"health excluded alarm", node{degraded: true}, "GET", "/health?exclude=CORRUPT", 200, `{"health":"true","reason":""}`, false},
		{"health read error", node{dbErr: errors.New("disk I/O error")}, "GET", "/health", 503, `{"health":"false","reason":"RANGE ERROR:disk I/O error"}` + "\n", false},
		{"health rejects POST", node{}, "POST", "/health", 405, "Method Not Allowed\n", false},

		// /livez: local reads only.
		{"livez ok", node{}, "GET", "/livez", 200, "ok\n", false},
		{"livez ignores degraded and no primary", node{degraded: true, noPrimary: true}, "GET", "/livez", 200, "ok\n", false},
		{"livez before the database opens", node{noDB: true}, "GET", "/livez", 200, "ok\n", false},
		{"livez read error", node{dbErr: errors.New("disk I/O error")}, "GET", "/livez", 503, "[-]serializable_read failed: disk I/O error\n\n", false},
		{"livez verbose", node{}, "GET", "/livez?verbose", 200, "[+]serializable_read ok\nok\n", false},

		// /readyz: every check, each also on its own path.
		{"readyz ok", node{}, "GET", "/readyz", 200, "ok\n", false},
		{"readyz during catch-up", node{catchingUp: true}, "GET", "/readyz", 503, "[-]linearizable_read failed: replica has not caught up\n", true},
		{"readyz during audit", node{starting: true}, "GET", "/readyz", 503, "[-]linearizable_read failed: no primary\n", true},
		{"readyz verbose", node{}, "GET", "/readyz?verbose", 200, "[+]data_corruption ok\n[+]serializable_read ok\n[+]linearizable_read ok\n[+]non_learner ok\nok\n", false},
		{"readyz no primary", node{noPrimary: true}, "GET", "/readyz", 503, "[-]linearizable_read failed: no primary\n", true},
		{"readyz excluded check", node{noPrimary: true}, "GET", "/readyz?exclude=linearizable_read", 200, "ok\n", false},
		{"readyz degraded", node{degraded: true}, "GET", "/readyz", 503, "[-]data_corruption failed: alarm activated: CORRUPT\n", true},
		{"readyz still loading", node{noDB: true, degraded: true}, "GET", "/readyz", 503, "[-]data_corruption failed", true},
		{"readyz single check", node{noPrimary: true}, "GET", "/readyz/linearizable_read", 503, "[-]linearizable_read failed: no primary\n\n", false},
		{"readyz single passing check", node{noPrimary: true}, "GET", "/readyz/serializable_read", 200, "ok\n", false},
		{"readyz rejects POST", node{}, "POST", "/readyz", 405, "Method Not Allowed\n", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newTestServer(t, tt.node)
			rec := httptest.NewRecorder()
			s.server.Handler.ServeHTTP(rec, httptest.NewRequest(tt.method, tt.path, nil))

			if rec.Code != tt.wantStatus {
				t.Errorf("%s %s status = %d, want %d", tt.method, tt.path, rec.Code, tt.wantStatus)
			}
			body := rec.Body.String()
			if tt.wantSub && !strings.Contains(body, tt.wantBody) || !tt.wantSub && body != tt.wantBody {
				t.Errorf("%s %s body = %q, want %q", tt.method, tt.path, body, tt.wantBody)
			}
		})
	}
}

// newTestServer returns a Server answering from a Node in state n.
func newTestServer(t *testing.T, n node) *Server {
	t.Helper()
	state := nodestate.New(slog.Default())
	if !n.degraded {
		_ = state.SetHealth(nodestate.HealthHealthy)
	}
	if !n.noPrimary {
		role := nodestate.PrimaryActive
		if n.starting {
			role = nodestate.PrimaryStarting
		}
		state.SetClusterState(nodestate.ClusterState{Primary: nodestate.NodeInfo{NodeID: "node-1"}, PrimaryState: role})
	}
	s, err := New(slog.Default(), "127.0.0.1:0", state, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.listener.Close() })
	s.SetReplicaReady(func() bool { return !n.catchingUp })
	if !n.noDB {
		s.SetDatabase(fakeDB{err: n.dbErr})
	}
	return s
}
