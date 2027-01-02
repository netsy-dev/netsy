// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package healthserver

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/netsy-dev/netsy/v2/internal/metrics"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
)

// Database is the local database the read checks use.
type Database interface {
	LatestRevision() (int64, error)
}

// Server serves etcd's /health, /livez and /readyz HTTP endpoints, with
// the same checks, query parameters and responses as etcd.
type Server struct {
	logger       *slog.Logger
	state        *nodestate.State
	db           atomic.Pointer[Database]
	replicaReady atomic.Pointer[func() bool]
	server       *http.Server
	listener     net.Listener
}

// check is one named /livez or /readyz check. It returns nil if it passes.
type check struct {
	name string
	run  func() error
}

// New creates a Server bound to addr. When reg is non-nil, a /metrics
// endpoint is registered alongside the health endpoints. Call Start to
// begin serving, as early as possible so liveness probes pass during
// startup, and SetDatabase once the local database is open.
func New(logger *slog.Logger, addr string, state *nodestate.State, reg *prometheus.Registry) (*Server, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}

	mux := http.NewServeMux()
	s := &Server{
		logger:   logger,
		state:    state,
		listener: ln,
		server:   &http.Server{Handler: mux},
	}
	mux.HandleFunc("/health", s.handleHealth)
	// etcd's /livez checks local reads, and its /readyz also checks
	// alarms, cluster consensus and that the member isn't a learner.
	s.installChecks(mux, "/livez", check{"serializable_read", s.serializableRead})
	s.installChecks(mux, "/readyz",
		check{"data_corruption", s.dataCorruption},
		check{"serializable_read", s.serializableRead},
		check{"linearizable_read", s.linearizableRead},
		check{"non_learner", func() error { return nil }}, // Netsy has no learners
	)
	if reg != nil {
		mux.Handle("/metrics", metrics.Handler(reg))
	}
	return s, nil
}

// SetDatabase gives the read checks the local database once it is open.
func (s *Server) SetDatabase(db Database) {
	s.db.Store(&db)
}

// SetReplicaReady installs the current-term catch-up check before bootstrap.
func (s *Server) SetReplicaReady(ready func() bool) {
	s.replicaReady.Store(&ready)
}

// Start serves HTTP requests in a new goroutine.
func (s *Server) Start() {
	go func() {
		if err := s.server.Serve(s.listener); err != nil && err != http.ErrServerClosed {
			s.logger.Error("health server error", "error", err)
		}
	}()
}

// Close shuts down the HTTP server gracefully.
func (s *Server) Close() {
	_ = s.server.Close()
}

// dataCorruption fails when the Node isn't Healthy, the case in which the
// Client API's Alarm RPC reports a CORRUPT alarm.
func (s *Server) dataCorruption() error {
	if s.state.Health() != nodestate.HealthHealthy {
		return errors.New("alarm activated: CORRUPT")
	}
	return nil
}

// serializableRead reads from the local database, which serves all reads.
// It passes before the database is open, so liveness probes don't restart
// a Node that is still starting. The Node is Loading until then, so
// dataCorruption keeps it unready.
func (s *Server) serializableRead() error {
	db := s.db.Load()
	if db == nil {
		return nil
	}
	_, err := (*db).LatestRevision()
	return err
}

// linearizableRead fails when the cluster has no Primary, Netsy's
// equivalent of etcd having no leader: it can't take writes, and this
// Node may be missing writes buffered on the lost Primary.
func (s *Server) linearizableRead() error {
	if cs := s.state.ClusterState(); cs.Primary.NodeID == "" || cs.PrimaryState != nodestate.PrimaryActive {
		return errors.New("no primary")
	}
	switch s.state.Primary() {
	case nodestate.PrimaryActive:
		return nil
	case nodestate.PrimaryReplica:
		if ready := s.replicaReady.Load(); ready != nil && (*ready)() {
			return nil
		}
		return errors.New("replica has not caught up")
	default:
		return errors.New("no primary")
	}
}

// health is etcd's /health response body.
type health struct {
	Health string `json:"health"`
	Reason string `json:"reason"`
}

// handleHealth serves etcd's /health. It fails on an alarm not listed in
// ?exclude, on having no Primary unless ?serializable=true, and on a
// failed local read, with etcd's reasons.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if !allowGet(w, r) {
		return
	}
	q := r.URL.Query()
	h := health{Health: "true"}
	switch {
	case s.dataCorruption() != nil && !slices.Contains(q["exclude"], "CORRUPT"):
		h = health{Health: "false", Reason: "ALARM CORRUPT"}
	case q.Get("serializable") != "true" && s.linearizableRead() != nil:
		h = health{Health: "false", Reason: "RAFT NO LEADER"}
	default:
		if err := s.serializableRead(); err != nil {
			h = health{Health: "false", Reason: fmt.Sprintf("RANGE ERROR:%s", err)}
		}
	}
	d, _ := json.Marshal(h)
	if h.Health != "true" {
		http.Error(w, string(d), http.StatusServiceUnavailable)
		return
	}
	_, _ = w.Write(d)
}

// installChecks serves root, which runs every check not listed in
// ?exclude, and root/<name> for each check alone, as etcd does.
func (s *Server) installChecks(mux *http.ServeMux, root string, checks ...check) {
	mux.HandleFunc(root, func(w http.ResponseWriter, r *http.Request) {
		excluded := r.URL.Query()["exclude"]
		var run []check
		for _, c := range checks {
			if !slices.Contains(excluded, c.name) {
				run = append(run, c)
			}
		}
		serveChecks(w, r, run)
	})
	for _, c := range checks {
		mux.HandleFunc(root+"/"+c.name, func(w http.ResponseWriter, r *http.Request) {
			serveChecks(w, r, []check{c})
		})
	}
}

// serveChecks runs checks and answers "ok", or 503 listing each check's
// result. ?verbose lists the results on success too.
func serveChecks(w http.ResponseWriter, r *http.Request, checks []check) {
	if !allowGet(w, r) {
		return
	}
	var out strings.Builder
	failed := false
	for _, c := range checks {
		if err := c.run(); err != nil {
			fmt.Fprintf(&out, "[-]%s failed: %v\n", c.name, err)
			failed = true
		} else {
			fmt.Fprintf(&out, "[+]%s ok\n", c.name)
		}
	}
	if failed {
		http.Error(w, out.String(), http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if _, verbose := r.URL.Query()["verbose"]; verbose {
		_, _ = fmt.Fprint(w, out.String())
	}
	_, _ = fmt.Fprint(w, "ok\n")
}

// allowGet answers 405 to anything but GET, as etcd does, and reports
// whether the request is a GET.
func allowGet(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodGet {
		return true
	}
	w.Header().Set("Allow", http.MethodGet)
	http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
	return false
}
