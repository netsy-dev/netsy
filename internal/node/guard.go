// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package node

import (
	"fmt"
	"log/slog"
	"sync"
)

// ElectorGuard rejects cluster state pushes from Electors that have been
// replaced, using the s3lect leadership term carried in each push.
//
// Every s3lect claim of the Elector lockfile gets a higher term than the
// last, and only one Node can hold each term. A push with a lower term
// than the highest seen comes from an Elector that was paused or
// partitioned and replaced, whatever the clocks say. A push with the same
// term from a different Node means two Nodes claim the same term, which
// s3lect should never allow.
//
// Electors that don't send a term push term 0, which is accepted until a
// push with a term arrives.
type ElectorGuard struct {
	logger *slog.Logger

	mu      sync.Mutex
	term    uint64 // highest term seen
	elector string // Node ID of the Elector that pushed term
}

// NewElectorGuard creates a new split-brain guard.
func NewElectorGuard(logger *slog.Logger) *ElectorGuard {
	return &ElectorGuard{logger: logger}
}

// Check accepts a push from electorNodeID with the given term, or returns
// an error if a newer Elector has already pushed.
func (g *ElectorGuard) Check(electorNodeID string, term uint64) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	if term < g.term || (term == g.term && term != 0 && electorNodeID != g.elector) {
		g.logger.Error("rejected cluster state push from a replaced elector",
			"current", g.elector,
			"current_term", g.term,
			"rejected", electorNodeID,
			"rejected_term", term,
		)
		return fmt.Errorf("elector %s pushed term %d, but elector %s already pushed term %d",
			electorNodeID, term, g.elector, g.term)
	}

	if electorNodeID != g.elector || term != g.term {
		g.logger.Info("elector changed",
			"previous", g.elector,
			"previous_term", g.term,
			"new", electorNodeID,
			"new_term", term,
		)
	}
	g.term = term
	g.elector = electorNodeID
	return nil
}
