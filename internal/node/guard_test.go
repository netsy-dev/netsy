// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package node

import (
	"log/slog"
	"testing"
)

// TestElectorGuard checks which pushes the guard accepts after earlier ones.
func TestElectorGuard(t *testing.T) {
	type push struct {
		elector string
		term    uint64
	}
	tests := []struct {
		name   string
		before []push
		push   push
		wantOK bool
	}{
		{"first push", nil, push{"a", 5}, true},
		{"same elector and term", []push{{"a", 5}}, push{"a", 5}, true},
		{"higher term from new elector", []push{{"a", 5}}, push{"b", 6}, true},
		{"old elector returns with a new term", []push{{"a", 5}, {"b", 6}}, push{"a", 7}, true},
		{"replaced elector pushes its old term", []push{{"a", 5}, {"b", 6}}, push{"a", 5}, false},
		{"lower term from a third elector", []push{{"a", 5}, {"b", 6}}, push{"c", 4}, false},
		{"same term from another elector", []push{{"a", 5}}, push{"b", 5}, false},
		{"electors without terms", []push{{"a", 0}}, push{"b", 0}, true},
		{"no term after a term", []push{{"a", 5}}, push{"b", 0}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := NewElectorGuard(slog.Default())
			for _, p := range tt.before {
				if err := g.Check(p.elector, p.term); err != nil {
					t.Fatalf("setup push %+v: %v", p, err)
				}
			}
			err := g.Check(tt.push.elector, tt.push.term)
			if gotOK := err == nil; gotOK != tt.wantOK {
				t.Fatalf("Check(%q, %d) error = %v, want ok %v", tt.push.elector, tt.push.term, err, tt.wantOK)
			}
		})
	}
}
