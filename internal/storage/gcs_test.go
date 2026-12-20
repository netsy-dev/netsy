// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	gcsstorage "cloud.google.com/go/storage"
	"google.golang.org/api/option"

	"github.com/netsy-dev/netsy/v2/internal/config"
)

// TestGCSPutIfMatchETag checks the upload condition and generation without a read.
func TestGCSPutIfMatchETag(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Query().Get("ifGenerationMatch") != "41" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"generation":"42"}`))
	}))
	t.Cleanup(srv.Close)
	client, err := gcsstorage.NewClient(t.Context(), option.WithEndpoint(srv.URL), option.WithoutAuthentication())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	cfg := &config.Config{}
	cfg.Storage.BucketName = "bucket"
	p := &gcsProvider{client: client, config: cfg, logger: slog.Default()}
	for _, match := range []string{"0", "41bad"} {
		if tag, err := p.PutIfMatchETag(t.Context(), "lease", nil, match); err != ErrPrecondition || tag != "" {
			t.Fatalf("invalid generation %q: got %q, %v", match, tag, err)
		}
	}
	if tag, err := p.PutIfMatchETag(t.Context(), "lease", []byte("data"), "41"); err != nil || tag != "42" {
		t.Fatalf("conditional upload: got %q, %v", tag, err)
	}
}
