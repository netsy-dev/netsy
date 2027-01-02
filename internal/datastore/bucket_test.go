// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package datastore

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/podplane/adapters/storage"

	"github.com/netsy-dev/netsy/v2/internal/config"
)

// TestS3BucketSettings checks the prefix, write condition, storage class and encryption on an S3 upload.
func TestS3BucketSettings(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || r.URL.Path != "/bucket/cluster/leader/primary.json" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		for header, want := range map[string]string{
			"If-None-Match":                               "*",
			"X-Amz-Storage-Class":                         "STANDARD_IA",
			"X-Amz-Server-Side-Encryption":                "aws:kms",
			"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": "test-key",
		} {
			if got := r.Header.Get(header); got != want {
				t.Errorf("%s = %q, want %q", header, got, want)
			}
		}
		w.Header().Set("ETag", `"version"`)
	}))
	t.Cleanup(srv.Close)
	t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_ROLE_ARN", "")
	t.Setenv("AWS_S3_USE_PATH_STYLE", "true")
	cfg := config.StorageConfig{
		Provider: "s3", BucketName: "bucket", KeyPrefix: "cluster",
		Class: "STANDARD_IA", Encryption: "customer-managed", KMSKeyID: "test-key",
	}
	b, cleanup, err := OpenBucket(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	if _, err := storage.PutBytes(t.Context(), b, "leader/primary.json", []byte("data"), storage.IfNotExist()); err != nil {
		t.Fatal(err)
	}
}

// TestGCSRegistrationVersion checks that deletion targets the GCS generation read during discovery.
func TestGCSRegistrationVersion(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Method == http.MethodDelete {
			if q.Get("ifGenerationMatch") != "42" {
				t.Errorf("unexpected delete: %s", r.URL)
			}
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
		if r.Method != http.MethodPost || q.Get("ifGenerationMatch") != "41" || q.Get("name") != "cluster/nodes/a.json" || q.Get("kmsKeyName") != "test-key" {
			t.Errorf("unexpected upload: %s %s", r.Method, r.URL)
		}
		w.Header().Set("Content-Type", "application/json")
		// The GCS client checks the CRC32C of the uploaded bytes ("data").
		_, _ = w.Write([]byte(`{"generation":"42","crc32c":"rth90Q=="}`))
	}))
	t.Cleanup(srv.Close)
	t.Setenv("STORAGE_EMULATOR_HOST", srv.URL)
	cfg := config.StorageConfig{
		Provider: "gcs", BucketName: "bucket", KeyPrefix: "cluster/",
		Class: "STANDARD", Encryption: "customer-managed", KMSKeyID: "test-key",
	}
	b, cleanup, err := OpenBucket(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	info, err := storage.PutBytes(t.Context(), b, "nodes/a.json", []byte("data"), storage.IfMatch("41"))
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Delete(t.Context(), "nodes/a.json", storage.IfMatch(info.Version)); !errors.Is(err, storage.ErrPreconditionFailed) {
		t.Fatalf("stale delete: %v", err)
	}
}
