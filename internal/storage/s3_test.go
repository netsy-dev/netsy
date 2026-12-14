// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package storage

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// TestIsPreconditionFailed checks which S3 error responses to a conditional
// write count as a failed precondition. Each response's request ID contains
// "412", so matching on the error text would wrongly count all of them.
func TestIsPreconditionFailed(t *testing.T) {
	tests := []struct {
		status int
		code   string
		want   bool
	}{
		{http.StatusPreconditionFailed, "PreconditionFailed", true},
		{http.StatusForbidden, "AccessDenied", false},
		// A concurrent conditional write; callers retry it as a normal error.
		{http.StatusConflict, "ConditionalRequestConflict", false},
	}
	for _, tt := range tests {
		t.Run(tt.code, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(`<Error><Code>` + tt.code + `</Code><Message>m</Message><RequestId>4120412</RequestId></Error>`))
			}))
			t.Cleanup(srv.Close)

			client := s3.New(s3.Options{
				Region:           "us-east-1",
				BaseEndpoint:     aws.String(srv.URL),
				UsePathStyle:     true,
				RetryMaxAttempts: 1,
				Credentials:      aws.AnonymousCredentials{},
			})
			_, err := client.PutObject(t.Context(), &s3.PutObjectInput{
				Bucket:  aws.String("bucket"),
				Key:     aws.String("key"),
				IfMatch: aws.String(`"etag"`),
			})
			if err == nil {
				t.Fatal("PutObject succeeded, want an error")
			}
			if got := isPreconditionFailed(err); got != tt.want {
				t.Fatalf("isPreconditionFailed(%v) = %v, want %v", err, got, tt.want)
			}
		})
	}
}
