// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

// Package e2e runs end-to-end tests against real Netsy processes, built
// with make build, using SeaweedFS as S3-compatible object storage.
//
// The tests only run when NETSY_E2E=1 is set; use make e2e. Every test
// starts its own 1-node or 3-node cluster on free ports with its own data
// directories and bucket, so tests run in parallel and never touch the
// make start dev environment.
//
// Environment variables:
//
//	NETSY_E2E=1            enable the tests
//	NETSY_E2E_BIN          netsy binary (default: bin/netsy)
//	NETSY_E2E_WEED         SeaweedFS binary (default: weed on PATH)
//	NETSY_E2E_S3_ENDPOINT  use an existing S3-compatible endpoint instead of
//	                       starting SeaweedFS; credentials come from
//	                       AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY
//	NETSY_E2E_S3_BUCKET    bucket to use (default: netsy-e2e, created if
//	                       missing); each cluster uses its own key prefix
//	NETSY_E2E_KEEP=1       keep the temp directory (logs, data) after a pass
//
// On failure the temp directory is always kept and its path is printed.
package e2e
