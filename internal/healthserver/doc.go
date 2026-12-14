// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

// Package healthserver provides etcd-compatible unencrypted HTTP /health,
// /livez and /readyz endpoints, driven by the Node's Health State, the cluster's
// Primary and reads from the local database.
package healthserver
