// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package replication

import "github.com/netsy-dev/netsy/v2/internal/nodestate"

// degradeSelf transitions this Replica to Degraded once and logs the cause.
func (f *Follower) degradeSelf(reason string, cause error) {
	if f.state.Health() != nodestate.HealthHealthy {
		return
	}

	if err := f.state.SetHealth(nodestate.HealthDegraded); err != nil {
		f.logger.Warn("failed to self-degrade replica",
			"reason", reason,
			"cause", cause,
			"error", err,
		)
		return
	}

	f.logger.Warn("replica self-degraded",
		"reason", reason,
		"cause", cause,
	)
}
