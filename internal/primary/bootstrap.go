// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package primary

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/podplane/adapters/storage"

	"github.com/netsy-dev/netsy/v2/internal/datastore"
	"github.com/netsy-dev/netsy/v2/internal/discovery"
	"github.com/netsy-dev/netsy/v2/internal/nodestate"
)

// bootstrap loads the Primary's node map from the registration files under
// nodes/ and the member IDs in members.json. If no Nodes are registered,
// the Primary registers itself first.
//
// In a new Cluster, the first Primary promotes any bootstrap.netsy snapshot
// before creating members.json.
func (s *Server) bootstrap(ctx context.Context, local discovery.NodeRegistration) error {
	regs, err := discovery.ListNodeRegistrations(ctx, s.storageClient)
	if err != nil {
		return fmt.Errorf("list node registrations: %w", err)
	}
	if len(regs) != 0 && !slices.ContainsFunc(regs, local.Matches) {
		return fmt.Errorf("lease holder %s has no matching registration", local.NodeID)
	}

	mf, err := discovery.ReadMembersFile(ctx, s.storageClient)
	if errors.Is(err, storage.ErrNotFound) {
		if len(regs) != 0 {
			return fmt.Errorf("registered nodes have no members file")
		}
		// Creating members.json marks bootstrap as complete.
		if _, err := datastore.PromoteBootstrapSnapshot(ctx, s.storageClient, s.config.DataDir); err != nil {
			return fmt.Errorf("promote bootstrap snapshot: %w", err)
		}
		mf = discovery.MembersFile{ClusterID: s.config.ClusterID, Members: make(map[string]uint64)}
	} else if err != nil {
		return fmt.Errorf("read members file: %w", err)
	}
	if mf.ClusterID != s.config.ClusterID || mf.Members == nil {
		return fmt.Errorf("invalid members file for cluster %s", s.config.ClusterID)
	}
	if len(regs) == 0 {
		if _, ok := discovery.FindMemberID(mf, local.NodeID); !ok {
			mf.Members[local.NodeID] = discovery.AllocateMemberID(mf)
			if err := discovery.WriteMembersFile(ctx, s.storageClient, mf); err != nil {
				return fmt.Errorf("assign first member ID: %w", err)
			}
		}
		regs = append(regs, local)
	}
	for _, reg := range regs {
		if mf.Members[reg.NodeID] == 0 {
			return fmt.Errorf("missing member ID for registered node %s", reg.NodeID)
		}
	}
	// Refresh each registration so a delayed delete from the previous Primary
	// can't remove it. If the delete happened first, restart the election.
	if err := s.requireLeader(); err != nil {
		return err
	}
	var wg sync.WaitGroup
	errs := make([]error, len(regs))
	for i := range regs {
		wg.Go(func() {
			errs[i] = discovery.WriteNodeRegistration(ctx, s.storageClient, &regs[i])
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return err
	}
	for _, reg := range regs {
		s.addNode(reg, mf.Members[reg.NodeID])
	}
	s.nodeMap.SetReady()
	s.logger.Info("primary bootstrap complete", "node_count", len(regs))
	return nil
}

// addNode records a Node's registration and sets its initial health to Loading.
func (s *Server) addNode(reg discovery.NodeRegistration, id uint64) {
	s.nodeMap.Add(nodeEntry{
		NodeID:                 reg.NodeID,
		RegistrationVersion:    reg.Version,
		MemberID:               id,
		ClientAdvertiseAddress: reg.ClientAdvertiseAddress,
		PeerAdvertiseAddress:   reg.PeerAdvertiseAddress,
		LastHeartbeat:          time.Now(),
		HealthState:            nodestate.HealthLoading,
		PrimaryState:           nodestate.PrimaryReplica,
	})
}
