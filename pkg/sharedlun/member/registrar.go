// SPDX-License-Identifier: Apache-2.0

/*
Copyright 2026 Cozystack contributors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package member

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
)

// ReasonKeyCollision is written into a node's entry when the hash of its
// name equals another member's, so the keys could not tell them apart.
const ReasonKeyCollision = "KeyCollision: the key of this node would equal the key of node "

// errNoEntry: the space runs without reservations, or has no entry for
// this node yet.
var errNoEntry = errors.New("no reservation entry for this node yet")

// Swept records the spaces whose orphan sweep (D23) finished cleanly since
// this satellite started. A node registers its key only after that, so it
// never regains write access while it still maps an LV it may not hold.
// A nil Swept counts every space as swept.
type Swept struct {
	mu   sync.Mutex
	done map[string]bool
}

// Mark records a clean sweep of spaceID.
func (s *Swept) Mark(spaceID string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.done == nil {
		s.done = map[string]bool{}
	}

	s.done[spaceID] = true
}

// Done reports whether spaceID was swept cleanly since start.
func (s *Swept) Done(spaceID string) bool {
	if s == nil {
		return true
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	return s.done[spaceID]
}

// register is this node's part of the fence (D44), on every pass of the
// runner: it checks that its key is registered through its current path,
// and registers the key only when a direct read of the space says it may.
// It never registers again by itself after finding its key gone: it
// writes Unregistered, and the coordinator grants the next epoch.
func (r *Runner) register(ctx context.Context, spaceID string) error {
	if r.Reservations == nil {
		return nil
	}

	space, own, err := r.ownEntry(ctx, spaceID)
	if err != nil || own.State == crdv1alpha1.SharedSpaceNodeFenced {
		return err
	}

	devs, err := r.Devices.Resolve(ctx, space.Status.PVUUIDs)
	if err != nil || len(devs) != 1 {
		return fmt.Errorf("resolve the PV of %s: %w", spaceID, err)
	}

	dev, err := r.Reservations.Open(devs[0])
	if err != nil {
		return fmt.Errorf("open %s: %w", devs[0], err)
	}
	defer func() { _ = dev.Close() }()

	key := reservation.Key(r.Node, own.KeyEpoch)

	if own.State == crdv1alpha1.SharedSpaceNodeRegistered {
		return r.check(ctx, spaceID, dev, own, key)
	}

	if other := r.collision(space.Status.Reservations.Nodes); other != "" {
		return r.writeEntry(ctx, spaceID, own, crdv1alpha1.SharedSpaceNodeUnregistered, ReasonKeyCollision+other)
	}

	// A node that reported its key lost waits for the next epoch: it
	// never registers again by itself (D44).
	if own.Reason == coordinator.ReasonRegistrationLost || !r.Swept.Done(spaceID) {
		return nil
	}

	err = registerKey(dev, r.Node, own.KeyEpoch)
	if err != nil {
		return fmt.Errorf("register %s: %w", reservation.FormatKey(key), err)
	}

	r.Log.Info("registered the reservation key", "space", spaceID, "key", reservation.FormatKey(key))

	return r.writeEntry(ctx, spaceID, own, crdv1alpha1.SharedSpaceNodeRegistered, "")
}

// ownEntry reads the space directly and this node's entry, when the space
// runs with reservations; a space without them answers errNoEntry.
func (r *Runner) ownEntry(ctx context.Context, spaceID string) (*crdv1alpha1.SharedSpace,
	crdv1alpha1.SharedSpaceNodeReservation, error,
) {
	var space crdv1alpha1.SharedSpace

	err := r.reader().Get(ctx, client.ObjectKey{Name: spaceID}, &space)
	if err != nil {
		return nil, crdv1alpha1.SharedSpaceNodeReservation{}, fmt.Errorf("get shared space %s: %w", spaceID, err)
	}

	state := space.Status.Reservations.State
	if space.Spec.Reservations == crdv1alpha1.SharedSpaceReservationsDisabled ||
		state == crdv1alpha1.SharedSpaceReservationsUnsupported ||
		state == crdv1alpha1.SharedSpaceReservationsStateDisabled || len(space.Status.PVUUIDs) != 1 {
		return nil, crdv1alpha1.SharedSpaceNodeReservation{}, errNoEntry
	}

	nodes := space.Status.Reservations.Nodes

	i := slices.IndexFunc(nodes, func(e crdv1alpha1.SharedSpaceNodeReservation) bool { return naming.Same(e.Node, r.Node) })
	if i < 0 {
		return nil, crdv1alpha1.SharedSpaceNodeReservation{}, errNoEntry
	}

	return &space, nodes[i], nil
}

// check is the registration check: a re-register of the key with itself
// is refused unless this path registered it. A key found gone is never
// replaced here: the node writes Unregistered and waits for a new epoch.
func (r *Runner) check(ctx context.Context, spaceID string, dev reservation.Device,
	own crdv1alpha1.SharedSpaceNodeReservation, key uint64,
) error {
	err := dev.Register(key, key)
	if err == nil {
		return nil
	}

	if !errors.Is(err, reservation.ErrConflict) {
		return fmt.Errorf("check the registration of %s: %w", reservation.FormatKey(key), err)
	}

	r.Log.Info("the reservation key is no longer registered through this path", "space", spaceID,
		"key", reservation.FormatKey(key))

	return r.writeEntry(ctx, spaceID, own, crdv1alpha1.SharedSpaceNodeUnregistered, coordinator.ReasonRegistrationLost)
}

// registerKey registers the key of epoch through this path. A key of an
// earlier epoch this path still holds is replaced, so no stale key of
// this node is left behind; the key already registered is accepted.
func registerKey(dev reservation.Device, node string, epoch int64) error {
	key := reservation.Key(node, epoch)

	err := dev.Register(0, key)
	if err == nil || !errors.Is(err, reservation.ErrConflict) {
		return err //nolint:wrapcheck // wrapped by the caller
	}

	if dev.Register(key, key) == nil {
		return nil
	}

	for old := epoch - 1; old >= 1 && old+8 >= epoch; old-- {
		if dev.Register(reservation.Key(node, old), key) == nil {
			return nil
		}
	}

	return err //nolint:wrapcheck // wrapped by the caller
}

// collision names another member whose name hashes like this node's.
func (r *Runner) collision(nodes []crdv1alpha1.SharedSpaceNodeReservation) string {
	hash := r.keyHash
	if hash == nil {
		hash = reservation.NodeHash
	}

	for _, e := range nodes {
		if !naming.Same(e.Node, r.Node) && hash(e.Node) == hash(r.Node) {
			return e.Node
		}
	}

	return ""
}

// writeEntry moves this node's entry to state, only while it is still at
// the state and epoch it was read at.
func (r *Runner) writeEntry(ctx context.Context, spaceID string, from crdv1alpha1.SharedSpaceNodeReservation,
	state crdv1alpha1.SharedSpaceNodeReservationState, reason string,
) error {
	if from.State == state && from.Reason == reason {
		return nil
	}

	return r.updateSpace(ctx, spaceID, func(s *crdv1alpha1.SharedSpaceStatus) {
		for i := range s.Reservations.Nodes {
			e := &s.Reservations.Nodes[i]
			if naming.Same(e.Node, r.Node) && e.State == from.State && e.KeyEpoch == from.KeyEpoch {
				e.State, e.Reason = state, reason
			}
		}
	})
}

func (r *Runner) reader() client.Reader {
	if r.Reader != nil {
		return r.Reader
	}

	return r.Client
}
