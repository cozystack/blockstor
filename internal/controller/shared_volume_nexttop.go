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

package controller

import (
	"context"
	"fmt"
	"sync"
	"time"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
)

// sharedNextTopGrace is how long a next top that no take drives stays on
// the volume's record: past the take's deadline, by which any take that
// asked for it has failed or ended, with a margin for a cache that lags
// behind the take's own record.
const sharedNextTopGrace = sharedTakeDeadline + time.Minute

// abandonedTops remembers since when each volume's next top was found
// driven by no take. It lives in the controller's memory: a restart
// starts the grace again, which only delays the sweep.
type abandonedTops struct {
	mu    sync.Mutex
	since map[string]abandonedTop
}

type abandonedTop struct {
	id    string
	since time.Time
}

// seen records that vol's next top id is driven by no take at now and
// returns since when it has been.
func (a *abandonedTops) seen(vol, id string, now time.Time) time.Time {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.since == nil {
		a.since = map[string]abandonedTop{}
	}

	got, ok := a.since[vol]
	if !ok || got.id != id {
		got = abandonedTop{id: id, since: now}
		a.since[vol] = got
	}

	return got.since
}

func (a *abandonedTops) forget(vol string) {
	a.mu.Lock()
	defer a.mu.Unlock()

	delete(a.since, vol)
}

// sweepNextTop takes a next top off the volume's record once no take
// drives it and the grace passed (docs/shared-lun-snapshots.md S31): the
// next top of a snapshot deleted mid-take, which no take abandons, and
// which would refuse the volume every later take and merge. A take
// drives it while a snapshot of the volume's definition that is not
// being deleted and has not ended records a plan with that next top. It
// returns how long until the next top is to be looked at again, zero
// when there is none.
func (r *SharedVolumeReconciler) sweepNextTop(ctx context.Context, vol *blockstoriov1alpha1.SharedVolume) (time.Duration, error) {
	next := vol.Spec.NextTop
	if next == nil {
		r.abandoned.forget(vol.Name)

		return 0, nil
	}

	driven, err := r.nextTopDriven(ctx, vol, next.ID)
	if err != nil {
		return 0, err
	}

	// The deletion of the snapshot does not wake the volume: a driven
	// next top is looked at again once its take is due to have ended.
	if driven {
		r.abandoned.forget(vol.Name)

		return sharedNextTopGrace, nil
	}

	now := r.now()

	left := r.abandoned.seen(vol.Name, next.ID, now).Add(sharedNextTopGrace).Sub(now)
	if left > 0 {
		return left, nil
	}

	vol.Spec.NextTop = nil

	err = r.Update(ctx, vol)
	if err != nil {
		return 0, fmt.Errorf("sweep the next top %s of %s: %w", next.ID, vol.Name, err)
	}

	r.abandoned.forget(vol.Name)

	return 0, nil
}

// nextTopDriven reports whether a live take of vol records the next top
// id in its plan.
func (r *SharedVolumeReconciler) nextTopDriven(ctx context.Context, vol *blockstoriov1alpha1.SharedVolume, id string) (bool, error) {
	var list blockstoriov1alpha1.SnapshotList

	err := r.List(ctx, &list)
	if err != nil {
		return false, fmt.Errorf("list snapshots: %w", err)
	}

	for i := range list.Items {
		snap := &list.Items[i]
		if !IsSharedSnapshot(snap) || !snap.DeletionTimestamp.IsZero() || takeEnded(snap) ||
			!naming.Same(snap.Spec.ResourceDefinitionName, vol.Spec.ResourceDefinition) {
			continue
		}

		plan, ok := take.ParsePlan(snap.Annotations[sharedTakeKey(vol.Spec.VolumeNumber)])
		if ok && plan.Next == id {
			return true, nil
		}
	}

	return false, nil
}
