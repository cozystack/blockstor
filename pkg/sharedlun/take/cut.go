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

package take

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
)

// CutDeadline is how long after the request a cut may run: as long as
// the take it belongs to has (the controller's sharedTakeDeadline).
const CutDeadline = 2 * time.Minute

// CutSwitchMargin is how much of a cut must be left for a switch in it
// to be written: the writer runs a cut only before its deadline, and a
// switch it reads later runs alone, so the take would fail after its
// chain write.
const CutSwitchMargin = 10 * time.Second

// Cut is the cut of a group snapshot (docs/shared-lun-snapshots.md
// S24): the running qcow2 volumes of the group, all written on Node,
// switch to their new tops under one suspend of their devices. It is
// recorded on every snapshot of the group under
// SnapshotAnnotationSharedCut; Volumes are SharedVolume names, sorted.
type Cut struct {
	ID       string    `json:"id"`
	Node     string    `json:"node"`
	Volumes  []string  `json:"volumes"`
	Deadline time.Time `json:"deadline"`
}

// String is the cut as recorded.
func (c *Cut) String() string {
	out, _ := json.Marshal(c) //nolint:errchkjson // strings, a slice and a time

	return string(out)
}

// ParseCut reads a recorded cut. A value that is not one is refused:
// the take it belongs to fails rather than switch alone.
func ParseCut(value string) (*Cut, error) {
	var cut Cut

	err := json.Unmarshal([]byte(value), &cut)
	if err != nil {
		return nil, fmt.Errorf("%w: the cut %q: %w", ErrFailed, value, err)
	}

	if cut.ID == "" || cut.Node == "" || cut.Deadline.IsZero() ||
		len(cut.Volumes) < 2 || len(cut.Volumes) > crdv1alpha1.MaxCutVolumes {
		return nil, fmt.Errorf("%w: the cut %q is incomplete", ErrFailed, value)
	}

	return &cut, nil
}

// has reports whether the volume name switches in the cut; a nil cut
// has none.
func (c *Cut) has(name string) bool {
	return c != nil && slices.Contains(c.Volumes, name)
}

// open reports whether a switch in the cut may still be written at now.
func (c *Cut) open(now time.Time) bool {
	return now.Add(CutSwitchMargin).Before(c.Deadline)
}

// record is the cut as the volume's record carries it.
func (c *Cut) record() *crdv1alpha1.SharedVolumeCut {
	return &crdv1alpha1.SharedVolumeCut{
		ID: c.ID, Node: c.Node, Volumes: slices.Clone(c.Volumes), Deadline: metav1.NewTime(c.Deadline),
	}
}

// cutReady reports whether the volume name may write its switch of the
// cut: every volume of the cut has its new top created or switched in
// the cut already (S24: every new top is created before the suspend).
// A volume that switched stays staged on its old top until all did, and
// that top does not grow meanwhile; the switches are written together
// so that the wait is the staging alone, not the creation of the other
// tops. A volume outside a cut waits for nothing.
func cutReady(ctx context.Context, shared store.SharedStore, name string, cut *Cut) (bool, error) {
	if !cut.has(name) {
		return true, nil
	}

	for _, other := range cut.Volumes {
		vol, err := shared.SharedVolumes().Get(ctx, other)
		if errors.Is(err, store.ErrNotFound) {
			return false, fmt.Errorf("%w: the volume %s of the cut %s is gone", ErrFailed, other, cut.ID)
		}

		if err != nil {
			return false, fmt.Errorf("read shared volume %s of the cut %s: %w", other, cut.ID, err)
		}

		switched := vol.Spec.Cut != nil && vol.Spec.Cut.ID == cut.ID
		next, created := vol.Spec.NextTop, vol.Status.NextTop

		if !switched && (next == nil || created == nil || created.ID != next.ID || created.LVUUID == "") {
			return false, nil
		}
	}

	return true, nil
}

// cutTaken reports whether the writer of vol says the cut ran: every
// volume of it switched under one suspend. A cut cleared from the
// record, a volume no longer written on the cut's node, or a cut the
// writer reports failed fails the take; it never completes alone.
func cutTaken(ctx context.Context, reports ReportsFunc, vol *crdv1alpha1.SharedVolume, cut *Cut) (bool, error) {
	if vol.Spec.Cut == nil || vol.Spec.Cut.ID != cut.ID {
		return false, fmt.Errorf("%w: the cut %s of %s was cleared", ErrFailed, cut.ID, vol.Name)
	}

	writer := vol.Spec.Attach.WriterNode
	if writer == "" || !naming.Same(writer, cut.Node) {
		return false, fmt.Errorf("%w: %s is no longer written on %s, the node of its cut", ErrFailed, vol.Name, cut.Node)
	}

	got, err := reports(ctx, vol)
	if err != nil {
		return false, fmt.Errorf("read the reports of %s: %w", vol.Name, err)
	}

	rep, _ := got.Lookup(writer)
	if rep.Shared == nil || rep.Shared.Cut == nil || rep.Shared.Cut.ID != cut.ID {
		return false, nil
	}

	if rep.Shared.Cut.Result != crdv1alpha1.ResourceSharedCutTaken {
		return false, fmt.Errorf("%w: the cut %s failed on %s: %s", ErrFailed, cut.ID, writer, rep.Shared.Cut.Message)
	}

	return true, nil
}

// ClearCut takes the cut cutID off the volume's record, outside the
// epoch: once the take it belongs to ended, or past its deadline.
func ClearCut(ctx context.Context, shared store.SharedStore, name, cutID string) error {
	_, err := shared.SharedVolumes().UpdateChain(ctx, name, func(fresh *crdv1alpha1.SharedVolume) (store.ChainWrite, bool, error) {
		next := store.ChainOf(fresh)
		if fresh.Spec.Cut == nil || fresh.Spec.Cut.ID != cutID {
			return next, false, nil
		}

		next.Cut = nil

		return next, true, nil
	})
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("clear the cut of %s: %w", name, err)
	}

	return nil
}
