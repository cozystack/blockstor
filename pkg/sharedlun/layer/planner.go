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

package layer

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/store"
)

// The reasons a hidden layer waits for its merge (MergeWaiting, 8.2).
const (
	// WaitDependants: the layer has more than one direct dependant.
	WaitDependants = "Dependants"
	// WaitSegmentShared: a layer of the commit's segment is held by more
	// than one volume, or read by more than one image.
	WaitSegmentShared = "SegmentShared"
	// WaitNotAttached: the volume is attached nowhere; offline merges
	// are a later phase.
	WaitNotAttached = "NotAttached"
	// WaitTwoNodes: the volume has two nodes attached (S3, S7).
	WaitTwoNodes = "TwoNodes"
	// WaitFreezing: a layer of the merge is not Ready.
	WaitFreezing = "Freezing"
	// WaitMerging: a layer of the merge, or the volume, is in another
	// merge.
	WaitMerging = "Merging"
	// WaitSnapshotPending: a snapshot of the volume is being taken.
	WaitSnapshotPending = "SnapshotPending"
	// WaitFenceNotEnforced: the space's fence is not enforced by a held
	// reservation; a commit does not run there (7.3).
	WaitFenceNotEnforced = "FenceNotEnforced"
	// WaitNoSpace: the space lacks the room the merge may take.
	WaitNoSpace = "NoSpace"
)

// WaitError is why a merge does not start now; it is ErrMergeWaits.
type WaitError struct {
	Reason  string
	Message string
}

func (w *WaitError) Error() string {
	return fmt.Sprintf("%s: %s: %s", ErrMergeWaits, w.Reason, w.Message)
}

// Unwrap makes a WaitError ErrMergeWaits.
func (w *WaitError) Unwrap() error { return ErrMergeWaits }

func waits(reason, format string, args ...any) *WaitError {
	return &WaitError{Reason: reason, Message: fmt.Sprintf(format, args...)}
}

// World is what the planner reads: every volume, layer and snapshot
// reference, and the spaces by name.
type World struct {
	Volumes []crdv1alpha1.SharedVolume
	Layers  []crdv1alpha1.SharedLayer
	Snaps   []store.SnapshotLayerRef
	Spaces  map[string]*crdv1alpha1.SharedSpace
	// Unresolved are the taken snapshots that name no layer
	// (store.SnapshotLayerStore.Unresolved).
	Unresolved []store.SnapshotLayerRef

	graph  *Graph
	layers map[string]*crdv1alpha1.SharedLayer
}

// Graph is the references of the world's layers.
func (w *World) Graph() *Graph {
	w.index()

	return w.graph
}

func (w *World) index() {
	if w.graph != nil {
		return
	}

	w.graph = Build(w.Volumes, w.Layers, w.Snaps)
	w.layers = make(map[string]*crdv1alpha1.SharedLayer, len(w.Layers))

	for i := range w.Layers {
		w.layers[w.Layers[i].Name] = &w.Layers[i]
	}
}

// PlanMerge plans the merge of the hidden layer name (8.2): a stream
// into the top of the one volume it directly backs, or a commit of the
// one frozen layer it backs into it, on a linear segment of one volume.
// It returns nil without a merge to plan (the layer is not hidden or has
// no direct dependant, which S22's removal covers), and a *WaitError when
// the merge cannot start now (8.2, when a merge does not run). The plan
// comes from the cache; the re-check of S25 decides.
func PlanMerge(w *World, name string, now time.Time) (*Merge, error) {
	w.index()

	hidden, ok := w.layers[name]
	if !ok || !w.graph.Hidden(name) {
		return nil, nil //nolint:nilnil // no merge to plan
	}

	// Which layers are hidden is not known while a taken snapshot names
	// no layer.
	err := unresolvedWaits(w.Volumes, w.Layers, w.Unresolved)
	if err != nil {
		return nil, err
	}

	deps := w.graph.Dependants(name)

	switch {
	case deps.Volumes+deps.Layers == 0:
		return nil, nil //nolint:nilnil // removed, not merged
	case deps.Volumes+deps.Layers > 1:
		return nil, waits(WaitDependants, "%s has %d direct dependants", name, deps.Volumes+deps.Layers)
	}

	m, err := w.shape(hidden, deps)
	if err != nil {
		return nil, err
	}

	err = w.runnable(m, now)
	if err != nil {
		return nil, err
	}

	return m, nil
}

// shape finds the merge's layers and volume.
func (w *World) shape(hidden *crdv1alpha1.SharedLayer, deps crdv1alpha1.SharedLayerDependants) (*Merge, error) {
	if deps.Volumes == 1 {
		idx := slices.IndexFunc(w.Volumes, func(v crdv1alpha1.SharedVolume) bool { return lastIs(&v, hidden.Name) })

		return &Merge{Volume: w.Volumes[idx].Name, Kind: crdv1alpha1.SharedVolumeMergeStream, Layer: hidden.Name}, nil
	}

	idx := slices.IndexFunc(w.Layers, func(l crdv1alpha1.SharedLayer) bool { return l.Spec.Backing == hidden.Name })
	into := &w.Layers[idx]
	m := &Merge{Kind: crdv1alpha1.SharedVolumeMergeCommit, Layer: hidden.Name, Into: into.Name}

	reads := w.graph.Dependants(into.Name)
	if reads.Volumes+reads.Layers != 1 {
		return nil, waits(WaitSegmentShared, "%d images read %s", reads.Volumes+reads.Layers, into.Name)
	}

	segment := []string{hidden.Name, into.Name}

	if reads.Layers == 1 {
		above := slices.IndexFunc(w.Layers, func(l crdv1alpha1.SharedLayer) bool { return l.Spec.Backing == into.Name })
		m.Above = w.Layers[above].Name
		segment = append(segment, m.Above)
	}

	holders := w.graph.Holders(hidden.Name)
	for _, name := range segment {
		if got := w.graph.Holders(name); len(got) != 1 || !slices.Equal(got, holders) {
			return nil, waits(WaitSegmentShared, "%s is held by %v", name, got)
		}
	}

	m.Volume = holders[0]

	return m, nil
}

func lastIs(vol *crdv1alpha1.SharedVolume, name string) bool {
	chain := vol.Spec.Chain

	return len(chain) > 0 && chain[len(chain)-1].Layer == name
}

// runnable checks the volume and the layers of a shaped merge and fills
// its writer and epoch.
func (w *World) runnable(m *Merge, now time.Time) error {
	idx := slices.IndexFunc(w.Volumes, func(v crdv1alpha1.SharedVolume) bool { return naming.Same(v.Name, m.Volume) })
	if idx < 0 {
		return waits(WaitSegmentShared, "%s is held by a volume that is gone", m.Layer)
	}

	vol := &w.Volumes[idx]
	cur := &vol.Spec.Attach

	switch {
	case len(cur.Nodes) > 1:
		return waits(WaitTwoNodes, "%s has two nodes attached", vol.Name)
	case len(cur.Nodes) == 0 || cur.WriterNode == "" || !vol.DeletionTimestamp.IsZero():
		return waits(WaitNotAttached, "%s is not attached", vol.Name)
	case vol.Spec.NextTop != nil:
		return waits(WaitSnapshotPending, "a snapshot of %s is being taken", vol.Name)
	case vol.Spec.Merge != nil || w.volumeHeld(vol.Name):
		return waits(WaitMerging, "%s runs another merge", vol.Name)
	}

	m.Node, m.Epoch = cur.WriterNode, cur.Epoch

	for _, rec := range m.Records() {
		item := w.layers[rec.Layer]

		switch {
		case item.Status.Phase != crdv1alpha1.SharedLayerPhaseReady || item.Spec.Removing:
			return waits(WaitFreezing, "%s is not Ready", rec.Layer)
		case item.Spec.Merge != nil:
			return waits(WaitMerging, "%s carries the merge record of %s", rec.Layer, item.Spec.Merge.Volume)
		case item.Spec.MergeHold != nil && now.Before(item.Spec.MergeHold.Until.Time):
			return waits(item.Spec.MergeHold.Reason, "%s is held until %s", rec.Layer,
				item.Spec.MergeHold.Until.UTC().Format(time.RFC3339))
		}
	}

	return w.spaceFor(vol, m)
}

// volumeHeld: a layer carries a merge record of the volume.
func (w *World) volumeHeld(volume string) bool {
	return slices.ContainsFunc(w.Layers, func(l crdv1alpha1.SharedLayer) bool {
		return l.Spec.Merge != nil && naming.Same(l.Spec.Merge.Volume, volume)
	})
}

// spaceFor checks the space (8.2, space before a merge): a commit runs
// only under an enforced fence (7.3), and either merge only when the
// space's free capacity exceeds what the merge may take plus the growth
// reserve of QN5. What the merge may take is mergeNeed.
func (w *World) spaceFor(vol *crdv1alpha1.SharedVolume, m *Merge) error {
	space, ok := w.Spaces[vol.Spec.SharedSpaceID]
	if !ok {
		return waits(WaitNoSpace, "the space %s is not known", vol.Spec.SharedSpaceID)
	}

	if m.Kind == crdv1alpha1.SharedVolumeMergeCommit && !attach.Enforced(space) {
		return waits(WaitFenceNotEnforced, "the fence of %s is not enforced", space.Name)
	}

	need := w.mergeNeed(vol, m)
	reserve := space.Status.TotalCapacity * int64(space.Spec.Qcow2.GrowthReservePercent) / percent

	if free := space.Status.FreeCapacity; free <= need+reserve {
		return waits(WaitNoSpace, "%s has %d KiB free, the merge needs %d KiB and the reserve %d KiB", space.Name,
			free, need, reserve)
	}

	return nil
}

const percent = 100

// mergeNeed is what the merge's target may still grow by (8.2, space
// before a merge): the data of the dropped layer, but never more than
// the target's room to its cap, since no layer grows past the volume's
// cap. The target is the top for a stream and H for a commit; a target
// at its cap needs nothing. A stream copies H's allocated clusters, so
// H's image's end bounds its data when known, its LV otherwise; a
// commit also writes C's zero clusters as data, which C's image's end
// does not count, so C's LV stands for its data. A target that needs
// more than this grows through its own threshold as any top does.
func (w *World) mergeNeed(vol *crdv1alpha1.SharedVolume, m *Merge) int64 {
	src := w.layers[m.dropped()]

	need := src.Status.PhysicalSizeKib
	if m.Kind == crdv1alpha1.SharedVolumeMergeStream && src.Status.AllocatedKib > 0 {
		need = src.Status.AllocatedKib
	}

	limit := vol.Spec.MaxPhysicalSizeKib
	if limit <= 0 {
		return need
	}

	return max(0, min(need, limit-w.targetSize(vol, m)))
}

// targetSize is the current LV size of the layer the merge writes: the
// volume's top for a stream, as the coordinator last saw it for the
// current top and its floor otherwise, and H's LV for a commit.
func (w *World) targetSize(vol *crdv1alpha1.SharedVolume, m *Merge) int64 {
	if m.Kind == crdv1alpha1.SharedVolumeMergeCommit {
		return w.layers[m.Layer].Status.PhysicalSizeKib
	}

	top := vol.Spec.Top
	if top == nil {
		return 0
	}

	if cur := vol.Status.Top; cur != nil && cur.ID == top.ID && cur.PhysicalSizeKib > 0 {
		return cur.PhysicalSizeKib
	}

	return top.PhysicalSizeKib
}

// ScheduleMerge plans the merge of the hidden layer name and takes its
// records (S25); the merge's flow goes on from them. A merge that cannot
// start, or whose records another merge took first, is a *WaitError.
func ScheduleMerge(ctx context.Context, shared store.SharedStore, w *World, name string, now time.Time) (*Merge, error) {
	m, err := PlanMerge(w, name, now)
	if err != nil || m == nil {
		return nil, err
	}

	err = TakeRecords(ctx, shared, m)
	if errors.Is(err, ErrMergeWaits) {
		return nil, waits(WaitMerging, "%s", err.Error())
	}

	if err != nil {
		return nil, err
	}

	return m, nil
}
