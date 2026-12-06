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
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/store"
)

// MergeHoldHolderPending is the reason of the hold a cancel for a
// restore or a clone sets (S25).
const MergeHoldHolderPending = "HolderPending"

// MergeHoldFor is how long that hold lasts: longer than
// external-provisioner's longest retry interval (S25).
const MergeHoldFor = 10 * time.Minute

// MergeStep is where one step of a merge's flow left it (S25).
type MergeStep string

const (
	// MergeRechecked: the re-check passed and every record carries
	// rechecked; the coordinator raises the permissions next.
	MergeRechecked MergeStep = "Rechecked"
	// MergeWaitingForPermissions: the coordinator has not recorded rw on
	// the base and the layer above yet.
	MergeWaitingForPermissions MergeStep = "WaitingForPermissions"
	// MergeStarted: the volume's spec.merge was written (epoch +1).
	MergeStarted MergeStep = "Started"
	// MergeRunning: the volume's spec.merge asks for the job.
	MergeRunning MergeStep = "Running"
	// MergeCancelled: the volume's spec.merge was cleared (epoch +1)
	// because its writer can no longer run the job.
	MergeCancelled MergeStep = "Cancelled"
	// MergeWaitingForWriter: the records stay until the writer they name
	// reports the job gone, releases the volume or is fenced.
	MergeWaitingForWriter MergeStep = "WaitingForWriter"
	// MergeClosingGrowth: the base's growth is asked closed and is not
	// closed yet.
	MergeClosingGrowth MergeStep = "ClosingGrowth"
	// MergeCleared: the records are gone.
	MergeCleared MergeStep = "Cleared"
)

// MergeState is where a step left the merge and, when the re-check
// failed, why the layer waits.
type MergeState struct {
	Step  MergeStep
	Waits error
}

// HeldMerge rebuilds from the layers' records the merge that holds
// layers for the volume, so that its flow goes on after a restart. With
// records of several merges of the volume, the oldest comes first.
func HeldMerge(volume string, layers []crdv1alpha1.SharedLayer) (*Merge, bool) {
	var held []*crdv1alpha1.SharedLayer

	for i := range layers {
		if rec := layers[i].Spec.Merge; rec != nil && rec.Volume == volume {
			held = append(held, &layers[i])
		}
	}

	if len(held) == 0 {
		return nil, false
	}

	oldest := slices.MinFunc(held, func(a, b *crdv1alpha1.SharedLayer) int {
		return cmp.Compare(a.Spec.Merge.Epoch, b.Spec.Merge.Epoch)
	}).Spec.Merge

	m := &Merge{Volume: volume, Node: oldest.Node, Epoch: oldest.Epoch, Kind: crdv1alpha1.SharedVolumeMergeCommit}

	for _, item := range held {
		rec := item.Spec.Merge
		if rec.Node != m.Node || rec.Epoch != m.Epoch {
			continue
		}

		switch rec.Role {
		case crdv1alpha1.SharedLayerMergeRoleBase:
			m.Layer = item.Name
		case crdv1alpha1.SharedLayerMergeRoleTop:
			m.Into = item.Name
		case crdv1alpha1.SharedLayerMergeRoleAbove:
			m.Above = item.Name
		case crdv1alpha1.SharedLayerMergeRoleStreamed:
			m.Kind, m.Layer = crdv1alpha1.SharedVolumeMergeStream, item.Name
		}
	}

	return m, true
}

// StepMerge moves the flow of a merge whose records were taken by one
// step (S25, 8.2): re-check and mark the records rechecked; once the
// coordinator recorded the permissions, write the volume's spec.merge;
// cancel a job whose writer let go; and once the writer the records name
// reports the job gone, has released the volume or is fenced, close the
// base's growth and clear the records. Only a merge whose records were
// taken at the volume's current epoch, with no spec.merge written, is
// started; any other goes to the clear. reports are the reports of the
// volume's nodes.
func StepMerge(ctx context.Context, shared store.SharedStore, reports attach.Reports, m *Merge) (MergeState, error) {
	vol, err := shared.SharedVolumes().Get(ctx, m.Volume)
	if errors.Is(err, store.ErrNotFound) {
		return closeRecords(ctx, shared, m, nil)
	}

	if err != nil {
		return MergeState{}, fmt.Errorf("read the volume %s: %w", m.Volume, err)
	}

	layers, err := heldLayers(ctx, shared, m)
	if err != nil {
		return MergeState{}, err
	}

	switch {
	case closing(layers, m):
		return closeRecords(ctx, shared, m, layers)
	case vol.Spec.Merge == nil && vol.Spec.Attach.Epoch == m.Epoch:
		return startMerge(ctx, shared, &vol, layers, m)
	case vol.Spec.Merge != nil && sameMerge(vol.Spec.Merge, &vol, layers, m):
		if writerGone(&vol, reports, m) {
			return MergeState{Step: MergeCancelled}, CancelMerge(ctx, shared, m.Volume)
		}

		return MergeState{Step: MergeRunning}, nil
	case !writerDone(&vol, reports, m):
		return MergeState{Step: MergeWaitingForWriter}, nil
	}

	return closeRecords(ctx, shared, m, layers)
}

// startMerge re-checks and marks the records, then writes the volume's
// spec.merge once the coordinator recorded the permissions. A failed
// re-check closes the records instead: no spec.merge was written at
// their epoch, so no job ran under them.
func startMerge(ctx context.Context, shared store.SharedStore, vol *crdv1alpha1.SharedVolume,
	layers map[string]*crdv1alpha1.SharedLayer, m *Merge,
) (MergeState, error) {
	if !rechecked(layers, m) {
		waits := Recheck(ctx, shared, m)
		if errors.Is(waits, ErrMergeWaits) {
			state, err := closeRecords(ctx, shared, m, layers)
			state.Waits = waits

			return state, err
		}

		if waits != nil {
			return MergeState{}, waits
		}

		return MergeState{Step: MergeRechecked}, markRechecked(ctx, shared, m)
	}

	if !permitted(layers, m) {
		return MergeState{Step: MergeWaitingForPermissions}, nil
	}

	want := volumeMerge(vol, layers, m)

	_, err := shared.SharedVolumes().UpdateChain(ctx, m.Volume, func(fresh *crdv1alpha1.SharedVolume) (store.ChainWrite, bool, error) {
		next := store.ChainOf(fresh)

		// A spec.merge written since changed the epoch too.
		err := attachedAlone(fresh, m)
		if err != nil {
			return next, false, err
		}

		next.Merge = want
		next.Attach = *fresh.Spec.Attach.DeepCopy()
		next.Attach.Epoch++

		return next, true, nil
	})
	if err != nil {
		return MergeState{}, fmt.Errorf("start the merge of %s: %w", m.Volume, err)
	}

	return MergeState{Step: MergeStarted}, nil
}

// CancelMerge clears the volume's spec.merge under a new epoch (S23,
// S25); the flow then waits for the writer's report at that epoch and
// clears the records. A volume without a merge is left alone.
func CancelMerge(ctx context.Context, shared store.SharedStore, volume string) error {
	_, err := shared.SharedVolumes().UpdateChain(ctx, volume, func(fresh *crdv1alpha1.SharedVolume) (store.ChainWrite, bool, error) {
		next := store.ChainOf(fresh)
		if fresh.Spec.Merge == nil {
			return next, false, nil
		}

		next.Merge = nil
		next.Attach = *fresh.Spec.Attach.DeepCopy()
		next.Attach.Epoch++

		return next, true, nil
	})
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("cancel the merge of %s: %w", volume, err)
	}

	return nil
}

// HoldMerge keeps merges off every layer m touches until until, with the
// reason HolderPending: a cancel for a restore or a clone (S25).
func HoldMerge(ctx context.Context, shared store.SharedStore, m *Merge, until time.Time) error {
	var errs []error

	for _, rec := range m.Records() {
		_, err := shared.SharedLayers().Update(ctx, rec.Layer, func(item *crdv1alpha1.SharedLayer) (bool, error) {
			if hold := item.Spec.MergeHold; hold != nil && !hold.Until.Time.Before(until) {
				return false, nil
			}

			item.Spec.MergeHold = &crdv1alpha1.SharedLayerMergeHold{Reason: MergeHoldHolderPending, Until: metav1.NewTime(until)}

			return true, nil
		})
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			errs = append(errs, fmt.Errorf("hold merges off %s: %w", rec.Layer, err))
		}
	}

	return errors.Join(errs...)
}

// heldLayers reads the layers the merge touches; a layer that is gone
// is left out.
func heldLayers(ctx context.Context, shared store.SharedStore, m *Merge) (map[string]*crdv1alpha1.SharedLayer, error) {
	out := map[string]*crdv1alpha1.SharedLayer{}

	for _, rec := range m.Records() {
		item, err := shared.SharedLayers().Get(ctx, rec.Layer)
		if errors.Is(err, store.ErrNotFound) {
			continue
		}

		if err != nil {
			return nil, fmt.Errorf("read the layer %s: %w", rec.Layer, err)
		}

		out[rec.Layer] = &item
	}

	return out, nil
}

// closing: the base's growth was asked closed, so the records only go.
// A stream holds no base.
func closing(layers map[string]*crdv1alpha1.SharedLayer, m *Merge) bool {
	base, ok := layers[m.Layer]

	return ok && m.Holds(base.Spec.Merge, crdv1alpha1.SharedLayerMergeRoleBase) && base.Spec.Merge.CloseGrowth
}

// rechecked: every record is held by the merge and carries rechecked.
func rechecked(layers map[string]*crdv1alpha1.SharedLayer, m *Merge) bool {
	for _, rec := range m.Records() {
		item, ok := layers[rec.Layer]
		if !ok || !m.Holds(item.Spec.Merge, rec.Role) || !item.Spec.Merge.Rechecked {
			return false
		}
	}

	return true
}

// permitted: the coordinator recorded rw on a commit's base and on the
// layer above (S5); a stream writes only the volume's top.
func permitted(layers map[string]*crdv1alpha1.SharedLayer, m *Merge) bool {
	if m.Kind == crdv1alpha1.SharedVolumeMergeStream {
		return true
	}

	for _, rec := range m.Records() {
		if rec.Role == crdv1alpha1.SharedLayerMergeRoleTop {
			continue
		}

		if item, ok := layers[rec.Layer]; !ok || item.Status.Permission != crdv1alpha1.SharedLayerPermissionReadWrite {
			return false
		}
	}

	return true
}

// volumeMerge is the volume's spec.merge for m, by layer ids: a stream
// into the volume's top, a commit of C into H.
func volumeMerge(vol *crdv1alpha1.SharedVolume, layers map[string]*crdv1alpha1.SharedLayer, m *Merge) *crdv1alpha1.SharedVolumeMerge {
	out := &crdv1alpha1.SharedVolumeMerge{Kind: m.Kind}

	if item, ok := layers[m.Layer]; ok {
		out.Layer = item.Spec.ID
	}

	if m.Kind == crdv1alpha1.SharedVolumeMergeStream {
		if vol.Spec.Top != nil {
			out.Into = vol.Spec.Top.ID
		}

		return out
	}

	if item, ok := layers[m.Into]; ok {
		out.Into = item.Spec.ID
	}

	return out
}

// sameMerge: the volume's spec.merge is the one m started.
func sameMerge(want *crdv1alpha1.SharedVolumeMerge, vol *crdv1alpha1.SharedVolume,
	layers map[string]*crdv1alpha1.SharedLayer, m *Merge,
) bool {
	return *want == *volumeMerge(vol, layers, m)
}

// writerGone: the writer the records name released the volume at or
// past their epoch, or was fenced; it runs no job any more.
func writerGone(vol *crdv1alpha1.SharedVolume, reports attach.Reports, m *Merge) bool {
	if attach.Fenced(&vol.Spec.Attach, m.Node) {
		return true
	}

	rep, ok := reports.Lookup(m.Node)

	return ok && rep.Shared != nil && rep.Shared.ReleasedEpoch >= m.Epoch
}

// writerDone: the writer the records name is gone, or reported an epoch
// at which the volume's spec.merge is empty (S25, who clears it).
func writerDone(vol *crdv1alpha1.SharedVolume, reports attach.Reports, m *Merge) bool {
	if writerGone(vol, reports, m) {
		return true
	}

	rep, ok := reports.Lookup(m.Node)

	return vol.Spec.Merge == nil && ok && rep.Shared != nil && rep.Shared.ObservedEpoch >= vol.Spec.Attach.Epoch
}

// markRechecked sets rechecked on every record of the merge, each in a
// write after the one that took it.
func markRechecked(ctx context.Context, shared store.SharedStore, m *Merge) error {
	for _, rec := range m.Records() {
		_, err := shared.SharedLayers().Update(ctx, rec.Layer, func(item *crdv1alpha1.SharedLayer) (bool, error) {
			if !m.Holds(item.Spec.Merge, rec.Role) {
				return false, fmt.Errorf("%w: the record on %s is gone", ErrMergeWaits, rec.Layer)
			}

			item.Spec.Merge.Rechecked = true

			return true, nil
		})
		if err != nil {
			return fmt.Errorf("mark the record on %s rechecked: %w", rec.Layer, err)
		}
	}

	return nil
}

// closeRecords clears the merge's records, a commit's only once the
// coordinator closed the base's growth under them: it asks for the close
// with closeGrowth and waits for growthClosedEpoch to reach the records'
// epoch (S25, growth before the release). layers nil reads them.
func closeRecords(ctx context.Context, shared store.SharedStore, m *Merge,
	layers map[string]*crdv1alpha1.SharedLayer,
) (MergeState, error) {
	if layers == nil {
		var err error

		layers, err = heldLayers(ctx, shared, m)
		if err != nil {
			return MergeState{}, err
		}
	}

	base, ok := layers[m.Layer]
	if ok && m.Holds(base.Spec.Merge, crdv1alpha1.SharedLayerMergeRoleBase) {
		if !base.Spec.Merge.CloseGrowth {
			return MergeState{Step: MergeClosingGrowth}, askClose(ctx, shared, m)
		}

		if base.Status.GrowthClosedEpoch < m.Epoch {
			return MergeState{Step: MergeClosingGrowth}, nil
		}
	}

	err := ReleaseRecords(ctx, shared, m)
	if err != nil {
		return MergeState{}, err
	}

	return MergeState{Step: MergeCleared}, nil
}

// askClose sets closeGrowth on the base's record.
func askClose(ctx context.Context, shared store.SharedStore, m *Merge) error {
	_, err := shared.SharedLayers().Update(ctx, m.Layer, func(item *crdv1alpha1.SharedLayer) (bool, error) {
		rec := item.Spec.Merge
		if !m.Holds(rec, crdv1alpha1.SharedLayerMergeRoleBase) || rec.CloseGrowth {
			return false, nil
		}

		rec.CloseGrowth = true

		return true, nil
	})
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("ask the growth of %s closed: %w", m.Layer, err)
	}

	return nil
}
