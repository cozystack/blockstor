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
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/store"
)

// MergeHoldHolderPending is the reason of the hold a cancel for a
// restore or a clone sets (S25).
const MergeHoldHolderPending = "HolderPending"

// MergeHoldFor is how long that hold lasts: longer than
// external-provisioner's longest retry interval (S25).
const MergeHoldFor = 10 * time.Minute

// The reasons of the holds a cancel for a snapshot or a join sets, and
// of the one a commit that waited too long for its base's extension
// gets (S25).
const (
	MergeHoldTakePending       = "TakePending"
	MergeHoldJoinPending       = "JoinPending"
	MergeHoldExtensionTimedOut = "ExtensionTimedOut"
)

// CancelHoldFor is how long the hold of a cancel for a snapshot or a
// join lasts: longer than a take waits for its switch and a join for
// the cancel. The take's nextTop keeps merges off the volume after it.
const CancelHoldFor = 3 * time.Minute

// ExtensionWait bounds how long a commit waits for its base's extension
// before its start: past it, the merge is held off for ExtensionHoldFor
// and its records go; the planner takes it again once the hold ends.
const (
	ExtensionWait    = 10 * time.Minute
	ExtensionHoldFor = 5 * time.Minute
)

// MergeStep is where one step of a merge's flow left it (S25).
type MergeStep string

const (
	// MergeRechecked: the re-check passed and every record carries
	// rechecked; the coordinator raises the permissions next.
	MergeRechecked MergeStep = "Rechecked"
	// MergeWaitingForPermissions: the coordinator has not recorded rw on
	// the base and the layer above yet.
	MergeWaitingForPermissions MergeStep = "WaitingForPermissions"
	// MergeWaitingForExtension: a commit's base is not extended yet to
	// the writer's estimate of what the commit adds (8.2, before the
	// job).
	MergeWaitingForExtension MergeStep = "WaitingForExtension"
	// MergeStarted: the volume's spec.merge was written (epoch +1).
	MergeStarted MergeStep = "Started"
	// MergeRunning: the volume's spec.merge asks for the job.
	MergeRunning MergeStep = "Running"
	// MergeRecorded: the job completed and the result was written: the
	// chains changed and the volume's spec.merge went (8.2).
	MergeRecorded MergeStep = "Recorded"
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

	if m.Kind == crdv1alpha1.SharedVolumeMergeCommit {
		completeCommit(m, layers)
	}

	return m, true
}

// completeCommit names the layers of a commit whose records the list
// does not all show: the records are taken one layer at a time, base,
// top, above, and released in the same order, and a cache shows a
// prefix of those writes. A top's backing is the base, and the layer
// backed by the top is the layer above until the result is recorded.
// The top and the layer above are named from the base only while the
// base's record stands, when nothing has rebacked the layer above yet:
// past the result, the layer above is backed by the base, and a top
// named from it would be the wrong layer.
func completeCommit(m *Merge, layers []crdv1alpha1.SharedLayer) {
	if m.Layer == "" && m.Into != "" {
		if i := slices.IndexFunc(layers, func(l crdv1alpha1.SharedLayer) bool { return l.Name == m.Into }); i >= 0 {
			m.Layer = layers[i].Spec.Backing
		}

		return
	}

	if m.Layer == "" {
		return
	}

	if m.Into == "" {
		m.Into = backedBy(layers, m.Layer)
	}

	if m.Above == "" && m.Into != "" {
		m.Above = backedBy(layers, m.Into)
	}
}

// backedBy is the one layer backed by name; empty when none is, or more
// than one.
func backedBy(layers []crdv1alpha1.SharedLayer, name string) string {
	found := ""

	for i := range layers {
		if layers[i].Spec.Backing != name {
			continue
		}

		if found != "" {
			return ""
		}

		found = layers[i].Name
	}

	return found
}

// StepMerge moves the flow of a merge whose records were taken by one
// step (S25, 8.2): re-check and mark the records rechecked; once the
// coordinator recorded the permissions, write the volume's spec.merge;
// cancel a job whose writer let go; record the result of a job the
// writer reported complete; and once the writer the records name
// reports the job gone, has released the volume or is fenced, close the
// base's growth and clear the records. Only a merge whose records were
// taken at the volume's current epoch, with no spec.merge written, is
// started; any other goes to the clear, and so does one a hold reached
// before it started. reports are the reports of the volume's nodes, now
// the time the holds are compared with. The volume is read directly: a
// cache that has not seen the spec.merge written would take a running
// merge for one not started and clear its records.
func StepMerge(ctx context.Context, shared store.SharedStore, reports attach.Reports, m *Merge,
	now time.Time,
) (MergeState, error) {
	vol, err := shared.SharedVolumes().GetDirect(ctx, m.Volume)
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
		return startMerge(ctx, shared, &vol, layers, reports, m, now)
	case vol.Spec.Merge != nil && sameMerge(vol.Spec.Merge, &vol, layers, m):
		lost, err := unfenced(ctx, shared, &vol, m)
		if err != nil {
			return MergeState{}, err
		}

		// A commit's space that lost its enforced fence cancels it as
		// any cancel does (7.3).
		if lost || writerGone(&vol, reports, m) {
			return MergeState{Step: MergeCancelled}, CancelMerge(ctx, shared, m.Volume)
		}

		if completed(&vol, reports, m) {
			return MergeState{Step: MergeRecorded}, recordResult(ctx, shared, &vol, m)
		}

		return MergeState{Step: MergeRunning}, nil
	}

	err = finishResult(ctx, shared, &vol, m)
	if err != nil {
		return MergeState{}, err
	}

	if !writerDone(&vol, reports, m) {
		return MergeState{Step: MergeWaitingForWriter}, nil
	}

	return closeRecords(ctx, shared, m, layers)
}

// startMerge re-checks and marks the records, then writes the volume's
// spec.merge once the coordinator recorded the permissions. A failed
// re-check closes the records instead: no spec.merge was written at
// their epoch, so no job ran under them.
func startMerge(ctx context.Context, shared store.SharedStore, vol *crdv1alpha1.SharedVolume,
	layers map[string]*crdv1alpha1.SharedLayer, reports attach.Reports, m *Merge, now time.Time,
) (MergeState, error) {
	hold := held(layers, now)
	if hold != nil {
		state, err := closeRecords(ctx, shared, m, layers)
		state.Waits = hold

		return state, err
	}

	if !rechecked(layers, m) {
		err := completeRecords(ctx, shared, layers, m)
		if errors.Is(err, ErrMergeWaits) {
			state, cerr := closeRecords(ctx, shared, m, nil)
			state.Waits = err

			return state, cerr
		}

		if err != nil {
			return MergeState{}, err
		}

		waits := Recheck(ctx, shared, m, now)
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

	lost, err := unfenced(ctx, shared, vol, m)
	if err != nil {
		return MergeState{}, err
	}

	if lost {
		state, err := closeRecords(ctx, shared, m, layers)
		state.Waits = waits(WaitFenceNotEnforced, "the fence of %s is not enforced", vol.Spec.SharedSpaceID)

		return state, err
	}

	if !extended(vol, layers, reports, m) {
		return MergeState{Step: MergeWaitingForExtension}, nil
	}

	return writeChecked(ctx, shared, vol, layers, m)
}

// writeChecked writes the volume's spec.merge after the last check that
// can still refuse it: no snapshot names H, and every taken snapshot
// names its layer, read directly. A refused merge closes its records.
func writeChecked(ctx context.Context, shared store.SharedStore, vol *crdv1alpha1.SharedVolume,
	layers map[string]*crdv1alpha1.SharedLayer, m *Merge,
) (MergeState, error) {
	err := namesDirect(ctx, shared, m.Layer)
	if errors.Is(err, ErrMergeWaits) {
		state, cerr := closeRecords(ctx, shared, m, layers)
		state.Waits = err

		return state, cerr
	}

	if err != nil {
		return MergeState{}, err
	}

	return MergeState{Step: MergeStarted}, writeMerge(ctx, shared, volumeMerge(vol, layers, m), m)
}

// extended reports whether a commit's base was extended to the estimate
// its writer reported at the volume's epoch (8.2, before the job), or to
// the volume's cap when the estimate is past it. A stream grows the top
// by its own round trip and waits for nothing here.
func extended(vol *crdv1alpha1.SharedVolume, layers map[string]*crdv1alpha1.SharedLayer, reports attach.Reports,
	m *Merge,
) bool {
	if m.Kind != crdv1alpha1.SharedVolumeMergeCommit {
		return true
	}

	base, ok := layers[m.Layer]
	rep, found := reports.Lookup(m.Node)

	if !ok || !found || rep.Shared == nil || rep.Shared.ObservedEpoch != vol.Spec.Attach.Epoch {
		return false
	}

	i := slices.IndexFunc(rep.Shared.Layers, func(l crdv1alpha1.ResourceSharedLayerStatus) bool {
		return l.ID == base.Spec.ID
	})
	if i < 0 || rep.Shared.Layers[i].RequestedPhysicalSizeKib == 0 {
		return false
	}

	target := rep.Shared.Layers[i].RequestedPhysicalSizeKib
	if limit := vol.Spec.MaxPhysicalSizeKib; limit > 0 {
		target = min(target, limit)
	}

	return base.Status.PhysicalSizeKib >= target
}

// writeMerge writes the volume's spec.merge under a new epoch, on a fresh
// copy still attached as the records were taken.
func writeMerge(ctx context.Context, shared store.SharedStore, want *crdv1alpha1.SharedVolumeMerge, m *Merge) error {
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
		return fmt.Errorf("start the merge of %s: %w", m.Volume, err)
	}

	return nil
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

// CancelFor cancels the merge of the volume for a snapshot or a join
// (S25) and reports whether any of its records still stand: what was
// asked is written only once they are gone. The merge's layers are held
// off merges for CancelHoldFor from now, with the reason given: a merge
// not started yet has its records closed by the hold rather than wait
// on, and the planner does not take the merge again before what was
// asked is written. A hold still in force on every layer is kept.
func CancelFor(ctx context.Context, shared store.SharedStore, volume, reason string, now time.Time) (bool, error) {
	err := CancelMerge(ctx, shared, volume)
	if err != nil {
		return false, err
	}

	// A record a cache has not seen yet still stands: only a direct
	// read says they are gone (S25).
	layers, err := shared.SharedLayers().ListDirect(ctx)
	if err != nil {
		return false, fmt.Errorf("read the shared layers: %w", err)
	}

	m, held := HeldMerge(volume, layers)
	if held && !heldOff(layers, m, now) {
		err = HoldMerge(ctx, shared, m, reason, now.Add(CancelHoldFor))
		if err != nil {
			return true, err
		}
	}

	return held, nil
}

// heldOff: a hold in force at now keeps merges off every layer m
// touches.
func heldOff(layers []crdv1alpha1.SharedLayer, m *Merge, now time.Time) bool {
	for _, rec := range m.Records() {
		i := slices.IndexFunc(layers, func(l crdv1alpha1.SharedLayer) bool { return naming.Same(l.Name, rec.Layer) })
		if i < 0 {
			continue
		}

		if hold := layers[i].Spec.MergeHold; hold == nil || !now.Before(hold.Until.Time) {
			return false
		}
	}

	return true
}

// CancelForHolder cancels every merge that holds a layer of chain for
// another volume than holder, a restore or a clone that would add a
// holder (S25), and keeps merges off its layers until the time until
// (HolderPending), so that the scheduler does not take them again before
// the retry.
func CancelForHolder(ctx context.Context, shared store.SharedStore, chain []crdv1alpha1.SharedChainEntry, holder string,
	until time.Time,
) error {
	layers, err := shared.SharedLayers().ListDirect(ctx)
	if err != nil {
		return fmt.Errorf("read the layers: %w", err)
	}

	var errs []error

	for _, entry := range chain {
		idx := slices.IndexFunc(layers, func(l crdv1alpha1.SharedLayer) bool { return l.Name == entry.Layer })
		if idx < 0 {
			continue
		}

		rec := layers[idx].Spec.Merge
		if rec == nil || naming.Same(rec.Volume, holder) {
			continue
		}

		if m, ok := HeldMerge(rec.Volume, layers); ok {
			errs = append(errs, HoldMerge(ctx, shared, m, MergeHoldHolderPending, until))
		}

		errs = append(errs, CancelMerge(ctx, shared, rec.Volume))
	}

	return errors.Join(errs...)
}

// HoldMerge keeps merges off every layer m touches until until, with the
// reason given (S25). A hold that lasts longer already is kept.
func HoldMerge(ctx context.Context, shared store.SharedStore, m *Merge, reason string, until time.Time) error {
	var errs []error

	for _, rec := range m.Records() {
		_, err := shared.SharedLayers().Update(ctx, rec.Layer, func(item *crdv1alpha1.SharedLayer) (bool, error) {
			if hold := item.Spec.MergeHold; hold != nil && !hold.Until.Time.Before(until) {
				return false, nil
			}

			item.Spec.MergeHold = &crdv1alpha1.SharedLayerMergeHold{Reason: reason, Until: metav1.NewTime(until)}

			return true, nil
		})
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			errs = append(errs, fmt.Errorf("hold merges off %s: %w", rec.Layer, err))
		}
	}

	return errors.Join(errs...)
}

// LiftHold removes the layer's merge hold once its deadline passed, or
// once the write of the restore it waited for stands: the layer has
// another holder beside the merge's volume, so its segment is shared and
// its merge waits anyway (S25).
func LiftHold(ctx context.Context, shared store.SharedStore, item *crdv1alpha1.SharedLayer, graph *Graph,
	now time.Time,
) error {
	hold := item.Spec.MergeHold
	if hold == nil || now.Before(hold.Until.Time) && len(graph.Holders(item.Name)) < 2 {
		return nil
	}

	_, err := shared.SharedLayers().Update(ctx, item.Name, func(fresh *crdv1alpha1.SharedLayer) (bool, error) {
		// A hold set again since keeps its own deadline.
		if fresh.Spec.MergeHold == nil || !fresh.Spec.MergeHold.Until.Equal(&hold.Until) {
			return false, nil
		}

		fresh.Spec.MergeHold = nil

		return true, nil
	})
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("lift the merge hold of %s: %w", item.Name, err)
	}

	return nil
}

// held is the hold that keeps merges off one of the layers at now, as
// ErrMergeWaits; nil when none does.
func held(layers map[string]*crdv1alpha1.SharedLayer, now time.Time) error {
	for _, item := range layers {
		if hold := item.Spec.MergeHold; hold != nil && now.Before(hold.Until.Time) {
			return fmt.Errorf("%w: %s: layer %s is held until %s", ErrMergeWaits, hold.Reason, item.Name,
				hold.Until.UTC().Format(time.RFC3339))
		}
	}

	return nil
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

// completeRecords takes the records of a merge whose first record, the
// base's or the streamed layer's, stands and whose others do not all
// stand yet: the scheduler takes them one layer at a time and may have
// stopped between two, and a pass that saw only the first must not take
// the merge for a failed one (S25). A merge whose first record is gone
// is in its release, and nothing is taken again for it.
func completeRecords(ctx context.Context, shared store.SharedStore, layers map[string]*crdv1alpha1.SharedLayer,
	m *Merge,
) error {
	recs := m.Records()
	if len(recs) == 0 {
		return nil
	}

	// Object names come from the store as written: the map is keyed by
	// them, as heldLayers keys it.
	if rec := recs[0]; layers[rec.Layer] == nil || !m.Holds(layers[rec.Layer].Spec.Merge, rec.Role) {
		return nil
	}

	all := !slices.ContainsFunc(recs, func(rec Record) bool {
		item, ok := layers[rec.Layer]

		return !ok || !m.Holds(item.Spec.Merge, rec.Role)
	})
	if all {
		return nil
	}

	return TakeRecords(ctx, shared, m)
}

// closing: the base's growth was asked closed, or the merge rebuilt from
// the tail of a release does not name its layers, so the records only
// go. A stream holds no base.
func closing(layers map[string]*crdv1alpha1.SharedLayer, m *Merge) bool {
	if !m.Complete() {
		return true
	}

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
// past their epoch and was not granted it again, or was fenced; it runs
// no job any more. A release a later grant to the same node outdated,
// in the volume's nodes or in an image opened since, is not one: the
// node may run the job again under the grant.
func writerGone(vol *crdv1alpha1.SharedVolume, reports attach.Reports, m *Merge) bool {
	if attach.Fenced(&vol.Spec.Attach, m.Node) {
		return true
	}

	rep, ok := reports.Lookup(m.Node)
	if !ok || rep.Shared == nil || rep.Shared.ReleasedEpoch < m.Epoch || attach.InNodes(&vol.Spec.Attach, m.Node) {
		return false
	}

	open := rep.Shared.ImageOpenEpoch

	return open == nil || *open <= rep.Shared.ReleasedEpoch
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

// unfenced: m is a commit and its space's fence is not enforced by a
// held reservation (7.3); a stream writes only the volume's top and runs
// on any space.
func unfenced(ctx context.Context, shared store.SharedStore, vol *crdv1alpha1.SharedVolume, m *Merge) (bool, error) {
	if m.Kind != crdv1alpha1.SharedVolumeMergeCommit {
		return false, nil
	}

	space, err := shared.SharedSpaces().Get(ctx, vol.Spec.SharedSpaceID)
	if err != nil {
		return false, fmt.Errorf("read the space %s: %w", vol.Spec.SharedSpaceID, err)
	}

	return !attach.Enforced(&space), nil
}
