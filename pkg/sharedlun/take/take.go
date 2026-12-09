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

// Package take is the snapshot of a shared qcow2 volume
// (docs/shared-lun-snapshots.md 5.1, 5.2): the volume's old top becomes
// a frozen layer under a new, empty top. The take is a sequence of
// steps, each safe to repeat, keyed by a plan decided once and recorded
// on the Snapshot before the first write (S33). Online, the record moves
// first and the writer's daemon follows it (S6); the layer is named only
// once no node reports the image open on another top.
package take

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/validate"
)

// ErrFailed: the take of a volume cannot complete; the snapshot fails.
// The volume's record is left as it is.
var ErrFailed = errors.New("shared snapshot failed")

// ErrInUse: the volume is attached, or another chain change of it is
// pending; the call answers FAIL_IN_USE (S7, S23).
var ErrInUse = errors.New("shared volume in use")

// Plan is what a take of one volume does, decided once. Frozen is the id
// of the layer the snapshot names: the volume's top that is frozen, or,
// when Next is empty, the layer under a pristine top (S9).
type Plan struct {
	Frozen string
	Next   string
}

// ReportsFunc returns the reports of the nodes of vol's definition
// (pkg/sharedlun/door.Reports).
type ReportsFunc func(ctx context.Context, vol *crdv1alpha1.SharedVolume) (attach.Reports, error)

// NewPlan decides the take of vol, with ids read from random (nil:
// crypto/rand). A volume Takeable refuses is refused, except for a merge,
// which the take cancels first (S25).
func NewPlan(vol *crdv1alpha1.SharedVolume, random io.Reader) (Plan, error) {
	err := Shaped(vol)
	if err != nil {
		return Plan{}, err
	}

	top := vol.Spec.Top
	if n := len(vol.Spec.Chain); top != nil && top.Pristine && n > 0 {
		return Plan{Frozen: vol.Spec.Chain[n-1].ID}, nil
	}

	frozen := ""
	if top != nil {
		frozen = top.ID
	}

	for frozen == "" {
		frozen, err = layer.NewID(random)
		if err != nil {
			return Plan{}, err //nolint:wrapcheck // the id's own error
		}
	}

	next := frozen
	for next == frozen {
		next, err = layer.NewID(random)
		if err != nil {
			return Plan{}, err //nolint:wrapcheck // the id's own error
		}
	}

	return Plan{Frozen: frozen, Next: next}, nil
}

// String is the plan as recorded: "<frozen>:<next>".
func (p Plan) String() string { return p.Frozen + ":" + p.Next }

// ParsePlan reads a recorded plan.
func ParsePlan(value string) (Plan, bool) {
	frozen, next, ok := strings.Cut(value, ":")
	if !ok || frozen == "" {
		return Plan{}, false
	}

	return Plan{Frozen: frozen, Next: next}, true
}

// Takeable refuses a volume the take cannot serve: one not in qcow2,
// being deleted, attached on two nodes (S7) or with a merge (S23). A
// request is checked by Shaped only: the take cancels the merge first.
func Takeable(vol *crdv1alpha1.SharedVolume) error {
	err := Shaped(vol)
	if err != nil {
		return err
	}

	if vol.Spec.Merge != nil {
		return fmt.Errorf("%w: shared volume %s has a merge in progress", ErrInUse, vol.Name)
	}

	return nil
}

// Shaped refuses a volume the take cannot serve whatever it waits for:
// one not in qcow2, being deleted, attached on two nodes (S7), or whose
// chain cannot take another layer (review r4 M2). A merge is no
// refusal: the take cancels it (S23).
func Shaped(vol *crdv1alpha1.SharedVolume) error {
	switch {
	case chainFull(vol):
		return fmt.Errorf("%w: the chain of shared volume %s holds %d layers, the most a chain may hold; "+
			"retry once a merge of a layer no snapshot names has shortened it", ErrInUse, vol.Name, len(vol.Spec.Chain))
	case vol.Spec.Format != crdv1alpha1.SharedVolumeFormatQcow2:
		return fmt.Errorf("%w: shared volume %s is not qcow2", ErrFailed, vol.Name)
	case !vol.DeletionTimestamp.IsZero():
		return fmt.Errorf("%w: shared volume %s is being deleted", ErrFailed, vol.Name)
	case len(vol.Spec.Attach.Nodes) > 1:
		return fmt.Errorf("%w: shared volume %s is attached on two nodes; a live migration is under way, "+
			"retry once it is over", ErrInUse, vol.Name)
	}

	return nil
}

// ErrChainSealed is a take of a full chain whose every layer a snapshot
// names: no merge can shorten it, so no retry clears the refusal until a
// snapshot of the volume is deleted (review r5 MINOR 9).
var ErrChainSealed = errors.New("no merge can shorten the chain")

// Sealed refuses, wrapping ErrChainSealed, a take of vol whose chain is
// full and whose every layer a snapshot in refs names. A full chain with
// a layer no snapshot names is not sealed: a merge may free a slot, and
// Shaped answers it ErrInUse.
func Sealed(vol *crdv1alpha1.SharedVolume, refs []store.SnapshotLayerRef) error {
	if !chainFull(vol) {
		return nil
	}

	named := make(map[string]bool, len(refs))
	for _, ref := range refs {
		named[naming.Key(ref.Layer)] = true
	}

	for _, entry := range vol.Spec.Chain {
		if !named[naming.Key(entry.Layer)] {
			return nil
		}
	}

	return fmt.Errorf("%w: every one of the %d layers of the chain of shared volume %s is named by a snapshot, "+
		"the most a chain may hold; delete snapshots of it to take another", ErrChainSealed, len(vol.Spec.Chain), vol.Name)
}

// chainFull reports whether the take of vol would add a layer to a chain
// that holds the most it may. A pristine top over a chain adds none: the
// take names the layer under it (S9).
func chainFull(vol *crdv1alpha1.SharedVolume) bool {
	n := len(vol.Spec.Chain)
	if top := vol.Spec.Top; top != nil && top.Pristine && n > 0 {
		return false
	}

	return n >= crdv1alpha1.MaxChainEntries
}

// Result is where a step left the take: Layer is the layer the snapshot
// names once Done.
type Result struct {
	Layer string
	Done  bool
}

// Step runs the next step of plan on the volume name. It returns Done
// with the layer once the volume's record holds it and no node writes
// the layer any more, not Done while a step waits for the coordinator or
// for the volume's nodes, and an error wrapping ErrFailed or ErrInUse
// when the take cannot complete. A volume of cut switches in it (S24),
// while enough of the cut is left at now; a nil cut has none.
func Step(ctx context.Context, shared store.SharedStore, reports ReportsFunc, name string, plan Plan,
	cut *Cut, now time.Time,
) (Result, error) {
	vol, err := shared.SharedVolumes().Get(ctx, name)
	if errors.Is(err, store.ErrNotFound) {
		// The plan was made on a direct read: a volume a lagging cache
		// lacks is read past it, and one gone there was deleted under the
		// take, which can never complete.
		vol, err = shared.SharedVolumes().GetDirect(ctx, name)
		if errors.Is(err, store.ErrNotFound) {
			return Result{}, fmt.Errorf("%w: shared volume %s is gone", ErrFailed, name)
		}
	}

	if err != nil {
		return Result{}, fmt.Errorf("read shared volume %s: %w", name, err)
	}

	frozen := layer.ObjectName(vol.Spec.SharedSpaceID, plan.Frozen)

	if plan.Next == "" {
		return named(ctx, shared, &vol, plan, frozen, now)
	}

	if vol.Spec.Top != nil && vol.Spec.Top.ID == plan.Next {
		return frozenDone(ctx, shared, reports, &vol, plan, frozen, cut)
	}

	if topID(&vol) != "" && topID(&vol) != plan.Frozen {
		return Result{}, fmt.Errorf("%w: the top of %s is no longer %s", ErrFailed, name, plan.Frozen)
	}

	ready, err := switchable(ctx, shared, reports, &vol, plan)
	if err != nil || !ready {
		return Result{}, err
	}

	ready, err = cutReady(ctx, shared, name, cut)
	if err != nil || !ready {
		return Result{}, err
	}

	err = createLayer(ctx, shared, &vol, plan, frozen, now)
	if err != nil {
		return Result{}, err
	}

	return switchTop(ctx, shared, reports, name, plan, frozen, cut, now)
}

// switchable reports whether the switch of plan can be written now: the
// coordinator created the next top, the volume's merge is cancelled and
// its records are gone (S25), and every node runs the current epoch.
// The next top is asked for before the cancel: the planner and the
// re-check yield to it, so a merge whose records the cancel cleared is
// not taken again under the take (S23, 8.2).
func switchable(ctx context.Context, shared store.SharedStore, reports ReportsFunc, vol *crdv1alpha1.SharedVolume,
	plan Plan,
) (bool, error) {
	err := Shaped(vol)
	if err != nil {
		return false, err
	}

	ready, err := nextTopReady(ctx, shared, vol, plan)
	if err != nil {
		return false, err
	}

	merging, err := layer.CancelFor(ctx, shared, vol.Name, layer.MergeHoldTakePending, time.Now())
	if err != nil {
		return false, fmt.Errorf("cancel the merge of %s for the take: %w", vol.Name, err)
	}

	// A spec.merge is written only under records, and CancelFor cleared
	// it.
	if merging || !ready {
		return false, nil
	}

	return Settled(ctx, reports, vol)
}

// Settled reports whether every node of the volume's attach.nodes
// reported its current epoch: a report says what runs (S23), and a chain
// change is written only over a graph every node runs.
func Settled(ctx context.Context, reports ReportsFunc, vol *crdv1alpha1.SharedVolume) (bool, error) {
	if len(vol.Spec.Attach.Nodes) == 0 {
		return true, nil
	}

	got, err := reports(ctx, vol)
	if err != nil {
		return false, fmt.Errorf("read the reports of %s: %w", vol.Name, err)
	}

	for _, node := range vol.Spec.Attach.Nodes {
		rep, _ := got.Lookup(node)
		if rep.Shared == nil || rep.Shared.ObservedEpoch != vol.Spec.Attach.Epoch {
			return false, nil
		}
	}

	return true, nil
}

// leftBehind returns a node that reports the volume's image open on a
// top other than next, which may still write the layer that froze; empty
// when none does (5.2, step 5).
func leftBehind(ctx context.Context, reports ReportsFunc, vol *crdv1alpha1.SharedVolume, next string) (string, error) {
	got, err := reports(ctx, vol)
	if err != nil {
		return "", fmt.Errorf("read the reports of %s: %w", vol.Name, err)
	}

	for node, rep := range got {
		if rep.Shared != nil && rep.Shared.ImageOpenEpoch != nil && rep.Shared.TopID != next {
			return node, nil
		}
	}

	return "", nil
}

// Settle makes Ready the layer frozen of a take that ended without
// making it Ready, a take that failed after its switch: the take leaves it
// Freezing, or unmarked, and nothing else would. holding are the volumes
// whose chains hold the layer, read from a cache: the layer is under
// their tops, so only a node still on an older top may write it. It
// settles once no take of those volumes is in progress and no node
// reports one of them open on a top other than its current one (5.2,
// step 5). Settle reports whether it did.
func Settle(ctx context.Context, shared store.SharedStore, reports ReportsFunc, holding []*crdv1alpha1.SharedVolume,
	frozen string,
) (bool, error) {
	if len(holding) == 0 {
		return false, nil
	}

	for _, vol := range holding {
		if vol.Spec.NextTop != nil || vol.Spec.Cut != nil {
			return false, nil
		}

		behind, err := leftBehind(ctx, reports, vol, topID(vol))
		if err != nil || behind != "" {
			return false, err
		}
	}

	err := shared.SharedLayers().PatchStatus(ctx, frozen, func(status *crdv1alpha1.SharedLayerStatus) {
		if status.Phase == "" || status.Phase == crdv1alpha1.SharedLayerPhaseFreezing {
			status.Phase = crdv1alpha1.SharedLayerPhaseReady
		}
	})
	if err != nil {
		return false, fmt.Errorf("mark layer %s Ready: %w", frozen, err)
	}

	return true, nil
}

// named serves a pristine top: the snapshot names the layer under it.
// The layer is held off merges first, and a merge that holds it already
// is cancelled and waited for (S25): the snapshot's check of S22 would
// refuse a layer under a merge record.
func named(ctx context.Context, shared store.SharedStore, vol *crdv1alpha1.SharedVolume, plan Plan, frozen string,
	now time.Time,
) (Result, error) {
	n := len(vol.Spec.Chain)
	if n == 0 || vol.Spec.Chain[n-1].ID != plan.Frozen {
		return Result{}, fmt.Errorf("%w: %s no longer lies under the top of %s", ErrFailed, plan.Frozen, vol.Name)
	}

	merging, err := Hold(ctx, shared, frozen, now)
	if err != nil || merging {
		return Result{}, err
	}

	return Result{Layer: frozen, Done: true}, nil
}

// HoldFor is how long a take holds the layer it names off merges: longer
// than a take may last (the shared snapshot controller's deadline), so
// the hold covers the take whatever step it is at; a take that ends
// releases it (Release).
const HoldFor = layer.CancelHoldFor

// Hold keeps merges off the layer a take names until the take ends
// (S25): a layer no snapshot names yet is hidden, which would make it a
// merge's, and the planner and the re-check refuse a held layer. It
// then reads the layer directly and reports whether a merge record
// written before the hold still stands; that merge is cancelled, and the
// take waits for its records to go.
func Hold(ctx context.Context, shared store.SharedStore, frozen string, now time.Time) (bool, error) {
	until := metav1.NewTime(now.Add(HoldFor))

	_, err := shared.SharedLayers().Update(ctx, frozen, func(item *crdv1alpha1.SharedLayer) (bool, error) {
		if hold := item.Spec.MergeHold; hold != nil && !hold.Until.Before(&until) {
			return false, nil
		}

		item.Spec.MergeHold = takeHold(until)

		return true, nil
	})
	if errors.Is(err, store.ErrNotFound) {
		return false, fmt.Errorf("%w: layer %s is gone", ErrFailed, frozen)
	}

	if err != nil {
		return false, fmt.Errorf("hold layer %s off merges: %w", frozen, err)
	}

	item, err := shared.SharedLayers().GetDirect(ctx, frozen)
	if err != nil {
		return false, fmt.Errorf("read layer %s: %w", frozen, err)
	}

	rec := item.Spec.Merge
	if rec == nil {
		return false, nil
	}

	_, err = layer.CancelFor(ctx, shared, rec.Volume, layer.MergeHoldTakePending, now)
	if err != nil {
		return true, fmt.Errorf("cancel the merge of %s that holds layer %s: %w", rec.Volume, frozen, err)
	}

	return true, nil
}

// Release lifts the hold of the take of plan from its layer once the
// take ended (S25): a snapshot that names the layer keeps it from
// merges by itself, and the layer of a take that failed is hidden and
// goes to a merge or a removal (8.2). A hold of another reason is kept.
func Release(ctx context.Context, shared store.SharedStore, space string, plan Plan) error {
	if space == "" || plan.Frozen == "" {
		return nil
	}

	frozen := layer.ObjectName(space, plan.Frozen)

	_, err := shared.SharedLayers().Update(ctx, frozen, func(item *crdv1alpha1.SharedLayer) (bool, error) {
		if hold := item.Spec.MergeHold; hold == nil || hold.Reason != layer.MergeHoldTakePending {
			return false, nil
		}

		item.Spec.MergeHold = nil

		return true, nil
	})
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("release layer %s: %w", frozen, err)
	}

	return nil
}

func takeHold(until metav1.Time) *crdv1alpha1.SharedLayerMergeHold {
	return &crdv1alpha1.SharedLayerMergeHold{Reason: layer.MergeHoldTakePending, Until: until}
}

// topID is the id of the volume's top, empty for a volume older than
// this phase.
func topID(vol *crdv1alpha1.SharedVolume) string {
	if vol.Spec.Top == nil {
		return ""
	}

	return vol.Spec.Top.ID
}

// nextTopReady asks for the next top and reports whether the coordinator
// created it.
func nextTopReady(ctx context.Context, shared store.SharedStore, vol *crdv1alpha1.SharedVolume, plan Plan) (bool, error) {
	next := vol.Spec.NextTop
	if next == nil {
		return false, askNextTop(ctx, shared, vol, plan)
	}

	if next.ID != plan.Next {
		return false, fmt.Errorf("%w: another chain change of %s is pending", ErrInUse, vol.Name)
	}

	cond := apimeta.FindStatusCondition(vol.Status.Conditions, crdv1alpha1.SharedVolumeConditionNextTopCreated)
	if cond != nil && cond.Status == metav1.ConditionFalse && cond.ObservedGeneration == vol.Generation {
		clearErr := Abandon(ctx, shared, vol.Name, plan)

		return false, errors.Join(fmt.Errorf("%w: the next top of %s was not created: %s", ErrFailed, vol.Name, cond.Message), clearErr)
	}

	created := vol.Status.NextTop
	if created == nil || created.ID != plan.Next || created.LVUUID == "" {
		return false, nil
	}

	return true, nil
}

func askNextTop(ctx context.Context, shared store.SharedStore, vol *crdv1alpha1.SharedVolume, plan Plan) error {
	space, err := shared.SharedSpaces().Get(ctx, vol.Spec.SharedSpaceID)
	if err != nil {
		return fmt.Errorf("read shared space %s: %w", vol.Spec.SharedSpaceID, err)
	}

	initialKib, _ := thin.Sizes(&space.Spec.Qcow2, space.Status.ExtentSizeKib, vol.Spec.VirtualSizeKib)
	want := &crdv1alpha1.SharedVolumeTop{ID: plan.Next, LVName: layer.LVName(plan.Next), PhysicalSizeKib: initialKib}

	_, err = shared.SharedVolumes().UpdateChain(ctx, vol.Name, func(fresh *crdv1alpha1.SharedVolume) (store.ChainWrite, bool, error) {
		next := store.ChainOf(fresh)
		if fresh.Spec.NextTop != nil {
			return next, false, nil
		}

		// A merge is no refusal here: the switch checks Takeable, and the
		// next top makes the planner and the re-check yield (S23, 8.2).
		err := Shaped(fresh)
		if err != nil {
			return next, false, err
		}

		next.NextTop = want

		return next, true, nil
	})
	if err != nil {
		return fmt.Errorf("ask for the next top of %s: %w", vol.Name, err)
	}

	return nil
}

// Abandon clears the next top of plan when the volume's record does not
// use it yet (S31); the coordinator then removes its LV.
func Abandon(ctx context.Context, shared store.SharedStore, name string, plan Plan) error {
	if plan.Next == "" {
		return nil
	}

	_, err := shared.SharedVolumes().UpdateChain(ctx, name, func(fresh *crdv1alpha1.SharedVolume) (store.ChainWrite, bool, error) {
		next := store.ChainOf(fresh)
		if fresh.Spec.NextTop == nil || fresh.Spec.NextTop.ID != plan.Next {
			return next, false, nil
		}

		next.NextTop = nil

		return next, true, nil
	})
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("clear the next top of %s: %w", name, err)
	}

	return nil
}

// createLayer creates the SharedLayer of the top that is frozen, with no
// phase: nothing references it until the volume's write. It is created
// held off merges (Hold): from the switch on it is Ready, and until the
// take writes the snapshot no snapshot names it, and a hidden layer with
// the top as its one dependant is a stream's (8.2). The hold is in the
// object from its first version, so no merge planned from any cache can
// take the layer of a take in progress.
func createLayer(ctx context.Context, shared store.SharedStore, vol *crdv1alpha1.SharedVolume, plan Plan, frozen string,
	now time.Time,
) error {
	want := crdv1alpha1.SharedLayerSpec{
		SharedSpaceID:  vol.Spec.SharedSpaceID,
		ID:             plan.Frozen,
		LVName:         frozenLV(vol),
		VirtualSizeKib: vol.Spec.VirtualSizeKib,
		Backing:        backing(vol),
		Origin:         &crdv1alpha1.SharedLayerOrigin{ResourceDefinition: vol.Spec.ResourceDefinition, VolumeNumber: vol.Spec.VolumeNumber},
		MergeHold:      takeHold(metav1.NewTime(now.Add(HoldFor))),
	}

	err := shared.SharedLayers().Create(ctx, &crdv1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: frozen, Finalizers: []string{crdv1alpha1.SharedLayerFinalizer}},
		Spec:       want,
	})
	if err == nil {
		return nil
	}

	if !errors.Is(err, store.ErrAlreadyExists) {
		return fmt.Errorf("create layer %s: %w", frozen, err)
	}

	found, err := shared.SharedLayers().GetDirect(ctx, frozen)
	if err != nil {
		return fmt.Errorf("read layer %s: %w", frozen, err)
	}

	if found.Spec.ID != want.ID || found.Spec.LVName != want.LVName || found.Spec.Backing != want.Backing ||
		found.Spec.Removing || found.DeletionTimestamp != nil {
		return fmt.Errorf("%w: layer %s exists and is not the top of %s", ErrFailed, frozen, vol.Name)
	}

	// Created by an earlier pass, maybe of a controller from before the
	// hold: it is held before the switch makes it Ready.
	_, err = Hold(ctx, shared, frozen, now)

	return err
}

// frozenLV is the LV of the top: its own, or the volume's LV for a volume
// older than this phase.
func frozenLV(vol *crdv1alpha1.SharedVolume) string {
	if vol.Spec.Top != nil {
		return vol.Spec.Top.LVName
	}

	return vg.LVName(vol.Spec.ResourceDefinition, vol.Spec.VolumeNumber)
}

// backing is the layer under the top, empty for an empty chain.
func backing(vol *crdv1alpha1.SharedVolume) string {
	if n := len(vol.Spec.Chain); n > 0 {
		return vol.Spec.Chain[n-1].Layer
	}

	return ""
}

// switchTop is the volume's write of 5.1, step 2 and 5.2, step 3: the
// old top joins the chain, the next top becomes the top at epoch +1,
// pristine only when no node is attached (S9), and a volume of the cut
// carries it (S24); then the check of S22.
func switchTop(ctx context.Context, shared store.SharedStore, reports ReportsFunc, name string, plan Plan,
	frozen string, cut *Cut, now time.Time,
) (Result, error) {
	written, err := shared.SharedVolumes().UpdateChain(ctx, name, func(fresh *crdv1alpha1.SharedVolume) (store.ChainWrite, bool, error) {
		next := store.ChainOf(fresh)
		if topID(fresh) != "" && topID(fresh) != plan.Frozen {
			return next, false, fmt.Errorf("%w: the top of %s is no longer %s", ErrFailed, name, plan.Frozen)
		}

		if fresh.Spec.NextTop == nil || fresh.Spec.NextTop.ID != plan.Next {
			return next, false, fmt.Errorf("%w: the next top of %s is gone", ErrFailed, name)
		}

		err := Takeable(fresh)
		if err != nil {
			return next, false, err
		}

		top := *fresh.Spec.NextTop
		top.Pristine = len(fresh.Spec.Attach.Nodes) == 0 && fresh.Spec.Attach.WriterNode == ""

		next.Chain = append(append([]crdv1alpha1.SharedChainEntry{}, fresh.Spec.Chain...),
			crdv1alpha1.SharedChainEntry{Layer: frozen, ID: plan.Frozen, LVName: frozenLV(fresh)})
		next.Top, next.NextTop = &top, nil
		next.Attach = *fresh.Spec.Attach.DeepCopy()
		next.Attach.Epoch++

		if cut.has(name) {
			if !cut.open(now) {
				return next, false, fmt.Errorf("%w: the cut %s is too close to its deadline to switch %s in it",
					ErrFailed, cut.ID, name)
			}

			if !naming.Same(fresh.Spec.Attach.WriterNode, cut.Node) {
				return next, false, fmt.Errorf("%w: %s is no longer written on %s, the node of its cut", ErrFailed, name, cut.Node)
			}

			next.Cut = cut.record()
		}

		return next, true, nil
	})
	// A chain the store refuses stays refused: the take fails rather
	// than try the same write again (review r4 M2).
	if errors.Is(err, validate.ErrSharedChain) && !errors.Is(err, ErrFailed) && !errors.Is(err, ErrInUse) {
		err = fmt.Errorf("%w: %w", ErrFailed, err)
	}

	if err != nil {
		return Result{}, fmt.Errorf("switch the top of %s: %w", name, err)
	}

	return frozenDone(ctx, shared, reports, &written, plan, frozen, cut)
}

// frozenDone finishes a take whose write is done: the check of S22; the
// writer's word that the cut of a volume in one ran (S24); the layer
// Freezing while a node reports the image open on another top, which may
// still write it (5.2, step 5); then the layer Ready (5.1, step 3).
func frozenDone(ctx context.Context, shared store.SharedStore, reports ReportsFunc, vol *crdv1alpha1.SharedVolume,
	plan Plan, frozen string, cut *Cut,
) (Result, error) {
	n := len(vol.Spec.Chain)
	if n == 0 || vol.Spec.Chain[n-1].ID != plan.Frozen {
		return Result{}, fmt.Errorf("%w: %s is not under the top of %s", ErrFailed, plan.Frozen, vol.Name)
	}

	err := layer.CheckReferences(ctx, shared, &layer.Check{Chain: vol.Spec.Chain, Volume: vol.Name, Freezing: []string{frozen}})
	if err != nil {
		return Result{}, fmt.Errorf("%w: %w", ErrFailed, err)
	}

	if cut.has(vol.Name) {
		taken, err := cutTaken(ctx, reports, vol, cut)
		if err != nil || !taken {
			return Result{}, err
		}
	}

	behind, err := leftBehind(ctx, reports, vol, plan.Next)
	if err != nil {
		return Result{}, err
	}

	if behind != "" {
		err = shared.SharedLayers().PatchStatus(ctx, frozen, func(status *crdv1alpha1.SharedLayerStatus) {
			if status.Phase == "" {
				status.Phase = crdv1alpha1.SharedLayerPhaseFreezing
			}
		})
		if err != nil {
			return Result{}, fmt.Errorf("mark layer %s Freezing: %w", frozen, err)
		}

		return Result{}, nil
	}

	err = shared.SharedLayers().PatchStatus(ctx, frozen, func(status *crdv1alpha1.SharedLayerStatus) {
		if status.Phase == "" || status.Phase == crdv1alpha1.SharedLayerPhaseFreezing {
			status.Phase = crdv1alpha1.SharedLayerPhaseReady
		}
	})
	if err != nil {
		return Result{}, fmt.Errorf("mark layer %s Ready: %w", frozen, err)
	}

	return Result{Layer: frozen, Done: true}, nil
}
