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

// ErrMergeWaits: the merge cannot start now; the hidden layer waits
// (MergeWaiting) and the error says why.
var ErrMergeWaits = errors.New("the merge waits")

// Merge is a merge the controller plans for a volume (8.2): the layers
// by object name and the writer that runs it.
type Merge struct {
	// Volume is the SharedVolume whose writer runs the merge.
	Volume string
	// Node is that writer, Epoch the volume's attach epoch it holds.
	Node  string
	Epoch int64
	// Kind is a stream into the volume's top or an intermediate commit.
	Kind crdv1alpha1.SharedVolumeMergeKind
	// Layer is H, the layer merged away (stream) or written (commit).
	Layer string
	// Into is C, the frozen layer a commit copies into H; empty for a
	// stream.
	Into string
	// Above is O when it is frozen: the layer above C whose header the
	// commit rewrites; empty when O is the volume's top.
	Above string
}

// Record is the record the merge writes on one layer.
type Record struct {
	Layer string
	Role  crdv1alpha1.SharedLayerMergeRole
}

// Records are the layers the merge touches and their roles (S25), in the
// order they are taken and released: the base, or the streamed layer,
// first. A role whose layer a merge rebuilt from its records could not
// name is left out, so that nothing is ever read or written under an
// empty name.
func (m *Merge) Records() []Record {
	out := []Record{
		{Layer: m.Layer, Role: crdv1alpha1.SharedLayerMergeRoleBase},
		{Layer: m.Into, Role: crdv1alpha1.SharedLayerMergeRoleTop},
		{Layer: m.Above, Role: crdv1alpha1.SharedLayerMergeRoleAbove},
	}

	if m.Kind == crdv1alpha1.SharedVolumeMergeStream {
		out = []Record{{Layer: m.Layer, Role: crdv1alpha1.SharedLayerMergeRoleStreamed}}
	}

	return slices.DeleteFunc(out, func(r Record) bool { return r.Layer == "" })
}

// Complete reports whether the merge names every layer it needs: H, and
// C for a commit. A commit rebuilt from the tail of its records' release
// may name neither; it is only cleared.
func (m *Merge) Complete() bool {
	return m.Layer != "" && (m.Kind == crdv1alpha1.SharedVolumeMergeStream || m.Into != "")
}

// Holds reports whether rec is the merge's record in role.
func (m *Merge) Holds(rec *crdv1alpha1.SharedLayerMerge, role crdv1alpha1.SharedLayerMergeRole) bool {
	return rec != nil && rec.Volume == m.Volume && rec.Node == m.Node && rec.Epoch == m.Epoch && rec.Role == role
}

func (m *Merge) record(role crdv1alpha1.SharedLayerMergeRole) *crdv1alpha1.SharedLayerMerge {
	return &crdv1alpha1.SharedLayerMerge{Volume: m.Volume, Node: m.Node, Epoch: m.Epoch, Role: role}
}

// TakeRecords writes the merge's record on every layer it touches, each
// by compare-and-swap on an empty field (S25). A layer that carries
// another record, or is gone, makes it undo what it wrote and return
// ErrMergeWaits. Taking records the merge already holds changes nothing,
// and the undo leaves them: the controller completes the records of a
// merge the scheduler is still taking, and neither undoes what the other
// wrote.
func TakeRecords(ctx context.Context, shared store.SharedStore, m *Merge) error {
	if !m.Complete() {
		return fmt.Errorf("%w: the merge of %s does not name its layers", ErrMergeWaits, m.Volume)
	}

	var taken []Record

	for _, want := range m.Records() {
		wrote := false

		_, err := shared.SharedLayers().Update(ctx, want.Layer, func(item *crdv1alpha1.SharedLayer) (bool, error) {
			wrote = false

			switch {
			case m.Holds(item.Spec.Merge, want.Role):
				return false, nil
			case item.Spec.Merge != nil:
				return false, fmt.Errorf("%w: layer %s carries the merge record of %s", ErrMergeWaits, want.Layer,
					item.Spec.Merge.Volume)
			case item.Spec.Removing:
				return false, fmt.Errorf("%w: layer %s is being removed", ErrMergeWaits, want.Layer)
			}

			item.Spec.Merge = m.record(want.Role)
			wrote = true

			return true, nil
		})
		if errors.Is(err, store.ErrNotFound) {
			err = fmt.Errorf("%w: layer %s is gone", ErrMergeWaits, want.Layer)
		}

		if err != nil {
			return errors.Join(err, release(ctx, shared, m, taken))
		}

		if wrote {
			taken = append(taken, want)
		}
	}

	return nil
}

// ReleaseRecords clears the merge's records; a record of another merge
// and a layer that is gone are left alone. The caller clears a base's
// record only once its growth is closed (S25).
func ReleaseRecords(ctx context.Context, shared store.SharedStore, m *Merge) error {
	return release(ctx, shared, m, m.Records())
}

func release(ctx context.Context, shared store.SharedStore, m *Merge, records []Record) error {
	var errs []error

	for _, rec := range records {
		_, err := shared.SharedLayers().Update(ctx, rec.Layer, func(item *crdv1alpha1.SharedLayer) (bool, error) {
			if !m.Holds(item.Spec.Merge, rec.Role) {
				return false, nil
			}

			item.Spec.Merge = nil

			return true, nil
		})
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			errs = append(errs, fmt.Errorf("release the merge record on %s: %w", rec.Layer, err))
		}
	}

	return errors.Join(errs...)
}

// Recheck reads every volume, layer and snapshot and the volume's space
// from the API server, after the records were taken, and checks every
// precondition of 8.2 again (S25); a failed one is ErrMergeWaits with
// the reason. The plan came from the cache: only this read decides.
func Recheck(ctx context.Context, shared store.SharedStore, m *Merge, now time.Time) error {
	if !m.Complete() {
		return fmt.Errorf("%w: the merge of %s does not name its layers", ErrMergeWaits, m.Volume)
	}

	vols, layers, snaps, err := readResolved(ctx, shared)
	if err != nil {
		return err
	}

	idx := slices.IndexFunc(vols, func(v crdv1alpha1.SharedVolume) bool { return naming.Same(v.Name, m.Volume) })
	if idx < 0 {
		return fmt.Errorf("%w: volume %s is gone", ErrMergeWaits, m.Volume)
	}

	vol := &vols[idx]

	err = attachedAlone(vol, m)
	if err != nil {
		return err
	}

	// A take that came after the plan goes first (S23).
	if vol.Spec.NextTop != nil {
		return fmt.Errorf("%w: volume %s has a take pending", ErrMergeWaits, m.Volume)
	}

	read := map[string]*crdv1alpha1.SharedLayer{}
	for i := range layers {
		read[layers[i].Name] = &layers[i]
	}

	err = recordsStand(read, m, now)
	if err != nil {
		return err
	}

	graph := Build(vols, layers, snaps)
	if !graph.Hidden(m.Layer) {
		return fmt.Errorf("%w: a snapshot names %s", ErrMergeWaits, m.Layer)
	}

	if m.Kind == crdv1alpha1.SharedVolumeMergeStream {
		return streamLinear(vol, graph, m)
	}

	err = commitLinear(vol, graph, read, m)
	if err != nil {
		return err
	}

	space, err := shared.SharedSpaces().GetDirect(ctx, vol.Spec.SharedSpaceID)
	if err != nil {
		return fmt.Errorf("read the space %s: %w", vol.Spec.SharedSpaceID, err)
	}

	if !attach.Enforced(&space) {
		return fmt.Errorf("%w: FenceNotEnforced: the fence of %s is not enforced", ErrMergeWaits, space.Name)
	}

	return nil
}

// recordsStand: every layer m holds is there, Ready, not being removed,
// held by m's record and kept off merges by no hold at now (S25).
func recordsStand(read map[string]*crdv1alpha1.SharedLayer, m *Merge, now time.Time) error {
	touched := map[string]*crdv1alpha1.SharedLayer{}

	for _, rec := range m.Records() {
		item, ok := read[rec.Layer]
		if !ok || item.Spec.Removing || !m.Holds(item.Spec.Merge, rec.Role) ||
			item.Status.Phase != crdv1alpha1.SharedLayerPhaseReady {
			return fmt.Errorf("%w: layer %s is gone, removing, not Ready or not held by the merge", ErrMergeWaits, rec.Layer)
		}

		touched[naming.Key(rec.Layer)] = item
	}

	return held(touched, now)
}

func readDirect(ctx context.Context, shared store.SharedStore,
) ([]crdv1alpha1.SharedVolume, []crdv1alpha1.SharedLayer, []store.SnapshotLayerRef, error) {
	vols, err := shared.SharedVolumes().ListDirect(ctx)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("read the volumes: %w", err)
	}

	layers, err := shared.SharedLayers().ListDirect(ctx)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("read the layers: %w", err)
	}

	snaps, err := shared.SnapshotLayers().ListDirect(ctx)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("read the snapshots: %w", err)
	}

	return vols, layers, snaps, nil
}

// attachedAlone: the volume is live, attached on the merge's node alone
// as its writer, at the epoch the records were taken at.
func attachedAlone(vol *crdv1alpha1.SharedVolume, m *Merge) error {
	at := &vol.Spec.Attach
	if !vol.DeletionTimestamp.IsZero() || at.Epoch != m.Epoch || at.WriterNode != m.Node ||
		!slices.Equal(at.Nodes, []string{m.Node}) {
		return fmt.Errorf("%w: volume %s is not attached on %s alone at epoch %d", ErrMergeWaits, m.Volume, m.Node, m.Epoch)
	}

	return nil
}

// streamLinear: H is the last entry of the volume's chain, and the
// volume's top is its only direct dependant.
func streamLinear(vol *crdv1alpha1.SharedVolume, graph *Graph, m *Merge) error {
	chain := vol.Spec.Chain
	if len(chain) == 0 || chain[len(chain)-1].Layer != m.Layer {
		return fmt.Errorf("%w: %s is not the layer under the top of %s", ErrMergeWaits, m.Layer, m.Volume)
	}

	if deps := graph.Dependants(m.Layer); deps.Volumes != 1 || deps.Layers != 0 {
		return fmt.Errorf("%w: %s has other direct dependants", ErrMergeWaits, m.Layer)
	}

	return nil
}

// commitLinear: H, C and O are a linear segment of the volume alone. C
// is H's only direct dependant, O the only image that reads C, and H,
// C and O have the volume as their only holder.
func commitLinear(vol *crdv1alpha1.SharedVolume, graph *Graph, read map[string]*crdv1alpha1.SharedLayer, m *Merge) error {
	if read[m.Into].Spec.Backing != m.Layer {
		return fmt.Errorf("%w: %s is not backed by %s", ErrMergeWaits, m.Into, m.Layer)
	}

	// A volume whose top read H would hold it, which the holders below
	// refuse.
	if deps := graph.Dependants(m.Layer); deps.Layers != 1 {
		return fmt.Errorf("%w: %s has other direct dependants than %s", ErrMergeWaits, m.Layer, m.Into)
	}

	if deps := graph.Dependants(m.Into); deps.Layers+deps.Volumes != 1 {
		return fmt.Errorf("%w: more than one image reads %s", ErrMergeWaits, m.Into)
	}

	segment := []string{m.Layer, m.Into}

	chain := vol.Spec.Chain
	if m.Above == "" {
		if len(chain) == 0 || chain[len(chain)-1].Layer != m.Into {
			return fmt.Errorf("%w: %s is not under the top of %s", ErrMergeWaits, m.Into, m.Volume)
		}
	} else {
		if read[m.Above].Spec.Backing != m.Into {
			return fmt.Errorf("%w: %s is not backed by %s", ErrMergeWaits, m.Above, m.Into)
		}

		segment = append(segment, m.Above)
	}

	for _, name := range segment {
		if holders := graph.Holders(name); !slices.Equal(holders, []string{m.Volume}) {
			return fmt.Errorf("%w: %s is held by %v", ErrMergeWaits, name, holders)
		}
	}

	return nil
}
