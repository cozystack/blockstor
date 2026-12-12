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

package attacher

import (
	"context"
	"fmt"
	"slices"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
)

// mergePlan is the merge the writer runs (docs/shared-lun-snapshots.md
// 8.2), once its records allow it.
type mergePlan struct {
	spec supervisor.MergeSpec
	// written are the frozen layers the job writes: a commit's base, and
	// the frozen layer above its top, whose header the commit rewrites.
	written []crdv1alpha1.SharedChainEntry
	// generations are the writeGeneration of the touched layers, read
	// directly with their records.
	generations map[string]int64
}

// supervisorSpec is the merge as the pod runs it; nil runs none.
func (p *mergePlan) supervisorSpec() *supervisor.MergeSpec {
	if p == nil {
		return nil
	}

	spec := p.spec

	return &spec
}

// base is the id of a commit's base, empty for a stream.
func (p *mergePlan) base() string {
	if p == nil || p.spec.Kind != supervisor.MergeCommit {
		return ""
	}

	return p.spec.Layer
}

// touched is a layer a merge touches and the role its record names.
type touched struct {
	id   string
	role crdv1alpha1.SharedLayerMergeRole
}

// mergeOf is the volume's spec.merge as the writer runs it, nil when it
// runs none (S25, who runs it): the volume names a merge, and the record
// on every layer the merge touches names this node, the volume, its role
// on the layer, and an epoch not newer than the one the writer holds.
// Any other node, or the same node at an older grant, runs nothing.
func (a *Attacher) mergeOf(ctx context.Context, vol *crdv1alpha1.SharedVolume) (*mergePlan, error) {
	want := vol.Spec.Merge
	if want == nil {
		return nil, nil //nolint:nilnil // no merge is no plan
	}

	plan := &mergePlan{
		spec:        supervisor.MergeSpec{Kind: string(want.Kind), Layer: want.Layer, Into: want.Into},
		generations: map[string]int64{},
	}
	roles := []touched{{id: want.Layer, role: crdv1alpha1.SharedLayerMergeRoleStreamed}}

	if want.Kind == crdv1alpha1.SharedVolumeMergeCommit {
		roles = []touched{
			{id: want.Layer, role: crdv1alpha1.SharedLayerMergeRoleBase},
			{id: want.Into, role: crdv1alpha1.SharedLayerMergeRoleTop},
		}

		chain := vol.Spec.Chain

		if i := slices.IndexFunc(chain, func(e crdv1alpha1.SharedChainEntry) bool { return e.ID == want.Layer }); i >= 0 {
			plan.written = append(plan.written, chain[i])
		}

		if i := slices.IndexFunc(chain, func(e crdv1alpha1.SharedChainEntry) bool { return e.ID == want.Into }); i >= 0 &&
			i+1 < len(chain) {
			roles = append(roles, touched{id: chain[i+1].ID, role: crdv1alpha1.SharedLayerMergeRoleAbove})
			plan.written = append(plan.written, chain[i+1])
		}
	}

	for _, layerRole := range roles {
		held, ok, err := a.recordAllows(ctx, vol, layerRole)
		if err != nil || !ok {
			return nil, err
		}

		plan.generations[layerRole.id] = held.Status.WriteGeneration
	}

	return plan, nil
}

// prepareMerge is the merge the writer runs and the sizes of its
// refreshed mappings of the layers the merge writes.
func (a *Attacher) prepareMerge(ctx context.Context, sp *space, vol *crdv1alpha1.SharedVolume,
	prev *crdv1alpha1.ResourceSharedStatus,
) (*mergePlan, map[string]int64, error) {
	plan, err := a.mergeOf(ctx, vol)
	if err != nil {
		return nil, nil, err
	}

	refreshed, err := a.refreshWritten(ctx, sp, plan, prev)

	return plan, refreshed, err
}

// recordAllows reports whether the record on the touched layer lets this
// node run the volume's merge, and returns the layer as read directly.
func (a *Attacher) recordAllows(ctx context.Context, vol *crdv1alpha1.SharedVolume, want touched,
) (*crdv1alpha1.SharedLayer, bool, error) {
	var held crdv1alpha1.SharedLayer

	err := a.Reader.Get(ctx, client.ObjectKey{Name: layer.ObjectName(vol.Spec.SharedSpaceID, want.id)}, &held)
	if apierrors.IsNotFound(err) {
		return nil, false, nil
	}

	if err != nil {
		return nil, false, fmt.Errorf("read the layer %s: %w", want.id, err)
	}

	rec := held.Spec.Merge

	return &held, rec != nil && rec.Node == a.Node && rec.Volume == vol.Name && rec.Role == want.role &&
		rec.Epoch <= vol.Spec.Attach.Epoch, nil
}

// generations are the writeGeneration of the volume's frozen layers, by
// id (S25): from the cache, but for the layers of the merge, read
// directly with their records. A cache that lags names an older
// generation, which at worst revives the daemon once more before a
// commit; a generation is never lowered.
func (a *Attacher) generations(ctx context.Context, vol *crdv1alpha1.SharedVolume, plan *mergePlan) map[string]int64 {
	out := map[string]int64{}

	for _, entry := range vol.Spec.Chain {
		var item crdv1alpha1.SharedLayer

		err := a.Client.Get(ctx, client.ObjectKey{Name: entry.Layer}, &item)
		if err == nil && item.Status.WriteGeneration > 0 {
			out[entry.ID] = item.Status.WriteGeneration
		}
	}

	if plan != nil {
		for id, gen := range plan.generations {
			if gen > 0 {
				out[id] = gen
			}
		}
	}

	if len(out) == 0 {
		return nil
	}

	return out
}

// refreshWritten refreshes this node's mapping of every layer the merge
// writes once the coordinator made the LV writable (S5) or extended it:
// a refresh without the read-only list maps it read-write at its current
// size. It returns the size each mapping has after a refresh made while
// the LV was writable; a layer still read-only is not in it.
func (a *Attacher) refreshWritten(ctx context.Context, sp *space, plan *mergePlan,
	prev *crdv1alpha1.ResourceSharedStatus,
) (map[string]int64, error) {
	out := map[string]int64{}
	if plan == nil {
		return out, nil
	}

	for _, entry := range plan.written {
		logical, ok := sp.lvs[entry.LVName]
		if !ok || !logical.Active || logical.Killed || logical.ReadOnly {
			continue
		}

		before := layerOf(prev, entry.ID).RefreshedSizeKib
		if logical.SizeKib > before {
			err := a.lvm().LVRefresh(ctx, sp.vgName, sp.devs, entry.LVName)
			if err != nil {
				return nil, fmt.Errorf("refresh the layer %s/%s: %w", sp.vgName, entry.LVName, err)
			}
		}

		out[entry.ID] = logical.SizeKib
	}

	return out, nil
}

// layerOf is the writer's last report of a layer it writes.
func layerOf(prev *crdv1alpha1.ResourceSharedStatus, id string) crdv1alpha1.ResourceSharedLayerStatus {
	if i := slices.IndexFunc(prev.Layers, func(l crdv1alpha1.ResourceSharedLayerStatus) bool { return l.ID == id }); i >= 0 {
		return prev.Layers[i]
	}

	return crdv1alpha1.ResourceSharedLayerStatus{ID: id}
}

// layerReports are the writer's reports of the layers the merge writes
// (4.1): the size each mapping was refreshed to, and for a commit's base
// the growth request and the allocation, apart from the top's.
func layerReports(plan *mergePlan, prev *crdv1alpha1.ResourceSharedStatus, usage *thin.Usage,
	refreshed map[string]int64,
) []crdv1alpha1.ResourceSharedLayerStatus {
	if plan == nil {
		return nil
	}

	var out []crdv1alpha1.ResourceSharedLayerStatus

	for _, entry := range plan.written {
		last := layerOf(prev, entry.ID)
		report := crdv1alpha1.ResourceSharedLayerStatus{
			ID: entry.ID, RefreshedSizeKib: refreshed[entry.ID],
		}

		if entry.ID == plan.base() {
			report.RequestedPhysicalSizeKib, report.AllocatedKib = last.RequestedPhysicalSizeKib, last.AllocatedKib

			for _, growth := range usage.Layers {
				if growth.ID != entry.ID {
					continue
				}

				if growth.Requested > growth.LVSize {
					report.RequestedPhysicalSizeKib = max(report.RequestedPhysicalSizeKib, ceilKib(growth.Requested))
				}

				report.AllocatedKib = max(report.AllocatedKib, ceilKib(growth.Highest))
			}
		}

		out = append(out, report)
	}

	return out
}

// baseEstimate is the writer's report of a commit's base H before the
// job (8.2, before the job): once H's record names this writer and the
// volume and the re-check passed, and before the volume's spec.merge is
// written, the writer asks for H's last allocation plus what the commit
// adds, C's allocated and zero clusters as the pod reads them, with the
// metadata of that many clusters by Q3's formula. The coordinator
// extends H to it, up to the volume's cap, and the controller writes
// spec.merge only then. C is frozen, so an estimate once reported is
// kept rather than read again; the one kept is the last reported for H,
// which may be a previous merge's into the same H. That one asked for
// less than H holds now, so the error is an estimate too low, which the
// growth round trip of the job covers (review r2 MINOR 5). A read that
// fails is logged and the report goes without it: the merge waits, the
// volume does not.
func (a *Attacher) baseEstimate(ctx context.Context, sp *space, vol *crdv1alpha1.SharedVolume,
	prev *crdv1alpha1.ResourceSharedStatus,
) []crdv1alpha1.ResourceSharedLayerStatus {
	if vol.Spec.Merge != nil {
		return nil
	}

	chain := vol.Spec.Chain

	for i := 0; i+1 < len(chain); i++ {
		var item crdv1alpha1.SharedLayer

		err := a.Client.Get(ctx, client.ObjectKey{Name: chain[i].Layer}, &item)
		rec := item.Spec.Merge

		if err != nil || rec == nil || rec.Role != crdv1alpha1.SharedLayerMergeRoleBase || rec.CloseGrowth {
			continue
		}

		held, ok, err := a.recordAllows(ctx, vol, touched{id: chain[i].ID, role: crdv1alpha1.SharedLayerMergeRoleBase})
		if err != nil || !ok || !held.Spec.Merge.Rechecked {
			return nil
		}

		if last := layerOf(prev, chain[i].ID); last.RequestedPhysicalSizeKib > 0 {
			return []crdv1alpha1.ResourceSharedLayerStatus{last}
		}

		return a.estimate(ctx, sp, held, &chain[i], &chain[i+1])
	}

	return nil
}

// estimate reads what a commit of into adds to base and reports the
// size base asks for.
func (a *Attacher) estimate(ctx context.Context, sp *space, held *crdv1alpha1.SharedLayer,
	base, into *crdv1alpha1.SharedChainEntry,
) []crdv1alpha1.ResourceSharedLayerStatus {
	// The writer mapped the chain before its top in this pass.
	image := "/dev/" + sp.vgName + "/" + into.LVName

	allocated, err := a.Thin.Allocation(ctx, image)
	if err != nil {
		a.Log.Info("cannot estimate a commit; its merge waits", "layer", into.LVName, "error", err.Error())

		return nil
	}

	baseKib := held.Status.AllocatedKib
	if baseKib == 0 {
		baseKib = sp.lvs[base.LVName].SizeKib
	}

	return []crdv1alpha1.ResourceSharedLayerStatus{{
		ID:                       base.ID,
		RequestedPhysicalSizeKib: baseKib + ceilKib(thin.Measure(allocated)),
		AllocatedKib:             held.Status.AllocatedKib,
	}}
}

// maxMergeMessage is the longest message a merge's report carries.
const maxMergeMessage = 1024

// mergeStates are the job's states as the writer reports them.
var mergeStates = map[string]crdv1alpha1.ResourceSharedMergeState{ //nolint:gochecknoglobals // a fixed table
	supervisor.MergeRunning: crdv1alpha1.ResourceSharedMergeRunning,
	supervisor.MergePaused:  crdv1alpha1.ResourceSharedMergePaused,
	supervisor.MergeDone:    crdv1alpha1.ResourceSharedMergeDone,
	supervisor.MergeFailed:  crdv1alpha1.ResourceSharedMergeFailed,
}

// mergeReport is the writer's report of the job of the volume's
// spec.merge (8.2); nil when the volume has no merge or the daemon runs
// another one.
func mergeReport(vol *crdv1alpha1.SharedVolume, status *supervisor.MergeStatus) *crdv1alpha1.ResourceSharedMerge {
	want := vol.Spec.Merge
	if want == nil || status == nil || string(want.Kind) != status.Kind || want.Layer != status.Layer ||
		want.Into != status.Into {
		return nil
	}

	state, ok := mergeStates[status.State]
	if !ok {
		return nil
	}

	message := status.Error
	if len(message) > maxMergeMessage {
		message = message[:maxMergeMessage]
	}

	return &crdv1alpha1.ResourceSharedMerge{
		Kind: want.Kind, Layer: want.Layer, Into: want.Into, State: state, Message: message,
	}
}
