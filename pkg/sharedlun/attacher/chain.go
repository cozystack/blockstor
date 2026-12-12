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
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// chainActive reports whether this node maps the top of vol or a layer of
// its chain, as the pass found the LVs.
func chainActive(sp *space, vol *crdv1alpha1.SharedVolume) bool {
	if vol.Spec.Top != nil && sp.lvs[vol.Spec.Top.LVName].Active {
		return true
	}

	return slices.ContainsFunc(vol.Spec.Chain, func(entry crdv1alpha1.SharedChainEntry) bool {
		return sp.lvs[entry.LVName].Active
	})
}

// topLV is the LV of a volume's top (docs/shared-lun-snapshots.md S3):
// spec.top's, <rd>_<n> for a volume without one. With the object gone,
// it is the LV whose tags name the volume as its top, if this node maps
// one.
func topLV(vol *crdv1alpha1.SharedVolume, found bool, sp *space, rdName string, vn int32) string {
	if found && vol.Spec.Top != nil {
		return vol.Spec.Top.LVName
	}

	legacy := vg.LVName(rdName, vn)
	if found {
		return legacy
	}

	if lv, ok := sp.lvs[legacy]; ok && lv.Active {
		return legacy
	}

	for name, lv := range sp.lvs {
		owner, number, ok := lv.Owner()
		if ok && lv.Active && owner == rdName && number == vn && hasTagPrefix(&lv, layer.TagTopPrefix) {
			return name
		}
	}

	return legacy
}

// topID is the id of the volume's top, empty for a volume without one.
func topID(vol *crdv1alpha1.SharedVolume) string {
	if vol.Spec.Top != nil {
		return vol.Spec.Top.ID
	}

	return ""
}

// backing is the volume's chain as the daemon opens it.
func backing(sp *space, vol *crdv1alpha1.SharedVolume) []daemon.Layer {
	out := make([]daemon.Layer, 0, len(vol.Spec.Chain))

	for _, entry := range vol.Spec.Chain {
		out = append(out, daemon.Layer{ID: entry.ID, Image: "/dev/" + sp.vgName + "/" + entry.LVName})
	}

	return out
}

// mapImage maps the volume's chain, then its top, called name (C5).
func (a *Attacher) mapImage(ctx context.Context, sp *space, vol *crdv1alpha1.SharedVolume, name string) error {
	err := a.mapChain(ctx, sp, vol)
	if err != nil {
		return err
	}

	err = a.lvm().LVActivate(ctx, sp.vgName, sp.devs, name)
	if err != nil {
		return fmt.Errorf("activate %s/%s: %w", sp.vgName, name, err)
	}

	return nil
}

// mapChain maps every layer of the volume's chain that this node does not
// map yet, read-only whatever the LV's permission (S5, C5). It runs after
// the direct read that let this node map the volume, before the top. A
// layer it maps already is refreshed when its mapping is shorter than the
// LV in the metadata (S25, growth before the release): a commit's base
// that grew after this node mapped it would read EIO past the mapping.
func (a *Attacher) mapChain(ctx context.Context, sp *space, vol *crdv1alpha1.SharedVolume) error {
	for _, entry := range vol.Spec.Chain {
		err := a.settleKilledLayer(ctx, sp, entry.LVName)
		if err != nil {
			return err
		}

		if lv := sp.lvs[entry.LVName]; lv.Active {
			err := a.refreshShort(ctx, sp, &lv)
			if err != nil {
				return err
			}

			continue
		}

		err = a.lvm().LVActivateReadOnly(ctx, sp.vgName, sp.devs, entry.LVName)
		if err != nil {
			return fmt.Errorf("activate the layer %s/%s read-only: %w", sp.vgName, entry.LVName, err)
		}
	}

	return nil
}

// errLayerKilledOpen refuses to map a volume over a frozen layer whose
// mapping was killed while a holder still has it open (D23): nothing may
// be stacked over an error table.
var errLayerKilledOpen = errors.New("a layer of the chain is killed and still open here")

// settleKilledLayer brings a frozen layer whose mapping was killed back
// to unmapped, so that the chain maps it again read-only: a killed table
// answers every read with an error. A killed mapping still open is left
// for its holder to close, and the volume is not mapped over it.
func (a *Attacher) settleKilledLayer(ctx context.Context, sp *space, name string) error {
	frozen, ok := sp.lvs[name]
	if !ok || !frozen.Active || !frozen.Killed {
		return nil
	}

	if frozen.Open {
		return fmt.Errorf("%w: %s/%s", errLayerKilledOpen, sp.vgName, name)
	}

	err := a.lvm().LVDeactivate(ctx, sp.vgName, sp.devs, name)
	if err != nil {
		return fmt.Errorf("deactivate the killed layer %s/%s: %w", sp.vgName, name, err)
	}

	frozen.Active, frozen.Killed = false, false
	sp.lvs[name] = frozen

	return nil
}

// refreshShort refreshes this node's mapping of a frozen LV whose mapping
// is shorter than the LV. Only a read-only LV: one with permission rw is
// a merge's, whose writer refreshes it (8.2), and a refresh here would
// map it read-write. A killed mapping is never refreshed (6.1).
func (a *Attacher) refreshShort(ctx context.Context, sp *space, frozen *vg.LVInfo) error {
	if a.Exec == nil || !frozen.ReadOnly || frozen.Killed {
		return nil
	}

	path := "/dev/" + sp.vgName + "/" + frozen.Name

	out, err := a.Exec.Run(ctx, "blockdev", "--getsize64", path)
	if err != nil {
		return fmt.Errorf("read the size of the mapping of %s: %w", path, err)
	}

	mapped, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil {
		return fmt.Errorf("read the size of the mapping of %s: %w", path, err)
	}

	if mapped >= frozen.SizeKib*kib {
		return nil
	}

	err = a.lvm().LVRefresh(ctx, sp.vgName, sp.devs, frozen.Name)
	if err != nil {
		return fmt.Errorf("refresh %s/%s: %w", sp.vgName, frozen.Name, err)
	}

	return nil
}

// unmapChain unmaps the layers of the volume's chain that no other
// volume this node holds lists (S13, C17), on a direct read, and the
// closed frozen layers no held volume lists or recorded graph opens:
// a merge's result may have dropped one from the chain before the pass
// that unmaps it, and the release confirms the drop too (review r2
// MINOR 1). Without the volume's object its chain is not known, and
// every closed layer no held volume lists goes. It returns the layers
// vol dropped that stay mapped (ownDrops): a release must not confirm
// while one stays (review r3 M2, MINOR 1). Its unmap has the window of
// unmapDropped's: another volume granted a layer meanwhile may find it
// active just before this unmap deactivates it, and maps it again on
// its next pass, its daemon not yet open on it.
func (a *Attacher) unmapChain(ctx context.Context, sp *space, vol *crdv1alpha1.SharedVolume) ([]string, error) {
	if vol == nil {
		return a.unmapDropped(ctx, sp, nil)
	}

	dropped := droppedLayers(sp, vol)
	if len(dropped) == 0 && !slices.ContainsFunc(vol.Spec.Chain, func(e crdv1alpha1.SharedChainEntry) bool {
		return sp.lvs[e.LVName].Active
	}) {
		return nil, nil
	}

	chains, recorded, err := a.heldSplit(ctx, sp, vol.Name)
	if err != nil {
		return nil, err
	}

	for _, entry := range slices.Backward(vol.Spec.Chain) {
		if chains[entry.LVName] || recorded[entry.LVName] || !sp.lvs[entry.LVName].Active {
			continue
		}

		err = a.lvm().LVDeactivate(ctx, sp.vgName, sp.devs, entry.LVName)
		if err != nil {
			return nil, fmt.Errorf("deactivate the layer %s/%s: %w", sp.vgName, entry.LVName, err)
		}
	}

	kept, err := a.unmapUnheld(ctx, sp, dropped, chains, recorded)
	if err != nil {
		return nil, err
	}

	return a.ownDrops(ctx, sp, vol, kept)
}

// ownDrops is the layers of kept that vol itself dropped from its chain
// and that may still be vol's: those whose SharedLayer lists vol in
// releasing, on a direct read, and that are open, by a daemon this node
// cannot name, or that vol's own recorded graph opens. Only these hold
// vol's confirmation back; a layer another volume dropped, or one vol
// dropped that only another volume's recorded graph opens, is that
// volume's to confirm (review r3 M3, r4 MINOR 4). Without vol every
// layer of kept counts.
func (a *Attacher) ownDrops(ctx context.Context, sp *space, vol *crdv1alpha1.SharedVolume, kept []string,
) ([]string, error) {
	if vol == nil || len(kept) == 0 {
		return kept, nil
	}

	var list crdv1alpha1.SharedLayerList

	err := a.Reader.List(ctx, &list)
	if err != nil {
		return nil, fmt.Errorf("list shared layers: %w", err)
	}

	var own map[string]bool

	var out []string

	for i := range list.Items {
		spec := &list.Items[i].Spec
		if spec.SharedSpaceID != sp.shared.Name || !slices.Contains(kept, spec.LVName) ||
			!slices.ContainsFunc(spec.Releasing, func(r crdv1alpha1.SharedLayerRelease) bool { return r.Volume == vol.Name }) {
			continue
		}

		if !sp.lvs[spec.LVName].Open && own == nil {
			own, err = a.ownRecorded(ctx, sp.vgName, vol)
			if err != nil {
				return nil, err
			}
		}

		if sp.lvs[spec.LVName].Open || own[spec.LVName] {
			out = append(out, spec.LVName)
		}
	}

	slices.Sort(out)

	return out, nil
}

// ownRecorded is the LVs of the VG vgName that vol's own recorded graph
// opens.
func (a *Attacher) ownRecorded(ctx context.Context, vgName string, vol *crdv1alpha1.SharedVolume) (map[string]bool, error) {
	out := map[string]bool{}

	if a.Thin == nil {
		return out, nil
	}

	records, err := a.Thin.Records(ctx)
	if err != nil {
		return nil, fmt.Errorf("list the layers the qsd pod recorded: %w", err)
	}

	prefix := "/dev/" + vgName + "/"

	for image := range records.Of(thin.VDUSEName(vol.Spec.ResourceDefinition, vol.Spec.VolumeNumber)) {
		if name, ok := strings.CutPrefix(image, prefix); ok {
			out[name] = true
		}
	}

	return out, nil
}

// unmapDropped unmaps the frozen layers this node maps that no volume it
// holds lists any more and that nothing has open: the layers a merge's
// result dropped from vol's chain once its daemon runs the new graph
// (7.2, C17), before the report that confirms their release. Without
// vol, as when the volume's object is gone, every such layer goes. It
// returns the dropped layers that stay mapped although no held volume
// lists them, because a daemon has one open or a recorded graph opens
// it: a report must not confirm the drop while one stays (review r2
// MINOR 2). The direct read of the held chains is made only when there
// is a candidate. That read is not ordered with the pass of another
// volume granted the same layer meanwhile: its map may find the layer
// active just before this unmap deactivates it. That volume is still
// Activating then, its daemon not yet open on the layer, and its next
// pass maps its chain again (review r2 MINOR 3).
func (a *Attacher) unmapDropped(ctx context.Context, sp *space, vol *crdv1alpha1.SharedVolume) ([]string, error) {
	dropped := droppedLayers(sp, vol)
	if len(dropped) == 0 {
		return nil, nil
	}

	chains, recorded, err := a.heldSplit(ctx, sp, "")
	if err != nil {
		return nil, err
	}

	return a.unmapUnheld(ctx, sp, dropped, chains, recorded)
}

// droppedLayers are the active frozen layers this node maps that vol's
// chain does not list, sorted; every active frozen layer without vol.
func droppedLayers(sp *space, vol *crdv1alpha1.SharedVolume) []string {
	var out []string

	for name, logical := range sp.lvs {
		if !logical.Active || !hasTagPrefix(&logical, layer.TagLayerPrefix) {
			continue
		}

		if vol != nil && slices.ContainsFunc(vol.Spec.Chain, func(e crdv1alpha1.SharedChainEntry) bool { return e.LVName == name }) {
			continue
		}

		out = append(out, name)
	}

	slices.Sort(out)

	return out
}

// unmapUnheld unmaps the layers of names that no held volume lists, no
// recorded graph opens and nothing has open, and returns those that stay
// for a recorded graph or an open: a layer a held volume lists stays and
// is not returned.
func (a *Attacher) unmapUnheld(ctx context.Context, sp *space, names []string, chains, recorded map[string]bool,
) ([]string, error) {
	var kept []string

	for _, name := range names {
		switch {
		case chains[name]:
		case recorded[name] || sp.lvs[name].Open:
			kept = append(kept, name)
		default:
			err := a.lvm().LVDeactivate(ctx, sp.vgName, sp.devs, name)
			if err != nil {
				return kept, fmt.Errorf("deactivate the dropped layer %s/%s: %w", sp.vgName, name, err)
			}
		}
	}

	return kept, nil
}

// heldLayers reads the space's volumes directly and returns the LVs of
// the chains of those this node holds (attach.nodes or releasing), but
// for the volume called except, and the LVs of the graphs this node's
// supervisor recorded (C4, C5).
func (a *Attacher) heldLayers(ctx context.Context, sp *space, except string) (map[string]bool, error) {
	chains, recorded, err := a.heldSplit(ctx, sp, except)
	if err != nil {
		return nil, err
	}

	maps.Copy(chains, recorded)

	return chains, nil
}

// heldSplit is heldLayers in two: the LVs the held chains list, and the
// LVs the recorded graphs open.
func (a *Attacher) heldSplit(ctx context.Context, sp *space, except string) (map[string]bool, map[string]bool, error) {
	var list crdv1alpha1.SharedVolumeList

	err := a.Reader.List(ctx, &list)
	if err != nil {
		return nil, nil, fmt.Errorf("list shared volumes: %w", err)
	}

	recorded, err := a.recordedLayers(ctx, sp.vgName)
	if err != nil {
		return nil, nil, err
	}

	chains := map[string]bool{}

	for i := range list.Items {
		held := &list.Items[i]
		if held.Spec.SharedSpaceID != sp.shared.Name || held.Name == except ||
			(!attach.InNodes(&held.Spec.Attach, a.Node) && !attach.Releasing(&held.Spec.Attach, a.Node)) {
			continue
		}

		for _, entry := range held.Spec.Chain {
			chains[entry.LVName] = true
		}
	}

	return chains, recorded, nil
}

// recordedLayers is the LVs of the VG vgName that a graph this node's
// supervisor recorded opens: a revive opens them whatever the volumes'
// chains say by then (C4, C5).
func (a *Attacher) recordedLayers(ctx context.Context, vgName string) (map[string]bool, error) {
	out := map[string]bool{}

	if a.Thin == nil {
		return out, nil
	}

	records, err := a.Thin.Records(ctx)
	if err != nil {
		return nil, fmt.Errorf("list the layers the qsd pod recorded: %w", err)
	}

	prefix := "/dev/" + vgName + "/"

	for image := range records.Layers {
		if name, ok := strings.CutPrefix(image, prefix); ok {
			out[name] = true
		}
	}

	return out, nil
}

func hasTagPrefix(lv *vg.LVInfo, prefix string) bool {
	return slices.ContainsFunc(lv.Tags, func(t string) bool { return strings.HasPrefix(t, prefix) })
}
