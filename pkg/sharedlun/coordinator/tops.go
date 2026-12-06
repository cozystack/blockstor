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

package coordinator

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// creatingSuffix ends the name an LV has between lvcreate and lvrename
// (vg.CreatingLVName).
const creatingSuffix = "_new"

// topLV is the LV a volume's consumer writes: spec.top's, or for a
// volume created before snapshots its first LV, <rd>_<n>
// (docs/shared-lun-snapshots.md S3).
func topLV(vol *crdv1alpha1.SharedVolume) string {
	if vol.Spec.Top != nil {
		return vol.Spec.Top.LVName
	}

	return vg.LVName(vol.Spec.ResourceDefinition, vol.Spec.VolumeNumber)
}

// creatingLV is the temporary name of final while it is created.
func creatingLV(final string) string { return final + creatingSuffix }

// floorKib is the size the top's LV never shrinks below: spec.top's
// floor, or the volume's for a volume without one.
func floorKib(vol *crdv1alpha1.SharedVolume) int64 {
	if vol.Spec.Top != nil {
		return vol.Spec.Top.PhysicalSizeKib
	}

	return vol.Spec.PhysicalSizeKib
}

// parentID is the id of the layer under the top, empty for an empty
// chain.
func parentID(vol *crdv1alpha1.SharedVolume) string {
	if n := len(vol.Spec.Chain); n > 0 {
		return vol.Spec.Chain[n-1].ID
	}

	return ""
}

// measuredOnTop reports whether a growth report was measured on the
// volume's current top; a report of an older top is ignored (S21).
func measuredOnTop(vol *crdv1alpha1.SharedVolume, report *crdv1alpha1.ResourceSharedStatus) bool {
	return vol.Spec.Top == nil || report.TopID == vol.Spec.Top.ID
}

// ownLVs are the LVs a volume's delete removes: its top, a next top it
// asked for, and their leftovers. The layers of its chain are not its
// own; they go by their references (S14, S22).
func ownLVs(vol *crdv1alpha1.SharedVolume) []string {
	top := topLV(vol)
	out := []string{top, creatingLV(top)}

	if next := vol.Spec.NextTop; next != nil {
		out = append(out, next.LVName, creatingLV(next.LVName))
	}

	return out
}

// tag adds the tags of want that info lacks and drops the creating tag.
func (c *Coordinator) tag(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	info *vg.LVInfo, want []string,
) error {
	var add, del []string

	for _, tag := range want {
		if !info.HasTag(tag) {
			add = append(add, tag)
		}
	}

	if info.HasTag(vg.TagCreating) {
		del = []string{vg.TagCreating}
	}

	if len(add)+len(del) == 0 {
		return nil
	}

	err := c.write(ctx, space, devs, "lvchange --addtag/--deltag "+info.Name, func(ctx context.Context) error {
		return c.cfg.LVM.LVTags(ctx, space.Spec.VGName, devs, info.Name, add, del)
	})
	if err != nil {
		return fmt.Errorf("tag %s: %w", info.Name, err)
	}

	return nil
}

// settleTop is settle for a volume with spec.top: it records the top's
// LV in status.top, which also follows a snapshot's switch to a new top,
// clears status.nextTop once that next top is the top, and keeps the
// top's tags naming the layer under it.
func (c *Coordinator) settleTop(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	vol *crdv1alpha1.SharedVolume, info vg.LVInfo, allocatedKib int64,
) error {
	top := vol.Spec.Top

	err := c.tag(ctx, space, devs, &info,
		layer.TopTags(space.Name, vol.Spec.ResourceDefinition, vol.Spec.VolumeNumber, top.ID, parentID(vol)))
	if err != nil {
		return err
	}

	want := crdv1alpha1.SharedVolumeTopStatus{ID: top.ID, LVUUID: info.UUID, PhysicalSizeKib: info.SizeKib}
	full := imageFull(vol, info.SizeKib, allocatedKib)
	failed := meta.IsStatusConditionTrue(vol.Status.Conditions, crdv1alpha1.SharedVolumeConditionExtendFailed)
	promoted := vol.Status.NextTop != nil && vol.Status.NextTop.ID == top.ID

	if vol.Status.Top != nil && *vol.Status.Top == want && !failed && !promoted &&
		(full == nil || conditionHolds(vol.Status.Conditions, full)) {
		return nil
	}

	return c.setVolume(ctx, vol, func(status *crdv1alpha1.SharedVolumeStatus) {
		status.Top = &want

		if status.NextTop != nil && status.NextTop.ID == top.ID {
			status.NextTop = nil
		}

		if full != nil {
			meta.SetStatusCondition(&status.Conditions, *full)
		}

		if failed {
			meta.SetStatusCondition(&status.Conditions, metav1.Condition{
				Type: crdv1alpha1.SharedVolumeConditionExtendFailed, Status: metav1.ConditionFalse,
				Reason: "Extended", Message: fmt.Sprintf("the LV has the %d KiB it needs", info.SizeKib),
			})
		}
	})
}

// createNextTop creates the top the controller asked for in
// spec.nextTop (S31) as a volume is created (5.3): lvcreate under a
// temporary name with the creating tag, creatingNode, the wipe and the
// format of an empty image of the volume's virtual size with no backing
// in its header (5.1), the rename and the top's tags. status.nextTop
// says it is ready. Nothing maps it until the controller makes it the
// top. A status.nextTop that spec.nextTop no longer names is cleared
// first, so a next top asked for again under the same id is created
// anew, not taken for the one recorded before (review r4 MINOR 6).
func (c *Coordinator) createNextTop(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	vol *crdv1alpha1.SharedVolume, lvs lvSet,
) error {
	err := c.clearStaleNextTop(ctx, vol)
	if err != nil {
		return err
	}

	next := vol.Spec.NextTop
	if next == nil || (vol.Status.NextTop != nil && vol.Status.NextTop.ID == next.ID) {
		return nil
	}

	if c.cfg.Images == nil {
		return c.nextTopFailed(ctx, vol, "NotServed", "the coordinator's node has no blockstor-qsd pod to format qcow2 images")
	}

	if lv, ok := lvs[next.LVName]; ok {
		return c.finishNextTop(ctx, space, devs, vol, &lv)
	}

	tmp := creatingLV(next.LVName)
	if lv, ok := lvs[tmp]; ok {
		removed, err := c.removeLeftover(ctx, space, devs, vol, &lv)
		if !removed || err != nil {
			return err
		}
	}

	renamed, err := c.makeNextTop(ctx, space, devs, vol, tmp)
	if err != nil {
		return err
	}

	return c.finishNextTop(ctx, space, devs, vol, renamed)
}

// clearStaleNextTop clears a status.nextTop that spec.nextTop no longer
// names.
func (c *Coordinator) clearStaleNextTop(ctx context.Context, vol *crdv1alpha1.SharedVolume) error {
	stale, next := vol.Status.NextTop, vol.Spec.NextTop
	if stale == nil || (next != nil && stale.ID == next.ID) {
		return nil
	}

	return c.setVolume(ctx, vol, func(status *crdv1alpha1.SharedVolumeStatus) {
		if status.NextTop != nil && status.NextTop.ID == stale.ID {
			status.NextTop = nil
		}
	})
}

// makeNextTop creates, formats and renames the next top's LV.
func (c *Coordinator) makeNextTop(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	vol *crdv1alpha1.SharedVolume, tmp string,
) (*vg.LVInfo, error) {
	next := vol.Spec.NextTop

	err := c.createLV(ctx, space, devs, vol, tmp, next.PhysicalSizeKib, crdv1alpha1.SharedVolumeConditionNextTopCreated)
	if err != nil {
		return nil, err
	}

	err = c.setVolume(ctx, vol, func(status *crdv1alpha1.SharedVolumeStatus) { status.CreatingNode = c.cfg.Node })
	if err != nil {
		return nil, err
	}

	err = c.wipe(ctx, space, devs, vol, tmp)
	if err != nil {
		return nil, err
	}

	err = c.setVolume(ctx, vol, func(status *crdv1alpha1.SharedVolumeStatus) { status.CreatingNode = "" })
	if err != nil {
		return nil, err
	}

	err = c.write(ctx, space, devs, "lvrename "+tmp+" "+next.LVName, func(ctx context.Context) error {
		return c.cfg.LVM.LVRename(ctx, space.Spec.VGName, devs, tmp, next.LVName)
	})
	if err != nil {
		return nil, fmt.Errorf("lvrename %s: %w", tmp, err)
	}

	lvs, err := c.lvs(ctx, space, devs)
	if err != nil {
		return nil, err
	}

	renamed, ok := lvs[next.LVName]
	if !ok {
		return nil, fmt.Errorf("lvrename %s: %w", next.LVName, errLVMissing)
	}

	return &renamed, nil
}

// finishNextTop tags the next top and reports it ready. The tag naming
// the layer under it follows once it is the top (settleTop).
func (c *Coordinator) finishNextTop(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	vol *crdv1alpha1.SharedVolume, info *vg.LVInfo,
) error {
	next := vol.Spec.NextTop

	err := c.tag(ctx, space, devs, info,
		layer.TopTags(space.Name, vol.Spec.ResourceDefinition, vol.Spec.VolumeNumber, next.ID, ""))
	if err != nil {
		return err
	}

	return c.setVolume(ctx, vol, func(status *crdv1alpha1.SharedVolumeStatus) {
		status.NextTop = &crdv1alpha1.SharedVolumeTopStatus{ID: next.ID, LVUUID: info.UUID, PhysicalSizeKib: info.SizeKib}
		meta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type: crdv1alpha1.SharedVolumeConditionNextTopCreated, Status: metav1.ConditionTrue,
			Reason: "Created", Message: "LV " + space.Spec.VGName + "/" + info.Name, ObservedGeneration: vol.Generation,
		})
	})
}

// nextTopGeneration is the generation a condition of type condType
// records: the volume's for NextTopCreated, so the controller tells a
// failure of the next top it asked for from one of an earlier ask; zero
// for the others.
func nextTopGeneration(vol *crdv1alpha1.SharedVolume, condType string) int64 {
	if condType == crdv1alpha1.SharedVolumeConditionNextTopCreated {
		return vol.Generation
	}

	return 0
}

// nextTopFailed records why the next top cannot be created.
func (c *Coordinator) nextTopFailed(ctx context.Context, vol *crdv1alpha1.SharedVolume, reason, message string) error {
	cond := metav1.Condition{
		Type: crdv1alpha1.SharedVolumeConditionNextTopCreated, Status: metav1.ConditionFalse,
		Reason: reason, Message: message, ObservedGeneration: vol.Generation,
	}
	if conditionHolds(vol.Status.Conditions, &cond) {
		return nil
	}

	return c.setVolume(ctx, vol, func(status *crdv1alpha1.SharedVolumeStatus) {
		meta.SetStatusCondition(&status.Conditions, cond)
	})
}
