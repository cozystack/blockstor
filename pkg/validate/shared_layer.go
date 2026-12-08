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

package validate

import (
	"errors"
	"fmt"

	"github.com/cozystack/blockstor/api/v1alpha1"
)

// ErrSharedLayer is wrapped by every refusal of a SharedLayer spec change.
var ErrSharedLayer = errors.New("invalid shared layer")

// SharedLayerNew is the in-process copy of the CEL rules on a new
// SharedLayer: its name is <sharedSpaceID>.<id>, removeConfirmed comes
// only with removing (S22), and a merge record it carries comes without
// rechecked and closeGrowth (S25).
func SharedLayerNew(layer *v1alpha1.SharedLayer) error {
	if layer.Name != layer.Spec.SharedSpaceID+"."+layer.Spec.ID {
		return fmt.Errorf("%w: the name is <sharedSpaceID>.<id>", ErrSharedLayer)
	}

	if layer.Spec.RemoveConfirmed && !layer.Spec.Removing {
		return fmt.Errorf("%w: removeConfirmed needs removing", ErrSharedLayer)
	}

	return mergeRecordChange(nil, layer.Spec.Merge)
}

// SharedLayerStatusChange is the in-process copy of the CEL rules on a
// write of SharedLayer.status: lvUUID is kept once set, and
// writeGeneration never decreases (S25).
func SharedLayerStatusChange(old, next *v1alpha1.SharedLayerStatus) error {
	if old.LVUUID != "" && next.LVUUID != old.LVUUID {
		return fmt.Errorf("%w: status.lvUUID is immutable once set", ErrSharedLayer)
	}

	if next.WriteGeneration < old.WriteGeneration {
		return fmt.Errorf("%w: writeGeneration never decreases", ErrSharedLayer)
	}

	return nil
}

// SharedLayerChange is the in-process copy of the CEL rules on a change of
// SharedLayer.spec (docs/shared-lun-snapshots.md 4.1, S22, S25): the
// identity and the origin are immutable, removeConfirmed is set only
// after removing was, is never cleared and keeps removing set, and a
// merge record is taken without rechecked and closeGrowth and replaced
// only after it was cleared, its rechecked and closeGrowth set once.
func SharedLayerChange(old, next *v1alpha1.SharedLayerSpec) error {
	if old.SharedSpaceID != next.SharedSpaceID || old.ID != next.ID || old.LVName != next.LVName ||
		old.VirtualSizeKib != next.VirtualSizeKib {
		return fmt.Errorf("%w: sharedSpaceID, id, lvName and virtualSizeKib are immutable", ErrSharedLayer)
	}

	if (old.Origin == nil) != (next.Origin == nil) || (old.Origin != nil && *old.Origin != *next.Origin) {
		return fmt.Errorf("%w: origin is immutable", ErrSharedLayer)
	}

	err := backingChange(old, next)
	if err != nil {
		return err
	}

	if old.RemoveConfirmed && !next.RemoveConfirmed {
		return fmt.Errorf("%w: removeConfirmed cannot be cleared", ErrSharedLayer)
	}

	if next.RemoveConfirmed && !next.Removing {
		return fmt.Errorf("%w: removeConfirmed needs removing", ErrSharedLayer)
	}

	if next.RemoveConfirmed && !old.Removing {
		return fmt.Errorf("%w: removeConfirmed is set only in a write after the one that set removing", ErrSharedLayer)
	}

	return mergeRecordChange(old.Merge, next.Merge)
}

// backingChange: a layer's backing is never cleared, and changes only
// under the merge record that names the layer above a commit's top: the
// result of that commit moves it from C to H (8.2). A layer with no
// backing may be given one, the record's repair after stand run Z5.
func backingChange(old, next *v1alpha1.SharedLayerSpec) error {
	if old.Backing == "" || next.Backing == old.Backing {
		return nil
	}

	if next.Backing == "" {
		return fmt.Errorf("%w: backing cannot be cleared", ErrSharedLayer)
	}

	if old.Merge == nil || old.Merge.Role != v1alpha1.SharedLayerMergeRoleAbove {
		return fmt.Errorf("%w: backing changes only under the merge record of the layer above", ErrSharedLayer)
	}

	return nil
}

// mergeRecordChange: a record is taken without rechecked and
// closeGrowth, keeps its identity while it exists, and rechecked and
// closeGrowth, once set, go only with the whole record.
func mergeRecordChange(old, next *v1alpha1.SharedLayerMerge) error {
	if next == nil {
		return nil
	}

	if old == nil {
		if next.Rechecked || next.CloseGrowth {
			return fmt.Errorf("%w: a merge record is taken without rechecked and closeGrowth", ErrSharedLayer)
		}

		return nil
	}

	if old.Volume != next.Volume || old.Node != next.Node || old.Epoch != next.Epoch || old.Role != next.Role {
		return fmt.Errorf("%w: a merge record is replaced only after it was cleared", ErrSharedLayer)
	}

	if old.Rechecked && !next.Rechecked {
		return fmt.Errorf("%w: rechecked cannot be cleared", ErrSharedLayer)
	}

	if old.CloseGrowth && !next.CloseGrowth {
		return fmt.Errorf("%w: closeGrowth cannot be cleared", ErrSharedLayer)
	}

	return nil
}
