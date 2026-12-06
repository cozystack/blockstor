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

// SharedLayerChange is the in-process copy of the CEL rules on a change of
// SharedLayer.spec (docs/shared-lun-snapshots.md 4.1, S22, S25): the
// identity is immutable, removeConfirmed is set only after removing was,
// is never cleared and keeps removing set, and a merge record is replaced
// only after it was cleared, its rechecked and closeGrowth set once.
func SharedLayerChange(old, next *v1alpha1.SharedLayerSpec) error {
	if old.SharedSpaceID != next.SharedSpaceID || old.ID != next.ID || old.LVName != next.LVName ||
		old.VirtualSizeKib != next.VirtualSizeKib {
		return fmt.Errorf("%w: sharedSpaceID, id, lvName and virtualSizeKib are immutable", ErrSharedLayer)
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

// mergeRecordChange: a record keeps its identity while it exists, and
// rechecked and closeGrowth, once set, go only with the whole record.
func mergeRecordChange(old, next *v1alpha1.SharedLayerMerge) error {
	if old == nil || next == nil {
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
