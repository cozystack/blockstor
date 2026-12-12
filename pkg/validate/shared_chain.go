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
	"slices"

	"github.com/cozystack/blockstor/api/v1alpha1"
)

// ErrSharedChain is wrapped by every refusal of a SharedVolume top, chain
// or merge value or change.
var ErrSharedChain = errors.New("invalid shared volume chain")

// SharedVolumeChain checks a SharedVolume's top, chain and merge on their
// own (docs/shared-lun-snapshots.md S3). The CRD carries the same rules in
// CEL; this copy refuses before the write, in the in-memory store too.
func SharedVolumeChain(spec *v1alpha1.SharedVolumeSpec) error {
	if spec.Format != v1alpha1.SharedVolumeFormatQcow2 && (spec.Top != nil || len(spec.Chain) > 0 || spec.Merge != nil) {
		return fmt.Errorf("%w: top, chain and merge are set only for qcow2 volumes", ErrSharedChain)
	}

	if len(spec.Chain) > v1alpha1.MaxChainEntries {
		return fmt.Errorf("%w: chain has %d entries; at most %d", ErrSharedChain, len(spec.Chain), v1alpha1.MaxChainEntries)
	}

	if spec.Merge != nil && len(spec.Attach.Nodes) >= MaxSharedAttachNodes {
		return fmt.Errorf("%w: merge is empty while two nodes are attached", ErrSharedChain)
	}

	if spec.Merge != nil && spec.Top == nil {
		return fmt.Errorf("%w: merge needs a top", ErrSharedChain)
	}

	err := pending(spec)
	if err != nil {
		return err
	}

	seen := make(map[string]bool, len(spec.Chain))
	for _, entry := range spec.Chain {
		if seen[entry.ID] {
			return fmt.Errorf("%w: chain entries are distinct; %s is listed twice", ErrSharedChain, entry.ID)
		}

		seen[entry.ID] = true
	}

	if spec.Top != nil && seen[spec.Top.ID] {
		return fmt.Errorf("%w: the top is not in the chain", ErrSharedChain)
	}

	return nil
}

// nextTop: qcow2 only, neither the top nor in the chain (S31).
func nextTop(spec *v1alpha1.SharedVolumeSpec) error {
	if spec.NextTop == nil {
		return nil
	}

	if spec.Format != v1alpha1.SharedVolumeFormatQcow2 {
		return fmt.Errorf("%w: nextTop is set only for qcow2 volumes", ErrSharedChain)
	}

	if (spec.Top != nil && spec.Top.ID == spec.NextTop.ID) ||
		slices.ContainsFunc(spec.Chain, func(e v1alpha1.SharedChainEntry) bool { return e.ID == spec.NextTop.ID }) {
		return fmt.Errorf("%w: nextTop is neither the top nor in the chain", ErrSharedChain)
	}

	return nil
}

// pending checks what waits for a take: nextTop and cut.
func pending(spec *v1alpha1.SharedVolumeSpec) error {
	err := nextTop(spec)
	if err != nil {
		return err
	}

	return cut(spec)
}

// cut: qcow2 only, of two to MaxCutVolumes volumes (S24, S44).
func cut(spec *v1alpha1.SharedVolumeSpec) error {
	switch {
	case spec.Cut == nil:
		return nil
	case spec.Format != v1alpha1.SharedVolumeFormatQcow2:
		return fmt.Errorf("%w: cut is set only for qcow2 volumes", ErrSharedChain)
	case len(spec.Cut.Volumes) < 2 || len(spec.Cut.Volumes) > v1alpha1.MaxCutVolumes:
		return fmt.Errorf("%w: a cut has 2 to %d volumes, not %d", ErrSharedChain, v1alpha1.MaxCutVolumes, len(spec.Cut.Volumes))
	}

	return nil
}

// SharedVolumeChainChange checks a change of a SharedVolume's top, chain
// and merge (S3): epoch +1 on every change; the chain grows only by the
// old top under a new top and shrinks by one entry at a time; neither
// moves while two nodes are attached; the top's floor never goes down.
func SharedVolumeChainChange(old, next *v1alpha1.SharedVolumeSpec) error {
	err := SharedVolumeChain(next)
	if err != nil {
		return err
	}

	chainSame := sameChain(old.Chain, next.Chain)
	changed := !chainSame || !sameTop(old.Top, next.Top) || !sameMerge(old.Merge, next.Merge)

	if changed && next.Attach.Epoch != old.Attach.Epoch+1 {
		return fmt.Errorf("%w: every change of top, chain or merge sets attach.epoch to the old epoch plus one", ErrSharedChain)
	}

	if next.Cut != nil && !sameCut(old.Cut, next.Cut) && sameTopID(old.Top, next.Top) {
		return fmt.Errorf("%w: cut is set only together with a new top", ErrSharedChain)
	}

	if !chainSame && !chainAppended(old, next) && !chainShortened(old, next) {
		return fmt.Errorf("%w: chain changes only by appending the old top with a new top, or by removing one entry", ErrSharedChain)
	}

	return topChange(old, next, chainSame)
}

// topChange checks the rules on the top alone.
func topChange(old, next *v1alpha1.SharedVolumeSpec, chainSame bool) error {
	topIDSame := sameTopID(old.Top, next.Top)

	if old.Top != nil && !topIDSame && !lastIs(next.Chain, old.Top.ID) {
		return fmt.Errorf("%w: top.id changes only together with the old top appended to the chain", ErrSharedChain)
	}

	// S36: the image a volume without a top writes, <rd>_<n>, goes
	// into the chain with its first top, or nothing reads it again.
	if old.Top == nil && next.Top != nil && len(next.Chain) != len(old.Chain)+1 {
		return fmt.Errorf("%w: a first top comes only with the image it replaces appended to the chain", ErrSharedChain)
	}

	twoNodes := len(old.Attach.Nodes) >= MaxSharedAttachNodes || len(next.Attach.Nodes) >= MaxSharedAttachNodes
	if (!topIDSame || !chainSame) && twoNodes {
		return fmt.Errorf("%w: top and chain do not change while two nodes are attached", ErrSharedChain)
	}

	if old.Top != nil && topIDSame && next.Top.PhysicalSizeKib < old.Top.PhysicalSizeKib {
		return fmt.Errorf("%w: top.physicalSizeKib never decreases while top.id is unchanged", ErrSharedChain)
	}

	return nil
}

func sameTopID(a, b *v1alpha1.SharedVolumeTop) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}

	return a.ID == b.ID
}

// sameTop compares what the epoch rule covers: id, LV and pristine. The
// floor rises without an epoch.
func sameTop(a, b *v1alpha1.SharedVolumeTop) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}

	return a.ID == b.ID && a.LVName == b.LVName && a.Pristine == b.Pristine
}

func sameCut(a, b *v1alpha1.SharedVolumeCut) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}

	return a.ID == b.ID && a.Node == b.Node && slices.Equal(a.Volumes, b.Volumes) && a.Deadline.Equal(&b.Deadline)
}

func sameChain(a, b []v1alpha1.SharedChainEntry) bool {
	return slices.Equal(a, b)
}

func sameMerge(a, b *v1alpha1.SharedVolumeMerge) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}

	return *a == *b
}

func lastIs(chain []v1alpha1.SharedChainEntry, id string) bool {
	return len(chain) > 0 && chain[len(chain)-1].ID == id
}

// chainAppended: one entry appended, under a top, and the entry is the
// old top when there was one. That the top is new follows: the old top
// is now in the chain, and the top is not.
func chainAppended(old, next *v1alpha1.SharedVolumeSpec) bool {
	if next.Top == nil {
		return false
	}

	if len(next.Chain) != len(old.Chain)+1 || !slices.Equal(next.Chain[:len(old.Chain)], old.Chain) {
		return false
	}

	return old.Top == nil || lastIs(next.Chain, old.Top.ID)
}

// chainShortened: one entry removed, the rest in order, the top kept.
func chainShortened(old, next *v1alpha1.SharedVolumeSpec) bool {
	if old.Top == nil || next.Top == nil || old.Top.ID != next.Top.ID || len(next.Chain)+1 != len(old.Chain) {
		return false
	}

	for i := range old.Chain {
		without := slices.Concat(old.Chain[:i], old.Chain[i+1:])
		if slices.Equal(without, next.Chain) {
			return true
		}
	}

	return false
}
