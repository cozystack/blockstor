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

package controller

import (
	"context"
	"fmt"
	"slices"
	"strings"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
)

// decideCut returns the cut snap's volumes switch in (S24), deciding it
// when the snapshot records none yet (S47): the running qcow2 volumes of
// its definition, or of every definition of its group. A group's cut is
// decided once, by its first member by name, when every member exists
// and recorded its plan, that is passed its checks; the others copy it.
// decided is false while a member waits for that. A cut that cannot be
// served is a *take.Refusal.
func (r *SharedSnapshotReconciler) decideCut(ctx context.Context, snap *blockstoriov1alpha1.Snapshot,
) (*take.Cut, bool, error) {
	if _, ok := snap.Annotations[blockstoriov1alpha1.SnapshotAnnotationSharedCut]; ok {
		cut, err := sharedCut(snap)

		return cut, err == nil, err
	}

	batch, ok := sharedBatchOf(snap)
	if !ok {
		cut, err := take.CutOf(ctx, r.Shared, []string{snap.Spec.ResourceDefinitionName}, r.now(), nil)
		if err != nil {
			return nil, false, err
		}

		return cut, true, r.recordCut(ctx, snap, cutValue(cut))
	}

	siblings, err := r.batchSiblings(ctx, batch)
	if err != nil {
		return nil, false, err
	}

	err = siblingFailed(snap, siblings, batch, r.now())
	if err != nil {
		return nil, false, err
	}

	leader := slices.MinFunc(siblings, func(a, b blockstoriov1alpha1.Snapshot) int { return strings.Compare(a.Name, b.Name) })
	if leader.Name != snap.Name {
		return r.copyCut(ctx, snap, &leader)
	}

	if len(siblings) < batch.size || slices.ContainsFunc(siblings, func(s blockstoriov1alpha1.Snapshot) bool { return !planRecorded(&s) }) {
		return nil, false, nil
	}

	var rds []string

	for i := range siblings {
		rd := siblings[i].Spec.ResourceDefinitionName
		if !slices.ContainsFunc(rds, func(other string) bool { return naming.Same(other, rd) }) {
			rds = append(rds, rd)
		}
	}

	cut, err := take.CutOf(ctx, r.Shared, rds, r.now(), nil)
	if err != nil {
		return nil, false, err
	}

	return cut, true, r.recordCut(ctx, snap, cutValue(cut))
}

// copyCut copies the cut the leader of snap's group decided onto snap;
// decided is false until it did.
func (r *SharedSnapshotReconciler) copyCut(ctx context.Context, snap, leader *blockstoriov1alpha1.Snapshot,
) (*take.Cut, bool, error) {
	value, decided := leader.Annotations[blockstoriov1alpha1.SnapshotAnnotationSharedCut]
	if !decided || !planRecorded(leader) {
		return nil, false, nil
	}

	cut, err := sharedCut(leader)
	if err != nil {
		return nil, false, err
	}

	return cut, true, r.recordCut(ctx, snap, value)
}

// recordCut records the decided cut on snap: value is the cut, empty
// for none.
func (r *SharedSnapshotReconciler) recordCut(ctx context.Context, snap *blockstoriov1alpha1.Snapshot, value string) error {
	if snap.Annotations == nil {
		snap.Annotations = map[string]string{}
	}

	snap.Annotations[blockstoriov1alpha1.SnapshotAnnotationSharedCut] = value

	err := r.Update(ctx, snap)
	if err != nil {
		return fmt.Errorf("record the cut of %s: %w", snap.Name, err)
	}

	return nil
}

// cutInTime fails a snapshot whose group's cut is not decided by the
// take's deadline: a member never came, or never passed its checks.
func (r *SharedSnapshotReconciler) cutInTime(ctx context.Context, snap *blockstoriov1alpha1.Snapshot) error {
	err := r.batchFailed(ctx, snap)
	if err != nil {
		return err
	}

	if r.now().After(snap.CreationTimestamp.Add(sharedTakeDeadline)) {
		return fmt.Errorf("%w: the cut of its request was not decided in %s", take.ErrFailed, sharedTakeDeadline)
	}

	return nil
}

// cutValue is cut as recorded: empty for none.
func cutValue(cut *take.Cut) string {
	if cut == nil {
		return ""
	}

	return cut.String()
}
