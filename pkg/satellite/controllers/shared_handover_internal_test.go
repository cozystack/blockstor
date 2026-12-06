// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"testing"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attacher"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
)

// docs/shared-lun-qcow2.md 9.3: a change of another node's handover
// report wakes this node's replica; a change of nothing it acts on does
// not.
func TestSiblingSharedReportWakes(t *testing.T) {
	t.Parallel()

	at := func(n int64) *int64 { return &n }
	base := blockstoriov1alpha1.ResourceSharedStatus{
		ObservedEpoch: 3, State: blockstoriov1alpha1.ResourceSharedStateActive, ImageOpenEpoch: at(3),
	}

	for name, change := range map[string]func(s *blockstoriov1alpha1.ResourceSharedStatus){
		"waiting":     func(s *blockstoriov1alpha1.ResourceSharedStatus) { s.Waiting = true },
		"holder":      func(s *blockstoriov1alpha1.ResourceSharedStatus) { s.Holder = "WriteReleased" },
		"released":    func(s *blockstoriov1alpha1.ResourceSharedStatus) { s.ImageOpenEpoch = nil },
		"reopened":    func(s *blockstoriov1alpha1.ResourceSharedStatus) { s.ImageOpenEpoch = at(4) },
		"epoch":       func(s *blockstoriov1alpha1.ResourceSharedStatus) { s.ObservedEpoch = 4 },
		"inactive":    func(s *blockstoriov1alpha1.ResourceSharedStatus) { s.State = "Inactive" },
		"no-change":   func(*blockstoriov1alpha1.ResourceSharedStatus) {},
		"allocations": func(s *blockstoriov1alpha1.ResourceSharedStatus) { s.AllocatedKib = 42 },
	} {
		oldR := &blockstoriov1alpha1.Resource{}
		oldR.Status.Shared = []blockstoriov1alpha1.ResourceSharedStatus{base}
		newR := oldR.DeepCopy()
		change(&newR.Status.Shared[0])

		want := name != "no-change" && name != "allocations"
		if got := siblingChangeAffectsApply(oldR, newR); got != want {
			t.Errorf("%s: %v, want %v", name, got, want)
		}
	}
}

// 5.3: a thin volume is looked at on the attacher's shorter period, not
// on the thick one.
func TestSharedRequeueFollowsTheAttacher(t *testing.T) {
	t.Parallel()

	if got := sharedRequeue(attacher.Result{Requeue: thin.Poll}); got != thin.Poll {
		t.Fatalf("thin: %s, want %s", got, thin.Poll)
	}

	if got := sharedRequeue(attacher.Result{}); got != attacher.Poll {
		t.Fatalf("thick: %s, want %s", got, attacher.Poll)
	}
}
