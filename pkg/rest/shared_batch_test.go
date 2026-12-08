// SPDX-License-Identifier: Apache-2.0

package rest

import (
	"testing"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
)

// S46: the shared snapshots of a request with more than one of them
// carry the request as their batch, so they succeed or fail together; a
// request's only shared snapshot, and an entry of another pool, carry
// none, and a batch a retried request carried is replaced.
func TestASharedBatchIsRecordedOnItsSnapshots(t *testing.T) {
	t.Parallel()

	stale := map[string]string{crdv1alpha1.SnapshotAnnotationSharedBatch: "old:3"}
	snaps := []apiv1.Snapshot{
		{Name: "s", ResourceName: "a", SharedSpaceID: "san-a", Annotations: stale},
		{Name: "s", ResourceName: "b"},
		{Name: "s", ResourceName: "c", SharedSpaceID: "san-a"},
	}

	setSharedBatch(snaps, "g1")

	for i, want := range []string{"g1:2", "", "g1:2"} {
		if got := snaps[i].Annotations[crdv1alpha1.SnapshotAnnotationSharedBatch]; got != want {
			t.Fatalf("%s: batch %q, want %q", snaps[i].ResourceName, got, want)
		}
	}

	one := []apiv1.Snapshot{{Name: "s", ResourceName: "a", SharedSpaceID: "san-a", Annotations: map[string]string{
		crdv1alpha1.SnapshotAnnotationSharedBatch: "old:3",
	}}}

	setSharedBatch(one, "g2")

	if got, ok := one[0].Annotations[crdv1alpha1.SnapshotAnnotationSharedBatch]; ok {
		t.Fatalf("a request's only shared snapshot carries the batch %q", got)
	}
}
