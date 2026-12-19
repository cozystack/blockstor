// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
)

// S25: a change of a layer enqueues the volume its merge record names,
// and nothing for a layer without a record.
func TestALayersRecordEnqueuesItsVolume(t *testing.T) {
	t.Parallel()

	item := &blockstoriov1alpha1.SharedLayer{ObjectMeta: metav1.ObjectMeta{Name: "san-a.0000000b"}}
	if got := mergeOfLayer(t.Context(), item); len(got) != 0 {
		t.Fatalf("requests %v", got)
	}

	item.Spec.Merge = &blockstoriov1alpha1.SharedLayerMerge{
		Volume: "pvc-1-0", Node: "n1", Epoch: 3, Role: blockstoriov1alpha1.SharedLayerMergeRoleBase,
	}

	got := mergeOfLayer(t.Context(), item)
	if len(got) != 1 || got[0].Name != "pvc-1-0" {
		t.Fatalf("requests %v", got)
	}

	if got := mergeOfLayer(t.Context(), &blockstoriov1alpha1.SharedVolume{}); len(got) != 0 {
		t.Fatalf("requests for a volume %v", got)
	}
}
