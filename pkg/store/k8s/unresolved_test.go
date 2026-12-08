// SPDX-License-Identifier: Apache-2.0

package k8s_test

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/store"
)

// Stand run Z5: a Snapshot read through a schema without sharedLayers
// comes back taken and naming nothing; Unresolved lists it, and only it.
func TestUnresolvedSnapshots(t *testing.T) {
	t.Parallel()

	snap := func(name string, flags []string, layers ...string) *crdv1alpha1.Snapshot {
		out := &crdv1alpha1.Snapshot{
			ObjectMeta: metav1.ObjectMeta{Name: "vm-a." + name},
			Spec:       crdv1alpha1.SnapshotSpec{ResourceDefinitionName: "vm-a", SnapshotName: name},
			Status:     crdv1alpha1.SnapshotStatus{Flags: flags},
		}

		for _, l := range layers {
			out.Spec.SharedLayers = append(out.Spec.SharedLayers, crdv1alpha1.SnapshotSharedLayer{Layer: l})
		}

		return out
	}

	taken := []string{crdv1alpha1.SnapshotStatusFlagSuccessful}
	st := sharedLayerStore(t,
		snap("named", taken, "san-a.0000000a"),
		snap("pruned", taken),
		snap("pending", nil),
	)

	for _, list := range []func(context.Context) ([]store.SnapshotLayerRef, error){
		st.SnapshotLayers().Unresolved, st.SnapshotLayers().UnresolvedDirect,
	} {
		got, err := list(context.Background())
		if err != nil || len(got) != 1 || got[0].Definition != "vm-a" || got[0].Snapshot != "pruned" || got[0].Layer != "" {
			t.Fatalf("unresolved %+v, %v", got, err)
		}
	}
}
