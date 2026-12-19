// SPDX-License-Identifier: Apache-2.0

package take_test

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
)

// 5.2, step 5: a layer a failed take left Freezing under the top settles
// only when no take of the volume runs and no node is on an older top.
func TestSettle(t *testing.T) {
	t.Parallel()

	frozen := layer.ObjectName(space, idA)

	for _, tc := range []struct {
		name   string
		mutate func(*crdv1alpha1.SharedVolume)
		writer writerReport
		want   bool
	}{
		{"the writer on the top", nil, writerReport{epoch: 4, top: idB}, true},
		{"the writer closed", nil, writerReport{epoch: 4}, true},
		{"the writer on the old top", nil, writerReport{epoch: 3, top: idA}, false},
		{"a take in progress", func(v *crdv1alpha1.SharedVolume) {
			v.Spec.NextTop = &crdv1alpha1.SharedVolumeTop{ID: "0c0c0c0c", LVName: layer.LVName("0c0c0c0c")}
		}, writerReport{epoch: 4, top: idB}, false},
		{"a cut in progress", func(v *crdv1alpha1.SharedVolume) {
			v.Spec.Cut = &crdv1alpha1.SharedVolumeCut{ID: "c0ffee00", Node: "node-a", Volumes: []string{vname, "pvc-2-00000"}}
		}, writerReport{epoch: 4, top: idB}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			st := setup(t, func(v *crdv1alpha1.SharedVolume) {
				attached(v)
				v.Spec.Attach.Epoch = 4
				v.Spec.Top = &crdv1alpha1.SharedVolumeTop{ID: idB, LVName: layer.LVName(idB), PhysicalSizeKib: 4096}
				v.Spec.Chain = []crdv1alpha1.SharedChainEntry{{Layer: frozen, ID: idA, LVName: layer.LVName(idA)}}

				if tc.mutate != nil {
					tc.mutate(v)
				}
			})

			err := st.SharedLayers().Create(t.Context(), &crdv1alpha1.SharedLayer{
				ObjectMeta: metav1.ObjectMeta{Name: frozen}, Spec: crdv1alpha1.SharedLayerSpec{SharedSpaceID: space, ID: idA},
			})
			if err != nil {
				t.Fatal(err)
			}

			err = st.SharedLayers().PatchStatus(t.Context(), frozen, func(s *crdv1alpha1.SharedLayerStatus) {
				s.Phase = crdv1alpha1.SharedLayerPhaseFreezing
			})
			if err != nil {
				t.Fatal(err)
			}

			vol := volume(t, st)

			got, err := take.Settle(t.Context(), st, tc.writer.reports, []*crdv1alpha1.SharedVolume{&vol}, frozen)
			if err != nil {
				t.Fatal(err)
			}

			item, err := st.SharedLayers().Get(t.Context(), frozen)
			if err != nil {
				t.Fatal(err)
			}

			ready := item.Status.Phase == crdv1alpha1.SharedLayerPhaseReady
			if got != tc.want || ready != tc.want {
				t.Fatalf("settled %v, phase %s; want %v", got, item.Status.Phase, tc.want)
			}
		})
	}
}
