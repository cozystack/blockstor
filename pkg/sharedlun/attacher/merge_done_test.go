// SPDX-License-Identifier: Apache-2.0

package attacher_test

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
)

// streamAIntoC records, after the online snapshot of the thin env's
// volume (chain A under the top C at epoch 4), the stream of A into C at
// epoch 5, with its record on A, as the controller does (8.2, S25).
func streamAIntoC(t *testing.T, e *env) {
	t.Helper()

	snapshotOnline(t, e)

	var vol crdv1alpha1.SharedVolume

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol)
	if err != nil {
		t.Fatal(err)
	}

	vol.Spec.Merge = &crdv1alpha1.SharedVolumeMerge{Kind: crdv1alpha1.SharedVolumeMergeStream, Layer: layerA, Into: topC}
	vol.Spec.Attach.Epoch = 5

	err = e.cli.Update(t.Context(), &vol)
	if err != nil {
		t.Fatal(err)
	}

	err = e.cli.Create(t.Context(), &crdv1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: layer.ObjectName("san-a", layerA)},
		Spec: crdv1alpha1.SharedLayerSpec{
			SharedSpaceID: "san-a", ID: layerA, LVName: lvName,
			Merge: record(self, 5, crdv1alpha1.SharedLayerMergeRoleStreamed),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
}

// 8.2, stand Z1 defect 2: once the job of the volume's merge completed,
// the supervisor runs the record less the merged layer and says its
// graph is not the recorded one. That is the graph the record asks for,
// so the writer reports the epoch with the job Done, which is what the
// controller records the result on; a job that still runs while the pod
// does not confirm the graph holds the report, and so does a completed
// job of a merge the record no longer asks for.
func TestTheWriterReportsACompletedMerge(t *testing.T) {
	t.Parallel()

	stream := supervisor.MergeSpec{Kind: supervisor.MergeStream, Layer: layerA, Into: topC}

	for _, tc := range []struct {
		name  string
		merge *supervisor.MergeStatus
		live  bool
		want  crdv1alpha1.ResourceSharedMergeState
	}{
		{
			name: "done", merge: &supervisor.MergeStatus{MergeSpec: stream, State: supervisor.MergeDone},
			want: crdv1alpha1.ResourceSharedMergeDone,
		},
		{
			name: "failed", merge: &supervisor.MergeStatus{MergeSpec: stream, State: supervisor.MergeFailed, Error: "boom"},
			live: true, want: crdv1alpha1.ResourceSharedMergeFailed,
		},
		{name: "running, unconfirmed", merge: &supervisor.MergeStatus{MergeSpec: stream, State: supervisor.MergeRunning}},
		{name: "done, another merge", merge: &supervisor.MergeStatus{
			MergeSpec: supervisor.MergeSpec{Kind: supervisor.MergeStream, Layer: layerB, Into: topC}, State: supervisor.MergeDone,
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
			fake.graph = &supervisor.Graph{Top: "/dev/" + vgName + "/" + lvName, Live: true}

			if got := e.syncThin(t); got.ObservedEpoch != 3 || got.State != crdv1alpha1.ResourceSharedStateActive {
				t.Fatalf("before: %+v", got)
			}

			streamAIntoC(t, e)

			fake.graph = &supervisor.Graph{Top: "/dev/" + vgName + "/" + layer.LVName(topC), Live: tc.live}
			fake.merge = tc.merge

			got := e.syncThin(t)

			if tc.want == "" {
				if got.ObservedEpoch != 3 || got.Merge != nil {
					t.Fatalf("reported a graph the pod does not confirm: %+v", got)
				}

				return
			}

			if got.ObservedEpoch != 5 || got.TopID != topC || got.Merge == nil || got.Merge.State != tc.want ||
				got.Merge.Layer != layerA || got.Merge.Into != topC {
				t.Fatalf("report %+v, merge %+v", got, got.Merge)
			}
		})
	}
}
