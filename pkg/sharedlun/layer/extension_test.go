// SPDX-License-Identifier: Apache-2.0

package layer_test

import (
	"context"
	"testing"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
)

// estimated is the writer's report at epoch with its estimate for the
// layer id.
func estimated(epoch int64, id string, kib int64) attach.Reports {
	reports := observed(epoch, 0)
	reports[writer].Shared.Layers = []crdv1alpha1.ResourceSharedLayerStatus{{ID: id, RequestedPhysicalSizeKib: kib}}

	return reports
}

// 8.2, before the job: a commit's spec.merge is written only once the
// base was extended to the estimate its writer reported at the volume's
// epoch, or to the volume's cap when the estimate is past it.
func TestACommitWaitsForItsBaseExtension(t *testing.T) {
	t.Parallel()

	const physical = 8192

	for _, tc := range []struct {
		name    string
		reports attach.Reports
		capKib  int64
		started bool
	}{
		{name: "no estimate", reports: estimated(3, "0000000a", 0)},
		{name: "an estimate at another epoch", reports: estimated(2, "0000000a", physical)},
		{name: "an estimate of another layer", reports: estimated(3, "0000000b", physical)},
		{name: "no report", reports: attach.Reports{}},
		{name: "not extended yet", reports: estimated(3, "0000000a", physical+1)},
		{name: "extended", reports: estimated(3, "0000000a", physical), started: true},
		{name: "extended to the cap", reports: estimated(3, "0000000a", physical*2), capKib: physical, started: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			mem := mergeStore(t, func(v *crdv1alpha1.SharedVolume) { v.Spec.MaxPhysicalSizeKib = tc.capKib })

			merge := takeCommit(t, mem)
			step(t, mem, observed(3, 0), merge, layer.MergeRechecked)
			layerStatus(t, mem, "0000000a", func(s *crdv1alpha1.SharedLayerStatus) {
				s.Permission = crdv1alpha1.SharedLayerPermissionReadWrite
				s.PhysicalSizeKib = physical
			})

			state, err := layer.StepMerge(context.Background(), mem, tc.reports, merge, mergeNow())
			if err != nil {
				t.Fatal(err)
			}

			want := layer.MergeWaitingForExtension
			if tc.started {
				want = layer.MergeStarted
			}

			if state.Step != want || (volumeOf(t, mem).Spec.Merge != nil) != tc.started {
				t.Fatalf("step %s, want %s", state.Step, want)
			}
		})
	}
}

// 8.2: a stream grows the top by its own round trip and waits for no
// estimate.
func TestAStreamWaitsForNoEstimate(t *testing.T) {
	t.Parallel()

	mem := mergeStore(t)
	merge := &layer.Merge{
		Volume: "vm-a-0001", Node: writer, Epoch: 3, Kind: crdv1alpha1.SharedVolumeMergeStream,
		Layer: layer.ObjectName(space, "0000000b"),
	}

	if err := layer.TakeRecords(context.Background(), mem, merge); err != nil {
		t.Fatal(err)
	}

	step(t, mem, attach.Reports{}, merge, layer.MergeRechecked)
	step(t, mem, attach.Reports{}, merge, layer.MergeStarted)
}
