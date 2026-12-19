// SPDX-License-Identifier: Apache-2.0

package layer_test

import (
	"context"
	"slices"
	"testing"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
)

// reported is the writer's report at epoch of a job of job in state.
func reported(epoch int64, job crdv1alpha1.SharedVolumeMerge, state crdv1alpha1.ResourceSharedMergeState) attach.Reports {
	reports := observed(epoch, 0)
	rep := reports[writer]
	rep.Shared.Merge = &crdv1alpha1.ResourceSharedMerge{Kind: job.Kind, Layer: job.Layer, Into: job.Into, State: state}
	reports[writer] = rep

	return reports
}

// startedMerge takes merge's records and walks its flow to the volume's
// spec.merge at epoch 4.
func startedMerge(t *testing.T, mem *store.InMemory, merge *layer.Merge) crdv1alpha1.SharedVolumeMerge {
	t.Helper()

	err := layer.TakeRecords(context.Background(), mem, merge)
	if err != nil {
		t.Fatal(err)
	}

	step(t, mem, observed(3, 0), merge, layer.MergeRechecked)

	for _, rec := range merge.Records() {
		if rec.Role != crdv1alpha1.SharedLayerMergeRoleTop {
			layerStatus(t, mem, spec(t, mem, idOf(rec.Layer)).ID, func(s *crdv1alpha1.SharedLayerStatus) {
				s.Permission = crdv1alpha1.SharedLayerPermissionReadWrite
			})
		}
	}

	step(t, mem, observed(3, 0), merge, layer.MergeStarted)

	vol := volumeOf(t, mem)
	if vol.Spec.Merge == nil || vol.Spec.Attach.Epoch != 4 {
		t.Fatalf("volume %+v", vol.Spec)
	}

	return *vol.Spec.Merge
}

// idOf is the id of a layer's object name in the test space.
func idOf(name string) string { return name[len(name)-8:] }

func snapshotOf(t *testing.T, mem *store.InMemory, name string, layers ...crdv1alpha1.SnapshotSharedLayer) {
	t.Helper()

	ctx := context.Background()

	err := mem.Snapshots().Create(ctx, &apiv1.Snapshot{Name: name, ResourceName: "vm-a"})
	if err != nil {
		t.Fatal(err)
	}

	err = mem.SnapshotLayers().Set(ctx, "vm-a", name, layers)
	if err != nil {
		t.Fatal(err)
	}
}

func snapshotLayers(t *testing.T, mem *store.InMemory) []string {
	t.Helper()

	refs, err := mem.SnapshotLayers().List(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	out := make([]string, 0, len(refs))
	for _, ref := range refs {
		out = append(out, idOf(ref.Layer))
	}

	slices.Sort(out)

	return out
}

func chainIDs(vol *crdv1alpha1.SharedVolume) []string {
	out := make([]string, 0, len(vol.Spec.Chain))
	for _, e := range vol.Spec.Chain {
		out = append(out, e.ID)
	}

	return out
}

// 8.2, after the job: a commit's result names H in every snapshot that
// named C, drops C from the chain with the volume in C's releasing at
// the new epoch, and clears spec.merge under it; the records go once
// the writer reported the new epoch and the base's growth closed.
func TestTheResultOfACommit(t *testing.T) {
	t.Parallel()

	mem := mergeStore(t)
	merge := commitAB()
	job := startedMerge(t, mem, merge)

	snapshotOf(t, mem, "s1",
		crdv1alpha1.SnapshotSharedLayer{VolumeNumber: 0, Layer: layer.ObjectName(space, "0000000b")},
		crdv1alpha1.SnapshotSharedLayer{VolumeNumber: 1, Layer: layer.ObjectName(space, "0000000c")})
	snapshotOf(t, mem, "s2", crdv1alpha1.SnapshotSharedLayer{VolumeNumber: 0, Layer: layer.ObjectName(space, "0000000d")})

	// A pass stopped after its releasing write, at an older epoch.
	_, err := mem.SharedLayers().Update(context.Background(), layer.ObjectName(space, "0000000b"),
		func(l *crdv1alpha1.SharedLayer) (bool, error) {
			l.Spec.Releasing = []crdv1alpha1.SharedLayerRelease{{Volume: "vm-a-0001", SinceEpoch: 2}}

			return true, nil
		})
	if err != nil {
		t.Fatal(err)
	}

	step(t, mem, reported(4, job, crdv1alpha1.ResourceSharedMergeDone), merge, layer.MergeRecorded)

	vol := volumeOf(t, mem)
	if !slices.Equal(chainIDs(&vol), []string{"0000000a"}) || vol.Spec.Merge != nil || vol.Spec.Attach.Epoch != 5 {
		t.Fatalf("volume %+v", vol.Spec)
	}

	if got := snapshotLayers(t, mem); !slices.Equal(got, []string{"0000000a", "0000000c", "0000000d"}) {
		t.Fatalf("snapshot layers %v", got)
	}

	want := []crdv1alpha1.SharedLayerRelease{{Volume: "vm-a-0001", SinceEpoch: 5}}
	if got := spec(t, mem, "0000000b").Releasing; !slices.Equal(got, want) {
		t.Fatalf("releasing %+v", got)
	}

	// The writer has not reported the result's epoch yet.
	step(t, mem, reported(4, job, crdv1alpha1.ResourceSharedMergeDone), merge, layer.MergeWaitingForWriter)
	step(t, mem, observed(5, 0), merge, layer.MergeClosingGrowth)
}

// 8.2: the result moves the backing of a frozen O to H.
func TestACommitsResultRebacksTheLayerAbove(t *testing.T) {
	t.Parallel()

	mem := mergeStore(t, func(v *crdv1alpha1.SharedVolume) { v.Spec.Chain = entries("0000000a", "0000000b", "0000000c") })

	above := frozen("0000000c", "0000000b")

	err := mem.SharedLayers().Create(context.Background(), &above)
	if err != nil {
		t.Fatal(err)
	}

	merge := commitAB()
	merge.Above = layer.ObjectName(space, "0000000c")
	job := startedMerge(t, mem, merge)

	step(t, mem, reported(4, job, crdv1alpha1.ResourceSharedMergeDone), merge, layer.MergeRecorded)

	if got := spec(t, mem, "0000000c").Backing; got != layer.ObjectName(space, "0000000a") {
		t.Fatalf("backing %q", got)
	}

	vol := volumeOf(t, mem)
	if !slices.Equal(chainIDs(&vol), []string{"0000000a", "0000000c"}) {
		t.Fatalf("chain %v", chainIDs(&vol))
	}
}

// 8.2: a stream's result drops H, the last layer of the chain.
func TestTheResultOfAStream(t *testing.T) {
	t.Parallel()

	mem := mergeStore(t)
	merge := &layer.Merge{
		Volume: "vm-a-0001", Node: writer, Epoch: 3, Kind: crdv1alpha1.SharedVolumeMergeStream,
		Layer: layer.ObjectName(space, "0000000b"),
	}
	job := startedMerge(t, mem, merge)

	step(t, mem, reported(4, job, crdv1alpha1.ResourceSharedMergeDone), merge, layer.MergeRecorded)

	vol := volumeOf(t, mem)
	if !slices.Equal(chainIDs(&vol), []string{"0000000a"}) || vol.Spec.Merge != nil {
		t.Fatalf("volume %+v", vol.Spec)
	}

	if got := spec(t, mem, "0000000b").Releasing; len(got) != 1 || got[0].SinceEpoch != 5 {
		t.Fatalf("releasing %+v", got)
	}

	if spec(t, mem, "0000000a").Releasing != nil {
		t.Fatal("the base marked released")
	}
}

// S25, 8.2: the chains change only on the named writer's report of Done
// for the volume's spec.merge at its current epoch.
func TestTheResultWaitsForTheWritersDone(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		reports func(job crdv1alpha1.SharedVolumeMerge) attach.Reports
	}{
		{name: "no report of the job", reports: func(crdv1alpha1.SharedVolumeMerge) attach.Reports { return observed(4, 0) }},
		{name: "running", reports: func(job crdv1alpha1.SharedVolumeMerge) attach.Reports {
			return reported(4, job, crdv1alpha1.ResourceSharedMergeRunning)
		}},
		{name: "failed", reports: func(job crdv1alpha1.SharedVolumeMerge) attach.Reports {
			return reported(4, job, crdv1alpha1.ResourceSharedMergeFailed)
		}},
		{name: "an older epoch", reports: func(job crdv1alpha1.SharedVolumeMerge) attach.Reports {
			return reported(3, job, crdv1alpha1.ResourceSharedMergeDone)
		}},
		{name: "another node", reports: func(job crdv1alpha1.SharedVolumeMerge) attach.Reports {
			reports := reported(4, job, crdv1alpha1.ResourceSharedMergeDone)
			rep := reports[writer]
			rep.Node = "n2"

			return attach.Reports{"n2": rep}
		}},
		{name: "another layer", reports: func(job crdv1alpha1.SharedVolumeMerge) attach.Reports {
			job.Layer = "0000000c"

			return reported(4, job, crdv1alpha1.ResourceSharedMergeDone)
		}},
		{name: "another into", reports: func(job crdv1alpha1.SharedVolumeMerge) attach.Reports {
			job.Into = "0000000c"

			return reported(4, job, crdv1alpha1.ResourceSharedMergeDone)
		}},
		{name: "another kind", reports: func(job crdv1alpha1.SharedVolumeMerge) attach.Reports {
			job.Kind = crdv1alpha1.SharedVolumeMergeStream

			return reported(4, job, crdv1alpha1.ResourceSharedMergeDone)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			mem := mergeStore(t)
			merge := commitAB()
			job := startedMerge(t, mem, merge)

			step(t, mem, tc.reports(job), merge, layer.MergeRunning)

			vol := volumeOf(t, mem)
			if len(vol.Spec.Chain) != 2 || vol.Spec.Merge == nil || spec(t, mem, "0000000b").Releasing != nil {
				t.Fatalf("a result without the writer's done: %+v", vol.Spec)
			}
		})
	}
}

// staleMergeVolumes answers the volume as it was before its spec.merge
// moved on: the result is not written against a merge that changed.
type staleMergeVolumes struct {
	store.SharedVolumeStore

	before crdv1alpha1.SharedVolume
}

func (s staleMergeVolumes) Get(context.Context, string) (crdv1alpha1.SharedVolume, error) {
	return *s.before.DeepCopy(), nil
}

// GetDirect is as stale: the move lands after the read.
func (s staleMergeVolumes) GetDirect(context.Context, string) (crdv1alpha1.SharedVolume, error) {
	return *s.before.DeepCopy(), nil
}

type staleMergeStore struct {
	*store.InMemory

	vols staleMergeVolumes
}

func (s staleMergeStore) SharedVolumes() store.SharedVolumeStore { return s.vols }

// The result is written only at the epoch it was planned on: a cancel,
// or any other write under the epoch, came between.
func TestTheResultIsNotWrittenOverAMovedMerge(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	mem := mergeStore(t)
	merge := commitAB()
	job := startedMerge(t, mem, merge)
	before := volumeOf(t, mem)

	bumpEpoch(t, mem, before.Spec.Merge)

	stale := staleMergeStore{InMemory: mem, vols: staleMergeVolumes{SharedVolumeStore: mem.SharedVolumes(), before: before}}

	_, err := layer.StepMerge(ctx, stale, reported(4, job, crdv1alpha1.ResourceSharedMergeDone), merge, mergeNow())
	if err == nil {
		t.Fatal("a result over a cancelled merge")
	}

	if vol := volumeOf(t, mem); len(vol.Spec.Chain) != 2 || vol.Spec.Attach.Epoch != 5 {
		t.Fatalf("volume %+v", vol.Spec)
	}
}
