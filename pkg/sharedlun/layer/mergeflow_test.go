// SPDX-License-Identifier: Apache-2.0

package layer_test

import (
	"context"
	"errors"
	"testing"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
)

// mergeNow is the time the flow's steps compare the holds with.
func mergeNow() time.Time { return time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC) }

// observed is the writer's report at epoch, released at released.
// estimateKib is what the writer of observed() asks for the base of a
// commit of B into A before the job (8.2).
const estimateKib = 4096

func observed(epoch, released int64) attach.Reports {
	return attach.Reports{writer: {
		Node: writer, Online: true, Present: true, NodeExists: true,
		Shared: &crdv1alpha1.ResourceSharedStatus{
			ObservedEpoch: epoch, ReleasedEpoch: released,
			Layers: []crdv1alpha1.ResourceSharedLayerStatus{{ID: "0000000a", RequestedPhysicalSizeKib: estimateKib}},
		},
	}}
}

func step(t *testing.T, mem *store.InMemory, reports attach.Reports, m *layer.Merge, want layer.MergeStep) layer.MergeState {
	t.Helper()

	state, err := layer.StepMerge(context.Background(), mem, reports, m, mergeNow())
	if err != nil {
		t.Fatalf("step to %s: %v", want, err)
	}

	if state.Step != want {
		t.Fatalf("step %s, want %s (waits: %v)", state.Step, want, state.Waits)
	}

	return state
}

func layerStatus(t *testing.T, mem *store.InMemory, id string, mutate func(*crdv1alpha1.SharedLayerStatus)) {
	t.Helper()

	err := mem.SharedLayers().PatchStatus(context.Background(), layer.ObjectName(space, id), mutate)
	if err != nil {
		t.Fatal(err)
	}
}

func volumeOf(t *testing.T, mem *store.InMemory) crdv1alpha1.SharedVolume {
	t.Helper()

	vol, err := mem.SharedVolumes().Get(context.Background(), "vm-a-0001")
	if err != nil {
		t.Fatal(err)
	}

	return vol
}

func takeCommit(t *testing.T, mem *store.InMemory) *layer.Merge {
	t.Helper()

	err := layer.TakeRecords(context.Background(), mem, commitAB())
	if err != nil {
		t.Fatal(err)
	}

	layers, err := mem.SharedLayers().List(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	held, ok := layer.HeldMerge("vm-a-0001", layers)
	if !ok || *held != *commitAB() {
		t.Fatalf("held %+v", held)
	}

	return held
}

// S25: take, re-check, rechecked, the coordinator's permissions, the
// volume's spec.merge at epoch +1; then a cancel, the writer's report at
// the cancel's epoch, the growth's close and the clear, each one step.
func TestTheFlowOfACommit(t *testing.T) {
	t.Parallel()

	mem := mergeStore(t)
	merge := takeCommit(t, mem)

	step(t, mem, observed(3, 0), merge, layer.MergeRechecked)

	if !recordOf(t, mem, "0000000a").Rechecked || !recordOf(t, mem, "0000000b").Rechecked {
		t.Fatalf("records %+v %+v", recordOf(t, mem, "0000000a"), recordOf(t, mem, "0000000b"))
	}

	step(t, mem, observed(3, 0), merge, layer.MergeWaitingForPermissions)

	if volumeOf(t, mem).Spec.Merge != nil {
		t.Fatal("a merge before the permissions")
	}

	layerStatus(t, mem, "0000000a", func(s *crdv1alpha1.SharedLayerStatus) { s.Permission = crdv1alpha1.SharedLayerPermissionReadWrite })
	step(t, mem, observed(3, 0), merge, layer.MergeStarted)

	vol := volumeOf(t, mem)
	want := crdv1alpha1.SharedVolumeMerge{Kind: crdv1alpha1.SharedVolumeMergeCommit, Layer: "0000000a", Into: "0000000b"}

	if vol.Spec.Merge == nil || *vol.Spec.Merge != want || vol.Spec.Attach.Epoch != 4 {
		t.Fatalf("volume %+v", vol.Spec)
	}

	step(t, mem, observed(4, 0), merge, layer.MergeRunning)

	err := layer.CancelMerge(context.Background(), mem, "vm-a-0001")
	if err != nil {
		t.Fatal(err)
	}

	if vol = volumeOf(t, mem); vol.Spec.Merge != nil || vol.Spec.Attach.Epoch != 5 {
		t.Fatalf("cancelled %+v", vol.Spec)
	}

	// The writer has not seen the cancel: the job may still run.
	step(t, mem, observed(4, 0), merge, layer.MergeWaitingForWriter)

	if recordOf(t, mem, "0000000a").CloseGrowth {
		t.Fatal("growth closed before the writer's report")
	}

	step(t, mem, observed(5, 0), merge, layer.MergeClosingGrowth)

	if !recordOf(t, mem, "0000000a").CloseGrowth || recordOf(t, mem, "0000000b").CloseGrowth {
		t.Fatalf("records %+v %+v", recordOf(t, mem, "0000000a"), recordOf(t, mem, "0000000b"))
	}

	// Once asked, the close goes on whatever the writer reports.
	step(t, mem, observed(4, 0), merge, layer.MergeClosingGrowth)

	layerStatus(t, mem, "0000000a", func(s *crdv1alpha1.SharedLayerStatus) { s.GrowthClosedEpoch = 2 })
	step(t, mem, observed(5, 0), merge, layer.MergeClosingGrowth)

	layerStatus(t, mem, "0000000a", func(s *crdv1alpha1.SharedLayerStatus) { s.GrowthClosedEpoch = 3 })
	step(t, mem, observed(5, 0), merge, layer.MergeCleared)

	if recordOf(t, mem, "0000000a") != nil || recordOf(t, mem, "0000000b") != nil {
		t.Fatal("records left")
	}
}

// S25: a failed re-check closes the records with the reason: a stream's
// at once, a commit's after the base's growth closed. No spec.merge is
// written.
func TestAFailedRecheckClosesTheRecords(t *testing.T) {
	t.Parallel()

	t.Run("stream", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		mem := mergeStore(t)
		// A is not the layer under the top.
		stream := &layer.Merge{
			Volume: "vm-a-0001", Node: writer, Epoch: 3, Kind: crdv1alpha1.SharedVolumeMergeStream,
			Layer: layer.ObjectName(space, "0000000a"),
		}

		err := layer.TakeRecords(ctx, mem, stream)
		if err != nil {
			t.Fatal(err)
		}

		state := step(t, mem, observed(3, 0), stream, layer.MergeCleared)
		if !errors.Is(state.Waits, layer.ErrMergeWaits) || recordOf(t, mem, "0000000a") != nil {
			t.Fatalf("waits %v, record %+v", state.Waits, recordOf(t, mem, "0000000a"))
		}
	})

	t.Run("commit", func(t *testing.T) {
		t.Parallel()

		mem := mergeStore(t, func(v *crdv1alpha1.SharedVolume) { v.Spec.Attach.Nodes = []string{writer, "n2"} })
		merge := takeCommit(t, mem)

		state := step(t, mem, observed(3, 0), merge, layer.MergeClosingGrowth)
		if !errors.Is(state.Waits, layer.ErrMergeWaits) || !recordOf(t, mem, "0000000a").CloseGrowth ||
			recordOf(t, mem, "0000000a").Rechecked {
			t.Fatalf("waits %v, record %+v", state.Waits, recordOf(t, mem, "0000000a"))
		}

		layerStatus(t, mem, "0000000a", func(s *crdv1alpha1.SharedLayerStatus) { s.GrowthClosedEpoch = 3 })
		step(t, mem, observed(3, 0), merge, layer.MergeCleared)

		if recordOf(t, mem, "0000000a") != nil || recordOf(t, mem, "0000000b") != nil || volumeOf(t, mem).Spec.Merge != nil {
			t.Fatal("records or a merge left")
		}
	})
}

// S25: a writer that released the volume or was fenced runs no job: its
// spec.merge is cleared, and its records go without a report at the new
// epoch.
func TestAWriterThatLetGoCancelsItsMerge(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		reports attach.Reports
		fenced  bool
	}{
		{name: "released", reports: observed(5, 5)},
		{name: "released at the records' epoch", reports: observed(3, 3)},
		{name: "fenced", reports: observed(4, 0), fenced: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			mem := mergeStore(t)
			merge := takeCommit(t, mem)

			step(t, mem, observed(3, 0), merge, layer.MergeRechecked)
			layerStatus(t, mem, "0000000a", func(s *crdv1alpha1.SharedLayerStatus) { s.Permission = crdv1alpha1.SharedLayerPermissionReadWrite })
			step(t, mem, observed(3, 0), merge, layer.MergeStarted)

			// The writer leaves the volume's nodes: fenced, or released.
			_, err := mem.SharedVolumes().UpdateChain(context.Background(), "vm-a-0001",
				func(fresh *crdv1alpha1.SharedVolume) (store.ChainWrite, bool, error) {
					next := store.ChainOf(fresh)
					next.Attach = crdv1alpha1.SharedVolumeAttach{
						Epoch: 5, Releasing: []crdv1alpha1.SharedVolumeRelease{{Node: writer, SinceEpoch: 5}},
					}

					if tc.fenced {
						next.Attach.Releasing = nil
						next.Attach.Fenced = []crdv1alpha1.SharedVolumeFence{{Node: writer, Epoch: 5}}
					}

					return next, true, nil
				})
			if err != nil {
				t.Fatal(err)
			}

			step(t, mem, tc.reports, merge, layer.MergeCancelled)

			if volumeOf(t, mem).Spec.Merge != nil {
				t.Fatal("merge left")
			}

			step(t, mem, tc.reports, merge, layer.MergeClosingGrowth)
		})
	}
}

// Review r1 M7: a writer that released the volume and was granted it
// again is not gone: a release the volume's nodes or an image opened
// since outdated keeps the merge running, and the clear after a cancel
// waits for the writer's report.
func TestAWriterGrantedAgainIsNotGone(t *testing.T) {
	t.Parallel()

	opened := func(epoch int64) *int64 { return &epoch }

	for _, tc := range []struct {
		name    string
		reports attach.Reports
		attach  crdv1alpha1.SharedVolumeAttach
	}{
		{
			name: "in the nodes, no report since", reports: observed(4, 4),
			attach: crdv1alpha1.SharedVolumeAttach{Epoch: 5, Nodes: []string{writer}, WriterNode: writer},
		},
		{
			name: "an image opened since", reports: func() attach.Reports {
				reports := observed(5, 4)
				reports[writer].Shared.ImageOpenEpoch = opened(5)

				return reports
			}(),
			attach: crdv1alpha1.SharedVolumeAttach{
				Epoch: 5, Releasing: []crdv1alpha1.SharedVolumeRelease{{Node: writer, SinceEpoch: 5}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			mem := mergeStore(t)
			merge := takeCommit(t, mem)

			step(t, mem, observed(3, 0), merge, layer.MergeRechecked)
			layerStatus(t, mem, "0000000a", func(s *crdv1alpha1.SharedLayerStatus) { s.Permission = crdv1alpha1.SharedLayerPermissionReadWrite })
			step(t, mem, observed(3, 0), merge, layer.MergeStarted)

			_, err := mem.SharedVolumes().UpdateChain(context.Background(), "vm-a-0001",
				func(fresh *crdv1alpha1.SharedVolume) (store.ChainWrite, bool, error) {
					next := store.ChainOf(fresh)
					next.Attach = tc.attach

					return next, true, nil
				})
			if err != nil {
				t.Fatal(err)
			}

			step(t, mem, tc.reports, merge, layer.MergeRunning)

			// A cancel for another reason: the clear waits for the
			// writer's report of the cancel's epoch.
			err = layer.CancelMerge(context.Background(), mem, "vm-a-0001")
			if err != nil {
				t.Fatal(err)
			}

			step(t, mem, tc.reports, merge, layer.MergeWaitingForWriter)
		})
	}
}

// S25: a writer at an epoch before the records' that released then, and
// a writer that reports the running job, keep the merge running.
func TestARunningMergeStays(t *testing.T) {
	t.Parallel()

	mem := mergeStore(t)
	merge := takeCommit(t, mem)

	step(t, mem, observed(3, 0), merge, layer.MergeRechecked)
	layerStatus(t, mem, "0000000a", func(s *crdv1alpha1.SharedLayerStatus) { s.Permission = crdv1alpha1.SharedLayerPermissionReadWrite })
	step(t, mem, observed(3, 0), merge, layer.MergeStarted)

	step(t, mem, observed(4, 2), merge, layer.MergeRunning)
	step(t, mem, attach.Reports{}, merge, layer.MergeRunning)
}

// S25: records whose epoch the volume left before any spec.merge was
// written (a snapshot's switch) are not started; they go once the writer
// reported the new epoch.
func TestRecordsOfAnOlderEpochAreNotStarted(t *testing.T) {
	t.Parallel()

	mem := mergeStore(t)
	merge := takeCommit(t, mem)

	step(t, mem, observed(3, 0), merge, layer.MergeRechecked)
	layerStatus(t, mem, "0000000a", func(s *crdv1alpha1.SharedLayerStatus) { s.Permission = crdv1alpha1.SharedLayerPermissionReadWrite })

	_, err := mem.SharedVolumes().UpdateChain(context.Background(), "vm-a-0001",
		func(fresh *crdv1alpha1.SharedVolume) (store.ChainWrite, bool, error) {
			next := store.ChainOf(fresh)
			next.Attach = *fresh.Spec.Attach.DeepCopy()
			next.Attach.Epoch++

			return next, true, nil
		})
	if err != nil {
		t.Fatal(err)
	}

	step(t, mem, observed(3, 0), merge, layer.MergeWaitingForWriter)
	step(t, mem, observed(4, 0), merge, layer.MergeClosingGrowth)

	if volumeOf(t, mem).Spec.Merge != nil {
		t.Fatal("started at an older epoch")
	}
}

// S25: the records of a volume that is gone are closed.
func TestTheRecordsOfAGoneVolumeAreClosed(t *testing.T) {
	t.Parallel()

	mem := mergeStore(t)
	merge := takeCommit(t, mem)

	err := mem.SharedVolumes().Delete(context.Background(), "vm-a-0001")
	if err != nil {
		t.Fatal(err)
	}

	step(t, mem, attach.Reports{}, merge, layer.MergeClosingGrowth)

	layerStatus(t, mem, "0000000a", func(s *crdv1alpha1.SharedLayerStatus) { s.GrowthClosedEpoch = 3 })
	step(t, mem, attach.Reports{}, merge, layer.MergeCleared)
}

// S25: a stream is started into the volume's top without waiting for a
// permission, and needs no growth close.
func TestTheFlowOfAStream(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	mem := mergeStore(t)
	stream := &layer.Merge{
		Volume: "vm-a-0001", Node: writer, Epoch: 3, Kind: crdv1alpha1.SharedVolumeMergeStream,
		Layer: layer.ObjectName(space, "0000000b"),
	}

	update(t, mem, "0000000a", func(l *crdv1alpha1.SharedLayer) {})

	err := layer.TakeRecords(ctx, mem, stream)
	if err != nil {
		t.Fatal(err)
	}

	layers, err := mem.SharedLayers().List(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if held, ok := layer.HeldMerge("vm-a-0001", layers); !ok || *held != *stream {
		t.Fatalf("held %+v", held)
	}

	step(t, mem, observed(3, 0), stream, layer.MergeRechecked)
	step(t, mem, observed(3, 0), stream, layer.MergeStarted)

	want := crdv1alpha1.SharedVolumeMerge{Kind: crdv1alpha1.SharedVolumeMergeStream, Layer: "0000000b", Into: "ffff0001"}
	if got := volumeOf(t, mem).Spec.Merge; got == nil || *got != want {
		t.Fatalf("merge %+v", got)
	}

	err = layer.CancelMerge(ctx, mem, "vm-a-0001")
	if err != nil {
		t.Fatal(err)
	}

	step(t, mem, observed(5, 0), stream, layer.MergeCleared)
}

// S25: HeldMerge takes the oldest merge of the volume first and ignores
// other volumes' records.
func TestHeldMergeTakesTheOldestFirst(t *testing.T) {
	t.Parallel()

	rec := func(volume string, epoch int64, role crdv1alpha1.SharedLayerMergeRole) *crdv1alpha1.SharedLayerMerge {
		return &crdv1alpha1.SharedLayerMerge{Volume: volume, Node: writer, Epoch: epoch, Role: role}
	}

	a, b, c := frozen("0000000a", ""), frozen("0000000b", "0000000a"), frozen("0000000c", "0000000b")
	d := frozen("0000000d", "0000000c")
	a.Spec.Merge = rec("vm-a-0001", 7, crdv1alpha1.SharedLayerMergeRoleTop)
	b.Spec.Merge = rec("vm-a-0001", 5, crdv1alpha1.SharedLayerMergeRoleStreamed)
	c.Spec.Merge = rec("vm-b-0001", 1, crdv1alpha1.SharedLayerMergeRoleAbove)
	d.Spec.Merge = rec("vm-a-0001", 5, crdv1alpha1.SharedLayerMergeRoleAbove)
	d.Spec.Merge.Node = "n2"
	all := []crdv1alpha1.SharedLayer{a, b, c, d}

	held, ok := layer.HeldMerge("vm-a-0001", all)
	want := layer.Merge{Volume: "vm-a-0001", Node: writer, Epoch: 5, Kind: crdv1alpha1.SharedVolumeMergeStream, Layer: b.Name}

	if !ok || *held != want {
		t.Fatalf("held %+v", held)
	}

	if _, ok := layer.HeldMerge("vm-c-0001", all); ok {
		t.Fatal("a merge of a volume without records")
	}

	held, _ = layer.HeldMerge("vm-b-0001", all)
	if held.Above != c.Name || held.Kind != crdv1alpha1.SharedVolumeMergeCommit {
		t.Fatalf("held %+v", held)
	}
}

// S25: a hold is set on every touched layer and is never shortened.
func TestAHoldIsNeverShortened(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	mem := mergeStore(t)
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)

	err := layer.HoldMerge(ctx, mem, commitAB(), layer.MergeHoldHolderPending, now.Add(layer.MergeHoldFor))
	if err != nil {
		t.Fatal(err)
	}

	err = layer.HoldMerge(ctx, mem, commitAB(), layer.MergeHoldHolderPending, now)
	if err != nil {
		t.Fatal(err)
	}

	for _, id := range []string{"0000000a", "0000000b"} {
		hold := spec(t, mem, id).MergeHold
		if hold == nil || hold.Reason != layer.MergeHoldHolderPending || !hold.Until.Time.Equal(now.Add(10*time.Minute)) {
			t.Fatalf("hold on %s: %+v", id, hold)
		}
	}
}

// staleVolumes serves the reads from a copy taken earlier: a write that
// lands after the read and before the step's own write.
type staleVolumes struct {
	store.SharedVolumeStore

	seen crdv1alpha1.SharedVolume
}

func (s *staleVolumes) Get(context.Context, string) (crdv1alpha1.SharedVolume, error) {
	return s.seen, nil
}

func (s *staleVolumes) GetDirect(context.Context, string) (crdv1alpha1.SharedVolume, error) {
	return s.seen, nil
}

type staleStore struct {
	store.SharedStore

	vols *staleVolumes
}

func (s *staleStore) SharedVolumes() store.SharedVolumeStore { return s.vols }

func bumpEpoch(t *testing.T, mem *store.InMemory, merge *crdv1alpha1.SharedVolumeMerge) {
	t.Helper()

	_, err := mem.SharedVolumes().UpdateChain(context.Background(), "vm-a-0001",
		func(fresh *crdv1alpha1.SharedVolume) (store.ChainWrite, bool, error) {
			next := store.ChainOf(fresh)
			next.Merge = merge
			next.Attach = *fresh.Spec.Attach.DeepCopy()
			next.Attach.Epoch++

			return next, true, nil
		})
	if err != nil {
		t.Fatal(err)
	}
}

// S25: the volume's spec.merge is written only at the records' epoch on
// a fresh read in its own write, whatever the step read before it.
func TestAStartChecksTheFreshVolume(t *testing.T) {
	t.Parallel()

	mem := mergeStore(t)
	merge := takeCommit(t, mem)

	step(t, mem, observed(3, 0), merge, layer.MergeRechecked)
	layerStatus(t, mem, "0000000a", func(s *crdv1alpha1.SharedLayerStatus) { s.Permission = crdv1alpha1.SharedLayerPermissionReadWrite })

	stale := &staleStore{SharedStore: mem, vols: &staleVolumes{SharedVolumeStore: mem.SharedVolumes(), seen: volumeOf(t, mem)}}
	bumpEpoch(t, mem, nil)

	_, err := layer.StepMerge(context.Background(), stale, observed(3, 0), merge, mergeNow())
	if !errors.Is(err, layer.ErrMergeWaits) || volumeOf(t, mem).Spec.Merge != nil {
		t.Fatalf("start on a stale read: %v, merge %+v", err, volumeOf(t, mem).Spec.Merge)
	}
}

// S25: records left by a merge the volume no longer runs wait while the
// volume's spec.merge asks for another job, whatever epoch the writer
// reports.
func TestRecordsWaitWhileAnotherMergeRuns(t *testing.T) {
	t.Parallel()

	mem := mergeStore(t)
	merge := takeCommit(t, mem)

	bumpEpoch(t, mem, &crdv1alpha1.SharedVolumeMerge{Kind: crdv1alpha1.SharedVolumeMergeStream, Layer: "0000000b", Into: "ffff0001"})
	step(t, mem, observed(4, 0), merge, layer.MergeWaitingForWriter)
}

// S25: a cancel of a volume without a merge writes nothing.
func TestACancelWithoutAMergeKeepsTheEpoch(t *testing.T) {
	t.Parallel()

	mem := mergeStore(t)

	err := layer.CancelMerge(context.Background(), mem, "vm-a-0001")
	if err != nil {
		t.Fatal(err)
	}

	if vol := volumeOf(t, mem); vol.Spec.Attach.Epoch != 3 {
		t.Fatalf("epoch %d", vol.Spec.Attach.Epoch)
	}

	err = layer.CancelMerge(context.Background(), mem, "vm-gone")
	if err != nil {
		t.Fatalf("a gone volume: %v", err)
	}
}

// S25: a hold that has not expired closes records taken before it, and
// an expired one keeps nothing off.
func TestAHoldClosesRecordsThatHaveNotStarted(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		until time.Time
		want  layer.MergeStep
	}{
		{name: "held", until: mergeNow().Add(time.Minute), want: layer.MergeClosingGrowth},
		{name: "expired", until: mergeNow(), want: layer.MergeRechecked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			mem := mergeStore(t)
			merge := takeCommit(t, mem)

			err := layer.HoldMerge(context.Background(), mem, merge, layer.MergeHoldHolderPending, tc.until)
			if err != nil {
				t.Fatal(err)
			}

			state := step(t, mem, observed(3, 0), merge, tc.want)
			if held := tc.want == layer.MergeClosingGrowth; held != errors.Is(state.Waits, layer.ErrMergeWaits) {
				t.Fatalf("waits %v", state.Waits)
			}
		})
	}
}

// S25: a restore cancels the merges of other volumes that hold its
// chain, never one of the volume it restores into.
func TestCancelForHolderSparesTheHoldersOwnMerge(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	mem := mergeStore(t)
	merge := takeCommit(t, mem)

	step(t, mem, observed(3, 0), merge, layer.MergeRechecked)
	layerStatus(t, mem, "0000000a", func(s *crdv1alpha1.SharedLayerStatus) { s.Permission = crdv1alpha1.SharedLayerPermissionReadWrite })
	step(t, mem, observed(3, 0), merge, layer.MergeStarted)

	chain := volumeOf(t, mem).Spec.Chain
	until := mergeNow().Add(layer.MergeHoldFor)

	err := layer.CancelForHolder(ctx, mem, chain, "vm-a-0001", until)
	if err != nil {
		t.Fatal(err)
	}

	if volumeOf(t, mem).Spec.Merge == nil || spec(t, mem, "0000000a").MergeHold != nil {
		t.Fatal("the holder's own merge was cancelled")
	}

	err = layer.CancelForHolder(ctx, mem, chain, "vm-b-0001", until)
	if err != nil {
		t.Fatal(err)
	}

	if volumeOf(t, mem).Spec.Merge != nil || spec(t, mem, "0000000b").MergeHold == nil {
		t.Fatal("another volume's restore did not cancel the merge")
	}

	held, err := layer.CancelFor(ctx, mem, "vm-a-0001", layer.MergeHoldTakePending, mergeNow())
	if err != nil || !held {
		t.Fatalf("records left: %v, %v", held, err)
	}
}

// S25, review r1 minor 6: records a lagging cache does not show yet still
// stand; the cancel answers on a direct read.
func TestCancelForSeesRecordsTheCacheMisses(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	mem := mergeStore(t)
	mem.LagSharedReads()

	err := layer.TakeRecords(ctx, mem, commitAB())
	if err != nil {
		t.Fatal(err)
	}

	held, err := layer.CancelFor(ctx, mem, "vm-a-0001", layer.MergeHoldTakePending, mergeNow())
	if err != nil || !held {
		t.Fatalf("records the cache misses: %v, %v", held, err)
	}
}

// Review r1 minor 4: a merge whose spec.merge a lagging cache has not
// seen yet is running, not one to start again or to clear.
func TestAStartedMergeIsRunningUnderALaggingCache(t *testing.T) {
	t.Parallel()

	mem := mergeStore(t)
	merge := takeCommit(t, mem)

	step(t, mem, observed(3, 0), merge, layer.MergeRechecked)
	layerStatus(t, mem, "0000000a", func(s *crdv1alpha1.SharedLayerStatus) { s.Permission = crdv1alpha1.SharedLayerPermissionReadWrite })

	mem.LagSharedReads()

	step(t, mem, observed(3, 0), merge, layer.MergeStarted)
	step(t, mem, observed(4, 0), merge, layer.MergeRunning)
}
