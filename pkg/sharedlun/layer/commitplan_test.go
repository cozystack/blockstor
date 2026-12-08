// SPDX-License-Identifier: Apache-2.0

package layer_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
)

// errEmptyName is what the API server answers a request under an empty
// name.
var errEmptyName = errors.New("resource name may not be empty")

// deepStore holds volume vm-a-0001 over the chain of stand run Z5 after
// four days of a retention of three: seven layers, the four oldest
// hidden, the three newest named by a snapshot each. The volume is
// attached on n1 alone at epoch 3, on a space whose fence is enforced.
func deepStore(t *testing.T) *store.InMemory {
	t.Helper()

	mem := store.NewInMemory()
	ctx := context.Background()
	deepIDs := []string{"00000001", "00000002", "00000003", "00000004", "00000005", "00000006", "00000007"}

	err := mem.SharedSpaces().Create(ctx, &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: space},
		Spec:       crdv1alpha1.SharedSpaceSpec{VGName: "san_a", ReservationsEnforced: true},
	})
	if err != nil {
		t.Fatal(err)
	}

	for i, id := range deepIDs {
		backing := ""
		if i > 0 {
			backing = deepIDs[i-1]
		}

		l := frozen(id, backing)
		l.Status.PhysicalSizeKib = estimateKib

		err = mem.SharedLayers().Create(ctx, &l)
		if err != nil {
			t.Fatal(err)
		}
	}

	vol := volume("vm-a-0001", deepIDs...)
	vol.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{writer}, WriterNode: writer}

	err = mem.SharedVolumes().Create(ctx, &vol)
	if err != nil {
		t.Fatal(err)
	}

	for _, id := range deepIDs[4:] {
		snapshotOf(t, mem, "s-"+id, crdv1alpha1.SnapshotSharedLayer{Layer: name(id)})
	}

	return mem
}

// deepWorld is the planner's world as the store holds it, in a space
// with room.
func deepWorld(t *testing.T, mem *store.InMemory) *layer.World {
	t.Helper()

	ctx := context.Background()

	vols, err := mem.SharedVolumes().List(ctx)
	if err != nil {
		t.Fatal(err)
	}

	layers, err := mem.SharedLayers().List(ctx)
	if err != nil {
		t.Fatal(err)
	}

	snaps, err := mem.SnapshotLayers().List(ctx)
	if err != nil {
		t.Fatal(err)
	}

	sp, err := mem.SharedSpaces().Get(ctx, space)
	if err != nil {
		t.Fatal(err)
	}

	sp.Status.TotalCapacity, sp.Status.FreeCapacity = 1<<30, 1<<29

	return &layer.World{Volumes: vols, Layers: layers, Snaps: snaps, Spaces: map[string]*crdv1alpha1.SharedSpace{space: &sp}}
}

func deepCommit(h, c, o string) *layer.Merge {
	return &layer.Merge{
		Volume: "vm-a-0001", Node: writer, Epoch: 3, Kind: crdv1alpha1.SharedVolumeMergeCommit,
		Layer: name(h), Into: name(c), Above: name(o),
	}
}

// 8.2, stand run Z5: a hidden layer deep in a chain of seven is
// committed into by the frozen layer it backs, with the frozen layer
// above that one as O, whether C is hidden or named by a snapshot.
func TestThePlannerCommitsDeepInTheChain(t *testing.T) {
	t.Parallel()

	mem := deepStore(t)

	for _, want := range []*layer.Merge{
		deepCommit("00000001", "00000002", "00000003"),
		deepCommit("00000003", "00000004", "00000005"),
		deepCommit("00000004", "00000005", "00000006"),
	} {
		got, err := layer.PlanMerge(deepWorld(t, mem), want.Layer, mergeNow())
		if err != nil {
			t.Fatal(err)
		}

		if got == nil || *got != *want {
			t.Fatalf("plan of %s: %+v, want %+v", want.Layer, got, want)
		}
	}

	// A layer a snapshot names is not merged.
	got, err := layer.PlanMerge(deepWorld(t, mem), name("00000005"), mergeNow())
	if err != nil || got != nil {
		t.Fatalf("plan of a named layer: %+v, %v", got, err)
	}
}

// takeFirst writes the first record of m alone, as the scheduler does
// before the others: a pass of the merge controller in between sees only
// that one, from its cache or from the API server.
func takeFirst(t *testing.T, mem *store.InMemory, m *layer.Merge) {
	t.Helper()

	first := m.Records()[0]

	_, err := mem.SharedLayers().Update(context.Background(), first.Layer, func(item *crdv1alpha1.SharedLayer) (bool, error) {
		item.Spec.Merge = &crdv1alpha1.SharedLayerMerge{Volume: m.Volume, Node: m.Node, Epoch: m.Epoch, Role: first.Role}

		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// recordRoles writes m's records of the roles given, and no other.
func recordRoles(t *testing.T, mem *store.InMemory, m *layer.Merge, roles []crdv1alpha1.SharedLayerMergeRole) {
	t.Helper()

	for _, rec := range m.Records() {
		if !slices.Contains(roles, rec.Role) {
			continue
		}

		_, err := mem.SharedLayers().Update(context.Background(), rec.Layer, func(item *crdv1alpha1.SharedLayer) (bool, error) {
			item.Spec.Merge = &crdv1alpha1.SharedLayerMerge{Volume: m.Volume, Node: m.Node, Epoch: m.Epoch, Role: rec.Role}

			return true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func heldOf(t *testing.T, st store.SharedStore) (*layer.Merge, bool) {
	t.Helper()

	layers, err := st.SharedLayers().List(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	return layer.HeldMerge("vm-a-0001", layers)
}

// S25, stand run Z5: the records of a commit are taken one layer at a
// time, and a cache shows a prefix of those writes and of their release.
// The merge rebuilt from any prefix names H, C and O; one rebuilt from
// the tail of a release names only what can be told.
func TestHeldMergeNamesTheLayersOfAPrefix(t *testing.T) {
	t.Parallel()

	want := deepCommit("00000001", "00000002", "00000003")

	for _, tc := range []struct {
		name  string
		roles []crdv1alpha1.SharedLayerMergeRole
		want  layer.Merge
	}{
		{name: "the base", roles: []crdv1alpha1.SharedLayerMergeRole{crdv1alpha1.SharedLayerMergeRoleBase}, want: *want},
		{name: "the base and the top", roles: []crdv1alpha1.SharedLayerMergeRole{
			crdv1alpha1.SharedLayerMergeRoleBase, crdv1alpha1.SharedLayerMergeRoleTop,
		}, want: *want},
		{name: "the top and the layer above", roles: []crdv1alpha1.SharedLayerMergeRole{
			crdv1alpha1.SharedLayerMergeRoleTop, crdv1alpha1.SharedLayerMergeRoleAbove,
		}, want: *want},
		{name: "the layer above", roles: []crdv1alpha1.SharedLayerMergeRole{crdv1alpha1.SharedLayerMergeRoleAbove}, want: layer.Merge{
			Volume: want.Volume, Node: writer, Epoch: 3, Kind: crdv1alpha1.SharedVolumeMergeCommit, Above: want.Above,
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			mem := deepStore(t)
			recordRoles(t, mem, want, tc.roles)

			got, ok := heldOf(t, mem)
			if !ok || *got != tc.want {
				t.Fatalf("held %+v, want %+v", got, tc.want)
			}

			for _, rec := range got.Records() {
				if rec.Layer == "" {
					t.Fatalf("a record without a layer: %+v", got.Records())
				}
			}
		})
	}
}

// S25, stand run Z5: a pass that sees only the base's record takes the
// others, re-checks and, once the coordinator raised the permissions,
// writes the volume's spec.merge with H as the layer and C as into,
// rather than taking the merge for a failed one and clearing it.
func TestAHalfTakenCommitStarts(t *testing.T) {
	t.Parallel()

	mem := deepStore(t)
	want := deepCommit("00000001", "00000002", "00000003")

	takeFirst(t, mem, want)

	merge, ok := heldOf(t, mem)
	if !ok || *merge != *want {
		t.Fatalf("held %+v", merge)
	}

	step(t, mem, observed(3, 0), merge, layer.MergeRechecked)

	for _, rec := range want.Records() {
		got := recordOf(t, mem, idOf(rec.Layer))
		if !want.Holds(got, rec.Role) || !got.Rechecked {
			t.Fatalf("the record on %s: %+v", rec.Layer, got)
		}
	}

	for _, id := range []string{"00000001", "00000003"} {
		layerStatus(t, mem, id, func(s *crdv1alpha1.SharedLayerStatus) { s.Permission = crdv1alpha1.SharedLayerPermissionReadWrite })
	}

	step(t, mem, estimated(3, "00000001", estimateKib), merge, layer.MergeStarted)

	vol := volumeOf(t, mem)
	job := crdv1alpha1.SharedVolumeMerge{Kind: crdv1alpha1.SharedVolumeMergeCommit, Layer: "00000001", Into: "00000002"}

	if vol.Spec.Merge == nil || *vol.Spec.Merge != job || vol.Spec.Attach.Epoch != 4 {
		t.Fatalf("volume %+v", vol.Spec)
	}
}

// A take that finds another merge's record on a later layer undoes only
// what it wrote: the record the first taker wrote stays for its own
// flow to close (S25).
func TestACompletingTakeLeavesWhatItDidNotWrite(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	mem := deepStore(t)
	merge := deepCommit("00000001", "00000002", "00000003")

	takeFirst(t, mem, merge)

	_, err := mem.SharedLayers().Update(ctx, name("00000003"), func(item *crdv1alpha1.SharedLayer) (bool, error) {
		item.Spec.Merge = &crdv1alpha1.SharedLayerMerge{Volume: "vm-b-0001", Node: "n2", Epoch: 1, Role: crdv1alpha1.SharedLayerMergeRoleBase}

		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	err = layer.TakeRecords(ctx, mem, merge)
	if !errors.Is(err, layer.ErrMergeWaits) {
		t.Fatalf("take: %v", err)
	}

	if !merge.Holds(recordOf(t, mem, "00000001"), crdv1alpha1.SharedLayerMergeRoleBase) {
		t.Fatalf("the base's record went: %+v", recordOf(t, mem, "00000001"))
	}

	if recordOf(t, mem, "00000002") != nil {
		t.Fatalf("the top's record stays: %+v", recordOf(t, mem, "00000002"))
	}
}

// namedLayers fails every read or write of a layer under an empty name,
// as the API server does ("resource name may not be empty").
type namedLayers struct {
	store.SharedLayerStore

	t *testing.T
}

func (n namedLayers) Get(ctx context.Context, name string) (crdv1alpha1.SharedLayer, error) {
	n.t.Helper()

	if name == "" {
		n.t.Error("a layer read under an empty name")

		return crdv1alpha1.SharedLayer{}, errEmptyName
	}

	item, err := n.SharedLayerStore.Get(ctx, name)
	if err != nil {
		return item, fmt.Errorf("read %s: %w", name, err)
	}

	return item, nil
}

func (n namedLayers) Update(ctx context.Context, name string, mutate store.LayerMutation) (crdv1alpha1.SharedLayer, error) {
	n.t.Helper()

	if name == "" {
		n.t.Error("a layer written under an empty name")

		return crdv1alpha1.SharedLayer{}, errEmptyName
	}

	item, err := n.SharedLayerStore.Update(ctx, name, mutate)
	if err != nil {
		return item, fmt.Errorf("write %s: %w", name, err)
	}

	return item, nil
}

type namedStore struct {
	*store.InMemory

	layers namedLayers
}

func (n namedStore) SharedLayers() store.SharedLayerStore { return n.layers }

// S25, stand run Z5: the records left by a release that stopped after
// the base's, and those of a commit whose base is gone, are cleared
// without a read or a write under an empty name.
func TestTheTailOfAReleaseIsCleared(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		roles []crdv1alpha1.SharedLayerMergeRole
	}{
		{name: "the top and the layer above", roles: []crdv1alpha1.SharedLayerMergeRole{
			crdv1alpha1.SharedLayerMergeRoleTop, crdv1alpha1.SharedLayerMergeRoleAbove,
		}},
		{name: "the layer above", roles: []crdv1alpha1.SharedLayerMergeRole{crdv1alpha1.SharedLayerMergeRoleAbove}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			mem := deepStore(t)
			st := namedStore{InMemory: mem, layers: namedLayers{SharedLayerStore: mem.SharedLayers(), t: t}}
			recordRoles(t, mem, deepCommit("00000001", "00000002", "00000003"), tc.roles)

			ctx := context.Background()

			for range 3 {
				merge, ok := heldOf(t, st)
				if !ok {
					break
				}

				_, err := layer.StepMerge(ctx, st, observed(3, 0), merge, mergeNow())
				if err != nil {
					t.Fatal(err)
				}
			}

			if merge, ok := heldOf(t, st); ok {
				t.Fatalf("records left: %+v", merge)
			}
		})
	}
}

// writerOf is what the writer of vol reports: the volume's epoch, the
// estimate for the base of the commit m, and the volume's job done at
// once.
func writerOf(vol *crdv1alpha1.SharedVolume, m *layer.Merge) attach.Reports {
	reports := observed(vol.Spec.Attach.Epoch, 0)
	rep := reports[writer]
	rep.Shared.Layers = []crdv1alpha1.ResourceSharedLayerStatus{{ID: idOf(m.Layer), RequestedPhysicalSizeKib: estimateKib}}

	if job := vol.Spec.Merge; job != nil {
		rep.Shared.Merge = &crdv1alpha1.ResourceSharedMerge{
			Kind: job.Kind, Layer: job.Layer, Into: job.Into, State: crdv1alpha1.ResourceSharedMergeDone,
		}
	}

	reports[writer] = rep

	return reports
}

// coordinate does the coordinator's part of a merge: rw on a rechecked
// base and layer above, r once their records go, and the base's growth
// closed when asked (S5, S25).
func coordinate(t *testing.T, mem *store.InMemory) {
	t.Helper()

	layers, err := mem.SharedLayers().List(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	for _, item := range layers {
		rec := item.Spec.Merge
		perm := crdv1alpha1.SharedLayerPermissionRead

		if rec != nil && rec.Rechecked && (rec.Role == crdv1alpha1.SharedLayerMergeRoleAbove ||
			rec.Role == crdv1alpha1.SharedLayerMergeRoleBase && !rec.CloseGrowth) {
			perm = crdv1alpha1.SharedLayerPermissionReadWrite
		}

		layerStatus(t, mem, item.Spec.ID, func(s *crdv1alpha1.SharedLayerStatus) {
			s.Permission = perm

			if rec != nil && rec.CloseGrowth {
				s.GrowthClosedEpoch = rec.Epoch
			}
		})
	}
}

// removeDropped removes a layer the volume's chain dropped once no
// record stands on it: its releasing drained (7.2) and S22 removed it.
func removeDropped(t *testing.T, mem *store.InMemory) {
	t.Helper()

	ctx := context.Background()
	vol := volumeOf(t, mem)

	layers, err := mem.SharedLayers().List(ctx)
	if err != nil {
		t.Fatal(err)
	}

	for _, item := range layers {
		listed := slices.ContainsFunc(vol.Spec.Chain, func(e crdv1alpha1.SharedChainEntry) bool { return e.Layer == item.Name })
		if listed || len(item.Spec.Releasing) == 0 || item.Spec.Merge != nil {
			continue
		}

		err = mem.SharedLayers().Delete(ctx, item.Name)
		if err != nil {
			t.Fatal(err)
		}
	}
}

// schedule plans the merge of the first hidden layer of the chain that
// has one, and takes its first record alone: the merge controller's pass
// completes the rest.
func schedule(t *testing.T, mem *store.InMemory) bool {
	t.Helper()

	w := deepWorld(t, mem)

	for _, entry := range volumeOf(t, mem).Spec.Chain {
		m, err := layer.PlanMerge(w, entry.Layer, mergeNow())
		if err != nil && !errors.Is(err, layer.ErrMergeWaits) {
			t.Fatal(err)
		}

		if m != nil {
			takeFirst(t, mem, m)

			return true
		}
	}

	return false
}

// Stand run Z5: a chain of seven with four hidden layers converges, one
// commit after another driven only by the scheduler and the merge flow,
// to the three layers the snapshots name.
func TestARetentionChainConverges(t *testing.T) {
	t.Parallel()

	mem := deepStore(t)
	commits := 0

	for range 200 {
		coordinate(t, mem)
		removeDropped(t, mem)

		merge, ok := heldOf(t, mem)
		if !ok {
			if !schedule(t, mem) {
				break
			}

			commits++

			continue
		}

		vol := volumeOf(t, mem)

		state, err := layer.StepMerge(context.Background(), mem, writerOf(&vol, merge), merge, mergeNow())
		if err != nil {
			t.Fatal(err)
		}

		if state.Waits != nil {
			t.Fatalf("the commit %+v waits: %v", merge, state.Waits)
		}
	}

	vol := volumeOf(t, mem)
	if got := chainIDs(&vol); !slices.Equal(got, []string{"00000001", "00000006", "00000007"}) {
		t.Fatalf("chain %v after %d commits", got, commits)
	}

	if commits != 4 {
		t.Fatalf("%d commits", commits)
	}

	if got := snapshotLayers(t, mem); !slices.Equal(got, []string{"00000001", "00000006", "00000007"}) {
		t.Fatalf("snapshots name %v", got)
	}

	layers, err := mem.SharedLayers().List(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if len(layers) != 3 {
		t.Fatalf("%d layers left", len(layers))
	}
}
