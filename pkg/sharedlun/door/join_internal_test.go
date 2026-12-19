// SPDX-License-Identifier: Apache-2.0

package door

import (
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/store"
)

// joinStore holds pvc-1-00000, a Ready qcow2 volume over layer B written
// on n1 alone at epoch 3 with a stream of B into its top, and B's record
// of that stream when recorded is set.
func joinStore(t *testing.T, recorded bool) *store.InMemory {
	t.Helper()

	st := store.NewInMemory()
	item := &crdv1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a.0000000b"},
		Spec:       crdv1alpha1.SharedLayerSpec{SharedSpaceID: "san-a", ID: "0000000b", LVName: "bsl_0000000b", VirtualSizeKib: 1},
	}

	if recorded {
		item.Spec.Merge = &crdv1alpha1.SharedLayerMerge{
			Volume: "pvc-1-00000", Node: "n1", Epoch: 3, Role: crdv1alpha1.SharedLayerMergeRoleStreamed,
		}
	}

	if err := st.SharedLayers().Create(t.Context(), item); err != nil {
		t.Fatal(err)
	}

	vol := &crdv1alpha1.SharedVolume{ObjectMeta: metav1.ObjectMeta{Name: "pvc-1-00000"}}
	vol.Spec = crdv1alpha1.SharedVolumeSpec{
		SharedSpaceID: "san-a", ResourceDefinition: "pvc-1", Format: crdv1alpha1.SharedVolumeFormatQcow2,
		VirtualSizeKib: 1 << 20, PhysicalSizeKib: 4096,
		Attach: crdv1alpha1.SharedVolumeAttach{Epoch: 4, Nodes: []string{"n1"}, WriterNode: "n1"},
		Top:    &crdv1alpha1.SharedVolumeTop{ID: "0000000c", LVName: "bsl_0000000c", PhysicalSizeKib: 4096},
		Chain:  []crdv1alpha1.SharedChainEntry{{Layer: item.Name, ID: "0000000b", LVName: "bsl_0000000b"}},
		Merge:  &crdv1alpha1.SharedVolumeMerge{Kind: crdv1alpha1.SharedVolumeMergeStream, Layer: "0000000b", Into: "0000000c"},
	}

	if err := st.SharedVolumes().Create(t.Context(), vol); err != nil {
		t.Fatal(err)
	}

	err := st.SharedVolumes().PatchStatus(t.Context(), vol.Name, func(s *crdv1alpha1.SharedVolumeStatus) {
		s.Phase = crdv1alpha1.SharedVolumePhaseReady
	})
	if err != nil {
		t.Fatal(err)
	}

	return st
}

func joinVolume(t *testing.T, st *store.InMemory) crdv1alpha1.SharedVolume {
	t.Helper()

	vol, err := st.SharedVolumes().Get(t.Context(), "pvc-1-00000")
	if err != nil {
		t.Fatal(err)
	}

	return vol
}

func joinOpts() attach.Options { return attach.Options{DualPrimary: true, SecondConsumerQcow2: true} }

// S25, join without a refusal: a join that would leave two nodes cancels
// the volume's merge and waits for its records, bounded; it goes on as
// soon as none stand.
func TestAJoinCancelsTheMergeFirst(t *testing.T) {
	t.Parallel()

	reports := attach.Reports{"n1": {Node: "n1", Online: true, Present: true, NodeExists: true, InUse: true}}

	st := joinStore(t, true)
	vol := joinVolume(t, st)

	err := cancelForJoin(t.Context(), st, &vol, "n2", reports, joinOpts(), time.Now().Add(300*time.Millisecond))
	if !errors.Is(err, attach.ErrNotReady) {
		t.Fatalf("join while the records stand: %v", err)
	}

	if got := joinVolume(t, st); got.Spec.Merge != nil || got.Spec.Attach.Epoch != 5 {
		t.Fatalf("the merge was not cancelled: %+v", got.Spec)
	}

	// Review r2 N2: the records of a merge not started yet go by the
	// hold, rather than wait for a start.
	item, err := st.SharedLayers().Get(t.Context(), "san-a.0000000b")
	if hold := item.Spec.MergeHold; err != nil || hold == nil || hold.Reason != "JoinPending" || !hold.Until.After(time.Now()) {
		t.Fatalf("no hold on the merge's layer: %+v, %v", item.Spec.MergeHold, err)
	}

	st = joinStore(t, false)
	vol = joinVolume(t, st)

	err = cancelForJoin(t.Context(), st, &vol, "n2", reports, joinOpts(), time.Now())
	if err != nil {
		t.Fatalf("join without records: %v", err)
	}

	if joinVolume(t, st).Spec.Merge != nil {
		t.Fatal("the merge was not cancelled")
	}
}

// A call that would not leave two nodes, or that the gate refuses,
// cancels nothing.
func TestOnlyAJoinCancelsAMerge(t *testing.T) {
	t.Parallel()

	st := joinStore(t, true)
	vol := joinVolume(t, st)
	reports := attach.Reports{"n1": {Node: "n1", Online: true, Present: true, NodeExists: true, InUse: true}}

	for name, call := range map[string]struct {
		node string
		opts attach.Options
	}{
		"the writer again":    {node: "n1", opts: joinOpts()},
		"no second consumer":  {node: "n2"},
		"refused by the gate": {node: "n2", opts: attach.Options{DualPrimary: true}},
	} {
		err := cancelForJoin(t.Context(), st, &vol, call.node, reports, call.opts, time.Now())
		if err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}

	if joinVolume(t, st).Spec.Merge == nil {
		t.Fatal("a merge was cancelled for no join")
	}

	// A first attach leaves one node.
	vol.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 4}

	err := cancelForJoin(t.Context(), st, &vol, "n2", attach.Reports{}, joinOpts(), time.Now())
	if err != nil || joinVolume(t, st).Spec.Merge == nil {
		t.Fatalf("a first attach cancelled the merge: %v", err)
	}
}

// S5, review r1 MINOR 3: a join cancels the merge first and checks the
// chain after, so a layer the merge left writable refuses the grant
// until the coordinator lowers it, and that refusal does not hold the
// cancel back.
func TestAJoinChecksTheChainAfterTheCancel(t *testing.T) {
	t.Parallel()

	reports := attach.Reports{"n1": {Node: "n1", Online: true, Present: true, NodeExists: true, InUse: true}}

	st := joinStore(t, false)

	permit := func(permission crdv1alpha1.SharedLayerPermission) {
		err := st.SharedLayers().PatchStatus(t.Context(), "san-a.0000000b", func(s *crdv1alpha1.SharedLayerStatus) {
			s.Permission = permission
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	permit(crdv1alpha1.SharedLayerPermissionReadWrite)

	vol := joinVolume(t, st)

	err := beforeGrant(t.Context(), st, &vol, "n2", reports, joinOpts(), time.Now())
	if !errors.Is(err, attach.ErrNotReady) {
		t.Fatalf("join over a writable layer: %v", err)
	}

	if got := joinVolume(t, st); got.Spec.Merge != nil {
		t.Fatalf("the merge was not cancelled before the chain was checked: %+v", got.Spec.Merge)
	}

	permit(crdv1alpha1.SharedLayerPermissionRead)

	vol = joinVolume(t, st)

	err = beforeGrant(t.Context(), st, &vol, "n2", reports, joinOpts(), time.Now())
	if err != nil {
		t.Fatalf("join once the layer is read-only: %v", err)
	}
}
