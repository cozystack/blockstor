// SPDX-License-Identifier: Apache-2.0

package rest

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
)

func runningOn(nodes ...string) func(*crdv1alpha1.SharedVolume) bool {
	return func(v *crdv1alpha1.SharedVolume) bool {
		v.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: nodes, WriterNode: nodes[0]}

		return true
	}
}

// addRunningVolume gives pvc-q a second volume, running on n1.
func addRunningVolume(t *testing.T, st *store.InMemory) {
	t.Helper()

	addVolume(t, st, crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"n1"}, WriterNode: "n1"})
}

// addVolume gives pvc-q a second volume, attached as attach says.
func addVolume(t *testing.T, st *store.InMemory, attach crdv1alpha1.SharedVolumeAttach) {
	t.Helper()

	err := st.VolumeDefinitions().Create(t.Context(), "pvc-q", &apiv1.VolumeDefinition{VolumeNumber: 1, SizeKib: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}

	vol := &crdv1alpha1.SharedVolume{}
	vol.Name = store.SharedVolumeName("pvc-q", 1)
	vol.Spec = crdv1alpha1.SharedVolumeSpec{
		SharedSpaceID: "san-a", ResourceDefinition: "pvc-q", Format: crdv1alpha1.SharedVolumeFormatQcow2,
		VirtualSizeKib: 1 << 20, Attach: attach,
	}

	err = st.SharedVolumes().Create(t.Context(), vol)
	if err != nil {
		t.Fatal(err)
	}
}

// 5.2: a snapshot of a qcow2 volume running on one node is served; one
// running volume beside a detached one switches alone, with no cut,
// whatever cut the request carries (S24).
func TestSharedSnapshotOfARunningVolume(t *testing.T) {
	st := seedQcow2Definition(t, runningOn("n1"))
	addVolume(t, st, crdv1alpha1.SharedVolumeAttach{Epoch: 2})

	base, stop := startServerWithStore(t, st)
	defer stop()

	forged := `{"name":"s1","annotations":{"` + crdv1alpha1.SnapshotAnnotationSharedCut + `":"{}"}}`

	code, body := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/snapshots", forged)
	if code != http.StatusCreated {
		t.Fatalf("create: %d %s", code, body)
	}

	stored, err := st.Snapshots().Get(t.Context(), "pvc-q", "s1")
	if err != nil || stored.SharedSpaceID != "san-a" {
		t.Fatalf("stored: %+v, %v", stored, err)
	}

	if cut, ok := stored.Annotations[crdv1alpha1.SnapshotAnnotationSharedCut]; ok {
		t.Fatalf("a cut of one volume: %s", cut)
	}
}

// S24: a snapshot of several qcow2 volumes running on one node is
// served, from a definition and from a batch, with one cut of them all
// recorded on the snapshot; a cut the request carries is not kept.
func TestSharedSnapshotOfSeveralRunningVolumes(t *testing.T) {
	st := seedQcow2Definition(t, runningOn("n1"))
	addRunningVolume(t, st)

	base, stop := startServerWithStore(t, st)
	defer stop()

	forged := `{"name":"s1","annotations":{"` + crdv1alpha1.SnapshotAnnotationSharedCut + `":"{}"}}`

	code, body := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/snapshots", forged)
	if code != http.StatusCreated {
		t.Fatalf("definition: %d %s", code, body)
	}

	code, body = sharedCall(t, http.MethodPost, base+"/v1/actions/snapshot/multi",
		`{"snapshots":[{"resource_name":"pvc-q","name":"m1"}]}`)
	if !strings.Contains(body, "snapshot created: pvc-q/m1") {
		t.Fatalf("batch: %d %s", code, body)
	}

	ids := map[string]bool{}

	for _, name := range []string{"s1", "m1"} {
		stored, err := st.Snapshots().Get(t.Context(), "pvc-q", name)
		if err != nil {
			t.Fatal(err)
		}

		cut, err := take.ParseCut(stored.Annotations[crdv1alpha1.SnapshotAnnotationSharedCut])
		if err != nil || cut.Node != "n1" || !cut.Deadline.After(time.Now()) ||
			!slices.Equal(cut.Volumes, []string{store.SharedVolumeName("pvc-q", 0), store.SharedVolumeName("pvc-q", 1)}) {
			t.Fatalf("%s: the cut %+v, %v", name, cut, err)
		}

		ids[cut.ID] = true
	}

	if len(ids) != 2 {
		t.Fatalf("two snapshots share a cut: %v", ids)
	}
}

// S24, review r1 MINOR 15: an entry of a batch refused FAIL_IN_USE
// refuses the batch, so no sibling waits in a cut for a volume that
// never stages: the refusal comes before any write of the batch. It is
// the answer also when the refused volume runs on another node than its
// siblings', which the cut of the batch could not hold: the batch
// checks its entries before it makes its cut.
func TestABatchWithARefusedSharedEntryWritesNothing(t *testing.T) {
	for _, writer := range []string{"n1", "n2"} {
		t.Run("written on "+writer, func(t *testing.T) { batchWithARefusedSharedEntry(t, writer) })
	}
}

func batchWithARefusedSharedEntry(t *testing.T, writer string) {
	t.Helper()

	st := seedQcow2Definition(t, runningOn("n1"))
	addRunningVolume(t, st)

	ctx := t.Context()

	err := st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-w", LayerStack: []string{apiv1.LayerKindStorage}})
	if err != nil {
		t.Fatal(err)
	}

	err = st.VolumeDefinitions().Create(ctx, "pvc-w", &apiv1.VolumeDefinition{VolumeNumber: 0, SizeKib: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}

	err = st.Resources().Create(ctx, &apiv1.Resource{Name: "pvc-w", NodeName: "n1", Props: map[string]string{apiv1.KeyStorPoolName: "san"}})
	if err != nil {
		t.Fatal(err)
	}

	pending := &crdv1alpha1.SharedVolume{}
	pending.Name = store.SharedVolumeName("pvc-w", 0)
	pending.Spec = crdv1alpha1.SharedVolumeSpec{
		SharedSpaceID: "san-a", ResourceDefinition: "pvc-w", Format: crdv1alpha1.SharedVolumeFormatQcow2, VirtualSizeKib: 1 << 20,
		Attach:  crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{writer}, WriterNode: writer},
		NextTop: &crdv1alpha1.SharedVolumeTop{ID: "0000000e", LVName: "bsl_0000000e", PhysicalSizeKib: 4096, Pristine: true},
	}

	if err := st.SharedVolumes().Create(ctx, pending); err != nil {
		t.Fatal(err)
	}

	creates := &atomic.Int32{}

	base, stop := startServerWithStore(t, countingSnapshotsStore{InMemory: st, creates: creates})
	defer stop()

	code, body := sharedCall(t, http.MethodPost, base+"/v1/actions/snapshot/multi",
		`{"snapshots":[{"resource_name":"pvc-q","name":"m1"},{"resource_name":"pvc-w","name":"m1"}]}`)

	var rcs []apiv1.APICallRc
	if code < http.StatusBadRequest || json.Unmarshal([]byte(body), &rcs) != nil || len(rcs) == 0 ||
		rcs[0].RetCode&apiCallRcFailInUse != apiCallRcFailInUse || !strings.Contains(rcs[0].Message, "pvc-w/m1") {
		t.Fatalf("batch: %d %s", code, body)
	}

	if n := creates.Load(); n != 0 {
		t.Errorf("the refused batch wrote %d snapshots", n)
	}

	for _, rd := range []string{"pvc-q", "pvc-w"} {
		if _, err := st.Snapshots().Get(ctx, rd, "m1"); err == nil {
			t.Errorf("the refused batch left %s/m1", rd)
		}
	}
}

// S24, review r2 MINOR 9: an entry whose snapshot exists already, as in a
// retried batch, refuses the batch before anything of it is written.
func TestABatchWithAnExistingSnapshotWritesNothing(t *testing.T) {
	st := seedQcow2Definition(t, runningOn("n1"))
	addRunningVolume(t, st)

	ctx := t.Context()

	err := st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-w", LayerStack: []string{apiv1.LayerKindStorage}})
	if err != nil {
		t.Fatal(err)
	}

	err = st.VolumeDefinitions().Create(ctx, "pvc-w", &apiv1.VolumeDefinition{VolumeNumber: 0, SizeKib: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}

	err = st.Resources().Create(ctx, &apiv1.Resource{Name: "pvc-w", NodeName: "n1", Props: map[string]string{apiv1.KeyStorPoolName: "san"}})
	if err != nil {
		t.Fatal(err)
	}

	running := &crdv1alpha1.SharedVolume{}
	running.Name = store.SharedVolumeName("pvc-w", 0)
	running.Spec = crdv1alpha1.SharedVolumeSpec{
		SharedSpaceID: "san-a", ResourceDefinition: "pvc-w", Format: crdv1alpha1.SharedVolumeFormatQcow2, VirtualSizeKib: 1 << 20,
		Attach: crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"n1"}, WriterNode: "n1"},
		Top:    &crdv1alpha1.SharedVolumeTop{ID: "0000000d", LVName: "bsl_0000000d", PhysicalSizeKib: 4096},
	}

	if err := st.SharedVolumes().Create(ctx, running); err != nil {
		t.Fatal(err)
	}

	err = st.Snapshots().Create(ctx, &apiv1.Snapshot{
		Name: "m1", ResourceName: "pvc-w", SharedSpaceID: "san-a",
		VolumeDefinitions: []apiv1.SnapshotVolumeDef{{VolumeNumber: 0, SizeKib: 1 << 20}},
	})
	if err != nil {
		t.Fatal(err)
	}

	base, stop := startServerWithStore(t, st)
	defer stop()

	code, body := sharedCall(t, http.MethodPost, base+"/v1/actions/snapshot/multi",
		`{"snapshots":[{"resource_name":"pvc-q","name":"m1"},{"resource_name":"pvc-w","name":"m1"}]}`)

	var rcs []apiv1.APICallRc
	if code < http.StatusBadRequest || json.Unmarshal([]byte(body), &rcs) != nil || len(rcs) == 0 ||
		rcs[0].RetCode&apiCallRcFailExistsSnapshotDfn != apiCallRcFailExistsSnapshotDfn {
		t.Fatalf("batch: %d %s", code, body)
	}

	if _, err := st.Snapshots().Get(ctx, "pvc-q", "m1"); err == nil {
		t.Error("the refused batch left pvc-q/m1")
	}
}

// S24: volumes running on several nodes cannot be held by the suspend
// of one, and a running qcow2 volume is not cut beside a suspend group:
// both answer 501 and write nothing.
func TestSharedSnapshotOfVolumesOnSeveralNodes(t *testing.T) {
	st := seedQcow2Definition(t, runningOn("n2"))
	addRunningVolume(t, st)

	base, stop := startServerWithStore(t, st)
	defer stop()

	code, body := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/snapshots", `{"name":"s1"}`)
	if code != http.StatusNotImplemented || !strings.Contains(body, "one node writes them all") {
		t.Fatalf("definition: %d %s", code, body)
	}

	code, body = sharedCall(t, http.MethodPost, base+"/v1/actions/snapshot/multi",
		`{"snapshots":[{"resource_name":"pvc-q","name":"m1"}]}`)
	if code != http.StatusNotImplemented {
		t.Fatalf("batch: %d %s", code, body)
	}

	if snaps, _ := st.Snapshots().ListByDefinition(t.Context(), "pvc-q"); len(snaps) != 0 {
		t.Fatalf("written: %+v", snaps)
	}

	one := seedQcow2Definition(t, runningOn("n1"))
	if err := one.ResourceDefinitions().Create(t.Context(), &apiv1.ResourceDefinition{Name: "pvc-d"}); err != nil {
		t.Fatal(err)
	}

	base2, stop2 := startServerWithStore(t, one)
	defer stop2()

	code, body = sharedCall(t, http.MethodPost, base2+"/v1/actions/snapshot/multi",
		`{"snapshots":[{"resource_name":"pvc-q","name":"m1"},{"resource_name":"pvc-d","name":"m1"}]}`)
	if code != http.StatusNotImplemented {
		t.Fatalf("mixed batch: %d %s", code, body)
	}

	code, body = sharedCall(t, http.MethodPost, base2+"/v1/actions/snapshot/multi",
		`{"snapshots":[{"resource_name":"pvc-q","name":"m1"}]}`)
	if code == http.StatusNotImplemented {
		t.Fatalf("one running volume alone: %d %s", code, body)
	}

	// A detached qcow2 volume beside other entries is cut outside the
	// group, as before.
	idle := seedQcow2Definition(t, nil)
	if err := idle.ResourceDefinitions().Create(t.Context(), &apiv1.ResourceDefinition{Name: "pvc-d"}); err != nil {
		t.Fatal(err)
	}

	base3, stop3 := startServerWithStore(t, idle)
	defer stop3()

	code, body = sharedCall(t, http.MethodPost, base3+"/v1/actions/snapshot/multi",
		`{"snapshots":[{"resource_name":"pvc-q","name":"m1"},{"resource_name":"pvc-d","name":"m1"}]}`)
	if code == http.StatusNotImplemented {
		t.Fatalf("a detached volume in a mixed batch: %d %s", code, body)
	}
}
