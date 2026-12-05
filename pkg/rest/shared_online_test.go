// SPDX-License-Identifier: Apache-2.0

package rest

import (
	"net/http"
	"strings"
	"testing"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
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

	err := st.VolumeDefinitions().Create(t.Context(), "pvc-q", &apiv1.VolumeDefinition{VolumeNumber: 1, SizeKib: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}

	vol := &crdv1alpha1.SharedVolume{}
	vol.Name = store.SharedVolumeName("pvc-q", 1)
	vol.Spec = crdv1alpha1.SharedVolumeSpec{
		SharedSpaceID: "san-a", ResourceDefinition: "pvc-q", Format: crdv1alpha1.SharedVolumeFormatQcow2,
		VirtualSizeKib: 1 << 20, Attach: crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"n1"}, WriterNode: "n1"},
	}

	err = st.SharedVolumes().Create(t.Context(), vol)
	if err != nil {
		t.Fatal(err)
	}
}

// 5.2: a snapshot of a qcow2 volume running on one node is served.
func TestSharedSnapshotOfARunningVolume(t *testing.T) {
	st := seedQcow2Definition(t, runningOn("n1"))

	base, stop := startServerWithStore(t, st)
	defer stop()

	code, body := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/snapshots", `{"name":"s1"}`)
	if code != http.StatusCreated {
		t.Fatalf("create: %d %s", code, body)
	}

	if stored, err := st.Snapshots().Get(t.Context(), "pvc-q", "s1"); err != nil || stored.SharedSpaceID != "san-a" {
		t.Fatalf("stored: %+v, %v", stored, err)
	}
}

// S24: a cut across several running qcow2 volumes needs the suspend of
// a group and answers 501, from a definition, from a clone and from a
// batch; so does a batch that cuts a running qcow2 volume beside a
// suspend group. Nothing is written.
func TestSharedSnapshotOfSeveralRunningVolumes(t *testing.T) {
	st := seedQcow2Definition(t, runningOn("n1"))
	addRunningVolume(t, st)

	base, stop := startServerWithStore(t, st)
	defer stop()

	code, body := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/snapshots", `{"name":"s1"}`)
	if code != http.StatusNotImplemented || !strings.Contains(body, "several running qcow2 volumes") {
		t.Fatalf("definition: %d %s", code, body)
	}

	code, body = sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/clone", `{"name":"pvc-c"}`)
	if code != http.StatusNotImplemented || !strings.Contains(body, "several running qcow2 volumes") {
		t.Fatalf("clone: %d %s", code, body)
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
