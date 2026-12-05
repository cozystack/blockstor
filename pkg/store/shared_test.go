// SPDX-License-Identifier: Apache-2.0

/*
Copyright 2026 Cozystack contributors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package store_test

import (
	"context"
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/store"
)

func sharedVolume(rd string, vol int32) *crdv1alpha1.SharedVolume {
	return &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: store.SharedVolumeName(rd, vol)},
		Spec:       crdv1alpha1.SharedVolumeSpec{SharedSpaceID: "san-a", ResourceDefinition: rd, VolumeNumber: vol},
	}
}

// D12: the deletes that mean "the data goes" take the definition's
// volumes, or the one volume, and nothing else.
func TestDeleteSharedVolumes(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	for _, vol := range []*crdv1alpha1.SharedVolume{sharedVolume("PVC_1", 0), sharedVolume("PVC_1", 1), sharedVolume("pvc-2", 0)} {
		if err := st.SharedVolumes().Create(t.Context(), vol); err != nil {
			t.Fatal(err)
		}
	}

	if err := store.DeleteSharedVolumes(t.Context(), st, "PVC_1", 1); err != nil {
		t.Fatal(err)
	}

	vols, _ := st.SharedVolumes().List(t.Context())
	if len(vols) != 2 {
		t.Fatalf("%d volumes left, want 2", len(vols))
	}

	if err := store.DeleteSharedVolumes(t.Context(), st, "PVC_1", -1); err != nil {
		t.Fatal(err)
	}

	vols, _ = st.SharedVolumes().List(t.Context())
	if len(vols) != 1 || vols[0].Spec.ResourceDefinition != "pvc-2" {
		t.Fatalf("left %+v", vols)
	}
}

// 9.2: acting on fence evidence clears the node from coordinator.node and
// creatingNode, and leaves other nodes' entries alone.
func TestForgetSharedNode(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()

	for name, node := range map[string]string{"san-a": "node-a", "san-b": "node-b"} {
		space := &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: name}}
		space.Status.Coordinator.Node = node

		if err := st.SharedSpaces().Create(t.Context(), space); err != nil {
			t.Fatal(err)
		}
	}

	vol := sharedVolume("pvc-1", 0)
	vol.Status.CreatingNode = "Node-A"

	if err := st.SharedVolumes().Create(t.Context(), vol); err != nil {
		t.Fatal(err)
	}

	if err := store.ForgetSharedNode(t.Context(), st, "node-a"); err != nil {
		t.Fatal(err)
	}

	a, _ := st.SharedSpaces().Get(t.Context(), "san-a")
	b, _ := st.SharedSpaces().Get(t.Context(), "san-b")
	got, _ := st.SharedVolumes().Get(t.Context(), vol.Name)

	if a.Status.Coordinator.Node != "" || b.Status.Coordinator.Node != "node-b" || got.Status.CreatingNode != "" {
		t.Fatalf("a %q, b %q, creating %q", a.Status.Coordinator.Node, b.Status.Coordinator.Node, got.Status.CreatingNode)
	}
}

func TestSharedSpaceCreateIsAClaim(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	space := &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "san-a"}}

	if err := st.SharedSpaces().Create(t.Context(), space); err != nil {
		t.Fatal(err)
	}

	if err := st.SharedSpaces().Create(t.Context(), space); !errors.Is(err, store.ErrAlreadyExists) {
		t.Fatalf("second create: %v", err)
	}
}

// 9.2: acting on fence evidence moves the node from nodes and releasing
// of every volume to fenced, at the next epoch; volumes it has no place
// in are not written.
func TestForgetSharedNodeFencesAttachments(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()

	active := sharedVolume("pvc-1", 0)
	active.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 4, Nodes: []string{"node-a"}}
	releasing := sharedVolume("pvc-2", 0)
	releasing.Spec.Attach = crdv1alpha1.SharedVolumeAttach{
		Epoch: 7, Nodes: []string{"node-b"}, Releasing: []crdv1alpha1.SharedVolumeRelease{{Node: "node-a", SinceEpoch: 7}},
	}
	other := sharedVolume("pvc-3", 0)
	other.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"node-b"}}

	for _, vol := range []*crdv1alpha1.SharedVolume{active, releasing, other} {
		if err := st.SharedVolumes().Create(t.Context(), vol); err != nil {
			t.Fatal(err)
		}
	}

	if err := store.ForgetSharedNode(t.Context(), st, "Node-A"); err != nil {
		t.Fatal(err)
	}

	got, _ := st.SharedVolumes().Get(t.Context(), active.Name)
	if got.Spec.Attach.Epoch != 5 || len(got.Spec.Attach.Nodes) != 0 ||
		len(got.Spec.Attach.Fenced) != 1 || got.Spec.Attach.Fenced[0] != (crdv1alpha1.SharedVolumeFence{Node: "node-a", Epoch: 5}) {
		t.Fatalf("active: %+v", got.Spec.Attach)
	}

	got, _ = st.SharedVolumes().Get(t.Context(), releasing.Name)
	if got.Spec.Attach.Epoch != 8 || len(got.Spec.Attach.Releasing) != 0 || len(got.Spec.Attach.Fenced) != 1 {
		t.Fatalf("releasing: %+v", got.Spec.Attach)
	}

	got, _ = st.SharedVolumes().Get(t.Context(), other.Name)
	if got.Spec.Attach.Epoch != 2 || len(got.Spec.Attach.Fenced) != 0 {
		t.Fatalf("a volume node-a has no place in was written: %+v", got.Spec.Attach)
	}
}

// UpdateAttach refuses a write the CEL rules of 6.1 refuse, on the
// in-memory store as the API server does on the Kubernetes one.
func TestUpdateAttachChecksTheRules(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	vol := sharedVolume("pvc-1", 0)
	vol.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"node-a"}}

	if err := st.SharedVolumes().Create(t.Context(), vol); err != nil {
		t.Fatal(err)
	}

	// node-a dropped without entering releasing or fenced.
	_, err := st.SharedVolumes().UpdateAttach(t.Context(), vol.Name,
		func(*crdv1alpha1.SharedVolume) (crdv1alpha1.SharedVolumeAttach, bool, error) {
			return crdv1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"node-b"}}, true, nil
		})
	if !errors.Is(err, store.ErrSharedAttachRefused) {
		t.Fatalf("err %v, want ErrSharedAttachRefused", err)
	}

	got, _ := st.SharedVolumes().Get(t.Context(), vol.Name)
	if got.Spec.Attach.Epoch != 1 {
		t.Fatalf("a refused write landed: %+v", got.Spec.Attach)
	}
}

// staleSpaces lists every space as it was before reservations were
// enforced, as a lagging cache does; GetDirect answers the truth.
type staleSpaces struct{ store.SharedSpaceStore }

func (s staleSpaces) List(ctx context.Context) ([]crdv1alpha1.SharedSpace, error) {
	spaces, err := s.SharedSpaceStore.List(ctx)
	for i := range spaces {
		spaces[i].Spec.ReservationsEnforced = false
		spaces[i].Status.Reservations.State = crdv1alpha1.SharedSpaceReservationsEnabling
	}

	return spaces, err //nolint:wrapcheck // the fake's answer
}

type staleStore struct{ *store.InMemory }

func (s staleStore) SharedSpaces() store.SharedSpaceStore {
	return staleSpaces{s.InMemory.SharedSpaces()}
}

// m2 of review r2: a space that has just become enforced is not released
// on a stale cached copy; the release is decided on a direct read.
func TestForgetSharedNodeReadsTheSpaceDirectly(t *testing.T) {
	t.Parallel()

	mem := store.NewInMemory()

	space := &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "san-a"}}
	space.Spec.ReservationsEnforced = true
	space.Status.Reservations.State = crdv1alpha1.SharedSpaceReservationsEnabled

	if err := mem.SharedSpaces().Create(t.Context(), space); err != nil {
		t.Fatal(err)
	}

	vol := sharedVolume("pvc-1", 0)
	vol.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 4, Nodes: []string{"node-a"}}

	if err := mem.SharedVolumes().Create(t.Context(), vol); err != nil {
		t.Fatal(err)
	}

	if err := store.ForgetSharedNode(t.Context(), staleStore{mem}, "node-a"); err != nil {
		t.Fatal(err)
	}

	got, _ := mem.SharedVolumes().Get(t.Context(), vol.Name)
	if len(got.Spec.Attach.Nodes) != 1 || len(got.Spec.Attach.Fenced) != 0 {
		t.Fatalf("an enforced space was released on a stale read: %+v", got.Spec.Attach)
	}
}

// D45: `node lost` on a space with reservations does not overrule the node
// in the API: the coordinator preempts its key first, and the controller
// follows. A space without reservations is overruled at once.
func TestForgetSharedNodeLeavesSpacesWithReservations(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()

	for _, name := range []string{"san-a", "san-b"} {
		space := &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: name}}
		if name == "san-a" {
			space.Spec.ReservationsEnforced = true
			space.Status.Reservations.State = crdv1alpha1.SharedSpaceReservationsEnabled
		}

		if err := st.SharedSpaces().Create(t.Context(), space); err != nil {
			t.Fatal(err)
		}
	}

	enforced := sharedVolume("pvc-1", 0)
	enforced.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 4, Nodes: []string{"node-a"}}
	plain := sharedVolume("pvc-2", 0)
	plain.Spec.SharedSpaceID = "san-b"
	plain.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 4, Nodes: []string{"node-a"}}

	for _, vol := range []*crdv1alpha1.SharedVolume{enforced, plain} {
		if err := st.SharedVolumes().Create(t.Context(), vol); err != nil {
			t.Fatal(err)
		}
	}

	if err := store.ForgetSharedNode(t.Context(), st, "node-a"); err != nil {
		t.Fatal(err)
	}

	got, _ := st.SharedVolumes().Get(t.Context(), enforced.Name)
	if len(got.Spec.Attach.Nodes) != 1 || len(got.Spec.Attach.Fenced) != 0 {
		t.Fatalf("a space with reservations was overruled before the preempt: %+v", got.Spec.Attach)
	}

	got, _ = st.SharedVolumes().Get(t.Context(), plain.Name)
	if len(got.Spec.Attach.Nodes) != 0 || len(got.Spec.Attach.Fenced) != 1 {
		t.Fatalf("a space without reservations was not overruled: %+v", got.Spec.Attach)
	}

	if err := store.ForgetSharedNodeIn(t.Context(), st, "node-a", "san-a"); err != nil {
		t.Fatal(err)
	}

	got, _ = st.SharedVolumes().Get(t.Context(), enforced.Name)
	if len(got.Spec.Attach.Fenced) != 1 {
		t.Fatalf("the verified fence was not written: %+v", got.Spec.Attach)
	}
}

// docs/shared-lun-snapshots.md S9: the write that grants a writer under a
// new epoch clears a pristine top; a write without a writer or without a
// new epoch leaves it.
func TestApplyAttachClearsPristineOnGrant(t *testing.T) {
	t.Parallel()

	vol := sharedVolume("pvc-1", 0)
	vol.Spec.Format = crdv1alpha1.SharedVolumeFormatQcow2
	vol.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 1}
	vol.Spec.Top = &crdv1alpha1.SharedVolumeTop{ID: "0000000b", LVName: "bsl_0000000b", PhysicalSizeKib: 1, Pristine: true}

	for name, tc := range map[string]struct {
		next     crdv1alpha1.SharedVolumeAttach
		pristine bool
	}{
		"a writer":  {next: crdv1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"node-a"}, WriterNode: "node-a"}},
		"no writer": {next: crdv1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"node-a"}}, pristine: true},
	} {
		got, err := store.ApplyAttach(vol, &tc.next)
		if err != nil {
			t.Errorf("%s: %v", name, err)

			continue
		}

		if got.Spec.Top.Pristine != tc.pristine {
			t.Errorf("%s: pristine %v, want %v", name, got.Spec.Top.Pristine, tc.pristine)
		}
	}

	if !vol.Spec.Top.Pristine {
		t.Fatal("ApplyAttach changed its argument")
	}

	// A write at the same epoch, to a volume whose writer is set, leaves
	// the flag: changing it there would break the epoch rule.
	held := vol.DeepCopy()
	held.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"node-a"}, WriterNode: "node-a"}
	same := held.Spec.Attach

	got, err := store.ApplyAttach(held, &same)
	if err != nil || !got.Spec.Top.Pristine {
		t.Fatalf("same epoch: %v, pristine %v", err, got.Spec.Top.Pristine)
	}
}
