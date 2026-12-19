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

package take_test

import (
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
)

// sealChain names every layer of chain from one snapshot.
func sealChain(t *testing.T, st *store.InMemory, chain []crdv1alpha1.SharedChainEntry) {
	t.Helper()

	if err := st.Snapshots().Create(t.Context(), &apiv1.Snapshot{Name: "old", ResourceName: "pvc-1"}); err != nil {
		t.Fatal(err)
	}

	named := make([]crdv1alpha1.SnapshotSharedLayer, 0, len(chain))
	for _, entry := range chain {
		named = append(named, crdv1alpha1.SnapshotSharedLayer{Layer: entry.Layer})
	}

	if err := st.SnapshotLayers().Set(t.Context(), "pvc-1", "old", named); err != nil {
		t.Fatal(err)
	}
}

// S47: the checks REST made before writing a shared snapshot are the
// controller's, each with the reason a door answers it by.
func TestAdmitRefusals(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		mutate func(*crdv1alpha1.SharedVolume)
		sealed bool
		reason string
		want   error
	}{
		{
			name: "two nodes", mutate: func(vol *crdv1alpha1.SharedVolume) { vol.Spec.Attach.Nodes = []string{"n1", "n2"} },
			reason: crdv1alpha1.SnapshotReasonInUse, want: take.ErrInUse,
		},
		{
			name: "a next top pending", mutate: func(vol *crdv1alpha1.SharedVolume) {
				vol.Spec.NextTop = &crdv1alpha1.SharedVolumeTop{ID: idB, LVName: layer.LVName(idB), PhysicalSizeKib: 4096}
			},
			reason: crdv1alpha1.SnapshotReasonInUse, want: take.ErrChainChange,
		},
		{
			name: "a full chain a merge can shorten", mutate: func(vol *crdv1alpha1.SharedVolume) { vol.Spec.Chain = fullChain() },
			reason: crdv1alpha1.SnapshotReasonInUse, want: take.ErrInUse,
		},
		{
			name: "a sealed chain", mutate: func(vol *crdv1alpha1.SharedVolume) { vol.Spec.Chain = fullChain() }, sealed: true,
			reason: crdv1alpha1.SnapshotReasonChainSealed, want: take.ErrChainSealed,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			st := setup(t, tc.mutate)
			if tc.sealed {
				sealChain(t, st, fullChain())
			}

			err := take.Admit(t.Context(), st, "pvc-1", []int32{0})

			refusal, ok := take.RefusalOf(err)
			if !ok || refusal.Reason != tc.reason || !errors.Is(err, tc.want) {
				t.Fatalf("refusal = %v (%+v), want %s wrapping %v", err, refusal, tc.reason, tc.want)
			}
		})
	}
}

func TestAdmitAMissingVolume(t *testing.T) {
	t.Parallel()

	st := setup(t, nil)

	err := take.Admit(t.Context(), st, "pvc-1", []int32{0, 1})

	refusal, ok := take.RefusalOf(err)
	if !ok || refusal.Reason != crdv1alpha1.SnapshotReasonInUse || !errors.Is(err, take.ErrVolumeMissing) {
		t.Fatalf("refusal = %v, want InUse wrapping ErrVolumeMissing", err)
	}
}

// A merge is no refusal: the take cancels it (S23).
func TestAdmitAMergingVolume(t *testing.T) {
	t.Parallel()

	st := setup(t, func(vol *crdv1alpha1.SharedVolume) {
		vol.Spec.Merge = &crdv1alpha1.SharedVolumeMerge{Kind: crdv1alpha1.SharedVolumeMergeStream, Layer: idB}
	})

	err := take.Admit(t.Context(), st, "pvc-1", []int32{0})
	if err != nil {
		t.Fatalf("a merging volume refused: %v", err)
	}
}

func running(name, rd string, vn int32, writer string) *crdv1alpha1.SharedVolume {
	return &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: crdv1alpha1.SharedVolumeSpec{
			SharedSpaceID: space, ResourceDefinition: rd, VolumeNumber: vn, Format: crdv1alpha1.SharedVolumeFormatQcow2,
			VirtualSizeKib: 1 << 20, PhysicalSizeKib: 4096, MaxPhysicalSizeKib: 1 << 21,
			Attach: crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{writer}, WriterNode: writer},
		},
	}
}

// S24: the running volumes of one node are cut together; of several,
// refused with GroupAcrossNodes; one alone is its own switch.
func TestCutOf(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)

	st := store.NewInMemory()
	for _, vol := range []*crdv1alpha1.SharedVolume{
		running("a-00000", "a", 0, "n1"), running("a-00001", "a", 1, "n1"), running("b-00000", "b", 0, "n2"),
	} {
		if err := st.SharedVolumes().Create(t.Context(), vol); err != nil {
			t.Fatal(err)
		}
	}

	cut, err := take.CutOf(t.Context(), st, []string{"a"}, now, nil)
	if err != nil || cut == nil || cut.Node != "n1" || len(cut.Volumes) != 2 || !cut.Deadline.Equal(now.Add(take.CutDeadline)) {
		t.Fatalf("cut of a = %+v, %v", cut, err)
	}

	cut, err = take.CutOf(t.Context(), st, []string{"b"}, now, nil)
	if err != nil || cut != nil {
		t.Fatalf("cut of one running volume = %+v, %v; want none", cut, err)
	}

	_, err = take.CutOf(t.Context(), st, []string{"a", "b"}, now, nil)

	refusal, ok := take.RefusalOf(err)
	if !ok || refusal.Reason != crdv1alpha1.SnapshotReasonGroupAcrossNodes || !errors.Is(err, take.ErrGroupAcrossNodes) {
		t.Fatalf("cut across nodes = %v, want GroupAcrossNodes", err)
	}

	count, err := take.RunningVolumes(t.Context(), st, []string{"A", "b", "c"})
	if err != nil || count != 3 {
		t.Fatalf("running = %d, %v; want 3", count, err)
	}
}
