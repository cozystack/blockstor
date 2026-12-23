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

// Package storetest provides a shared test suite that any pkg/store.Store
// implementation must pass. It is consumed by both pkg/store (the in-memory
// implementation) and pkg/store/k8s (the CRD-backed one) so the two stay
// behaviourally identical.
package storetest

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/errors"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
)

// Factory builds a fresh, empty Store. Each subtest gets a new one so they
// don't share state.
type Factory func(t *testing.T) store.Store

// RunNodeStore exercises every branch of store.NodeStore.
func RunNodeStore(t *testing.T, newStore Factory) {
	t.Helper()
	t.Run("ListEmpty", func(t *testing.T) { testNodeListEmpty(t, newStore) })
	t.Run("CreateThenGet", func(t *testing.T) { testNodeCreateThenGet(t, newStore) })
	t.Run("AnySpellingAddressesOneNode", func(t *testing.T) { testAnySpellingAddressesOneNode(t, newStore) })
	t.Run("CreateDuplicate", func(t *testing.T) { testNodeCreateDuplicate(t, newStore) })
	t.Run("GetMissing", func(t *testing.T) { testNodeGetMissing(t, newStore) })
	t.Run("UpdateMissing", func(t *testing.T) { testNodeUpdateMissing(t, newStore) })
	t.Run("UpdateChangesProps", func(t *testing.T) { testNodeUpdateChangesProps(t, newStore) })
	t.Run("DeleteMissing", func(t *testing.T) { testNodeDeleteMissing(t, newStore) })
	t.Run("DeleteRemoves", func(t *testing.T) { testNodeDeleteRemoves(t, newStore) })
	t.Run("ListSorted", func(t *testing.T) { testNodeListSorted(t, newStore) })
	// SetConnectionStatus is the path the Hello RPC drives — the field
	// linstor-csi's wait-node-online initContainer polls for. Pinned
	// here so InMemory and CRD-backed stores stay identical.
	t.Run("SetConnectionStatus", func(t *testing.T) { testNodeSetConnectionStatus(t, newStore) })
	t.Run("SetConnectionStatusMissing", func(t *testing.T) { testNodeSetConnectionStatusMissing(t, newStore) })
	t.Run("NetInterfacesRoundTrip", func(t *testing.T) { testNodeNetInterfacesRoundTrip(t, newStore) })
	// Defensive nil-pointer guard — same pattern as the RD/Snapshot suites.
	t.Run("CreateNilArg", func(t *testing.T) { testNodeCreateNilArg(t, newStore) })
	t.Run("UpdateNilArg", func(t *testing.T) { testNodeUpdateNilArg(t, newStore) })
}

func testNodeCreateNilArg(t *testing.T, newStore Factory) {
	t.Helper()

	err := newStore(t).Nodes().Create(t.Context(), nil)
	if err == nil {
		t.Errorf("Create(nil): want error, got nil")
	}
}

func testNodeUpdateNilArg(t *testing.T, newStore Factory) {
	t.Helper()

	err := newStore(t).Nodes().Update(t.Context(), nil)
	if err == nil {
		t.Errorf("Update(nil): want error, got nil")
	}
}

// testNodeNetInterfacesRoundTrip pins the NetInterfaces field
// round-trip on Create + Update — linstor-csi and piraeus-operator
// publish replication-network endpoints via this slice, and a
// regression that dropped the field on crdToWire would surface here.
// SatelliteEncryptionType is also uppercase-normalised by the
// k8s store; the test uses uppercase so it round-trips identically
// across both implementations.
func testNodeNetInterfacesRoundTrip(t *testing.T, newStore Factory) {
	s := newStore(t).Nodes()
	ctx := t.Context()

	want := []apiv1.NetInterface{
		{
			Name:                    "default",
			Address:                 "10.244.1.5",
			SatellitePort:           3366,
			SatelliteEncryptionType: "PLAIN",
		},
		{
			Name:                    "replication",
			Address:                 "10.5.0.5",
			SatellitePort:           3367,
			SatelliteEncryptionType: "PLAIN",
		},
	}

	if err := s.Create(ctx, &apiv1.Node{
		Name:          "n1",
		Type:          apiv1.NodeTypeSatellite,
		NetInterfaces: want,
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	got, err := s.Get(ctx, "n1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	if len(got.NetInterfaces) != len(want) {
		t.Fatalf("NetInterfaces: got %d, want %d", len(got.NetInterfaces), len(want))
	}

	for i := range want {
		if got.NetInterfaces[i].Name != want[i].Name ||
			got.NetInterfaces[i].Address != want[i].Address ||
			got.NetInterfaces[i].SatellitePort != want[i].SatellitePort {
			t.Errorf("NetInterface[%d]: got %+v, want %+v",
				i, got.NetInterfaces[i], want[i])
		}
	}
}

func testNodeSetConnectionStatus(t *testing.T, newStore Factory) {
	s := newStore(t).Nodes()
	ctx := t.Context()

	if err := s.Create(ctx, &apiv1.Node{Name: "n1", Type: apiv1.NodeTypeSatellite}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	if err := s.SetConnectionStatus(ctx, "n1", "ONLINE"); err != nil {
		t.Fatalf("SetConnectionStatus: %v", err)
	}

	got, err := s.Get(ctx, "n1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	if got.ConnectionStatus != "ONLINE" {
		t.Errorf("ConnectionStatus: got %q, want ONLINE", got.ConnectionStatus)
	}
}

func testNodeSetConnectionStatusMissing(t *testing.T, newStore Factory) {
	s := newStore(t).Nodes()
	err := s.SetConnectionStatus(t.Context(), "missing", "ONLINE")
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("SetConnectionStatus missing: got %v, want ErrNotFound", err)
	}
}

// RunVolumeDefinitionStore exercises every branch of
// store.VolumeDefinitionStore.
func RunVolumeDefinitionStore(t *testing.T, newStore Factory) {
	t.Helper()
	t.Run("ListEmpty", func(t *testing.T) {
		s := newStore(t)

		// k8s impl needs a parent RD for Get/List to find anything.
		seedRD(t, s, "pvc-1")

		got, err := s.VolumeDefinitions().List(t.Context(), "pvc-1")
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if got == nil || len(got) != 0 {
			t.Errorf("got %v, want empty", got)
		}
	})
	t.Run("CreateThenGet", func(t *testing.T) {
		s := newStore(t)
		seedRD(t, s, "pvc-1")

		ctx := t.Context()
		vd := apiv1.VolumeDefinition{VolumeNumber: 0, SizeKib: 1024 * 1024}
		if err := s.VolumeDefinitions().Create(ctx, "pvc-1", &vd); err != nil {
			t.Fatalf("Create: %v", err)
		}
		got, err := s.VolumeDefinitions().Get(ctx, "pvc-1", 0)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.VolumeNumber != 0 || got.SizeKib != 1024*1024 {
			t.Errorf("got %+v", got)
		}
	})
	t.Run("CreateDuplicate", func(t *testing.T) {
		s := newStore(t)
		seedRD(t, s, "pvc-1")

		ctx := t.Context()
		vd := apiv1.VolumeDefinition{VolumeNumber: 0, SizeKib: 1024 * 1024}
		if err := s.VolumeDefinitions().Create(ctx, "pvc-1", &vd); err != nil {
			t.Fatalf("first: %v", err)
		}
		err := s.VolumeDefinitions().Create(ctx, "pvc-1", &vd)
		if !errors.Is(err, store.ErrAlreadyExists) {
			t.Errorf("dup: got %v, want ErrAlreadyExists", err)
		}
	})
	runVolumeDefinitionListAllCase(t, newStore)
	// List resolves the definition the way ListAll keys it. The in-memory
	// store compared verbatim while ListAll folded, so a mixed-case lookup
	// answered differently depending on which side of the CLI's bulk-read
	// cutoff it landed on.
	t.Run("ListFoldsTheDefinitionName", func(t *testing.T) { testVolumeDefinitionListFolds(t, newStore) })
	// BUG-048: CreateAutoNumbered allocates the smallest free hole and
	// the allocation is atomic with the write (the REST handler routes
	// every number-less `linstor vd c` here).
	runVolumeDefinitionAutoNumberCases(t, newStore)
	t.Run("GetMissing", func(t *testing.T) {
		s := newStore(t)
		seedRD(t, s, "pvc-1")

		_, err := s.VolumeDefinitions().Get(t.Context(), "pvc-1", 99)
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("got %v, want ErrNotFound", err)
		}
	})
	t.Run("MissingRD", func(t *testing.T) {
		s := newStore(t)
		_, err := s.VolumeDefinitions().Get(t.Context(), "ghost-rd", 0)
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("got %v, want ErrNotFound", err)
		}
	})
	t.Run("DeleteRemoves", func(t *testing.T) {
		s := newStore(t)
		seedRD(t, s, "pvc-1")

		ctx := t.Context()
		if err := s.VolumeDefinitions().Create(ctx, "pvc-1", &apiv1.VolumeDefinition{VolumeNumber: 0, SizeKib: 1024 * 1024}); err != nil {
			t.Fatalf("Create: %v", err)
		}
		if err := s.VolumeDefinitions().Delete(ctx, "pvc-1", 0); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		_, err := s.VolumeDefinitions().Get(ctx, "pvc-1", 0)
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("post-delete: got %v, want ErrNotFound", err)
		}
	})
	// Update is the resize hot-path: CSI ControllerExpandVolume →
	// REST PUT /v1/resource-definitions/{rd}/volume-definitions/{vol}
	// → VolumeDefinitions.Update. Round-trip must preserve the new
	// SizeKib so the satellite's reconciler picks up the grow on its
	// next Apply pass.
	t.Run("UpdateMissing", func(t *testing.T) {
		s := newStore(t)
		seedRD(t, s, "pvc-1")

		err := s.VolumeDefinitions().Update(t.Context(), "pvc-1",
			&apiv1.VolumeDefinition{VolumeNumber: 99, SizeKib: 2 * 1024 * 1024})
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("Update missing: got %v, want ErrNotFound", err)
		}
	})
	// DeleteMissing pins the not-found surface on Delete: the VD
	// record exists at the RD level (CRD-backed) or in the per-RD
	// map (in-memory), so a missing volume_number must surface as
	// ErrNotFound rather than panic or silently succeed. linstor-csi
	// performs idempotent VD-delete on volume teardown — but
	// idempotency is the handler's job (returns 204 on csi side),
	// not the store's; the store reports the truth.
	t.Run("DeleteMissing", func(t *testing.T) {
		s := newStore(t)
		seedRD(t, s, "pvc-1")

		err := s.VolumeDefinitions().Delete(t.Context(), "pvc-1", 99)
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("Delete missing: got %v, want ErrNotFound", err)
		}
	})
	// ListSorted: per-RD VolumeDefinitions must be ordered by
	// VolumeNumber. The satellite reconciler's per-volume Apply walks
	// this list assuming volume 0 comes before volume 1 — without
	// the sort, multi-volume RDs would race on minor allocation.
	t.Run("ListSorted", func(t *testing.T) {
		s := newStore(t)
		seedRD(t, s, "pvc-multi")
		ctx := t.Context()

		// Insert out of order.
		for _, vol := range []int32{2, 0, 1} {
			if err := s.VolumeDefinitions().Create(ctx, "pvc-multi",
				&apiv1.VolumeDefinition{VolumeNumber: vol, SizeKib: int64(vol+1) * 1024 * 1024}); err != nil {
				t.Fatalf("Create vol-%d: %v", vol, err)
			}
		}

		got, err := s.VolumeDefinitions().List(ctx, "pvc-multi")
		if err != nil {
			t.Fatalf("List: %v", err)
		}

		if len(got) != 3 {
			t.Fatalf("len: got %d, want 3", len(got))
		}

		for i, want := range []int32{0, 1, 2} {
			if got[i].VolumeNumber != want {
				t.Errorf("[%d]: got VolumeNumber=%d, want %d",
					i, got[i].VolumeNumber, want)
			}
		}
	})
	t.Run("UpdateGrowsSize", func(t *testing.T) {
		s := newStore(t)
		seedRD(t, s, "pvc-1")

		ctx := t.Context()
		if err := s.VolumeDefinitions().Create(ctx, "pvc-1",
			&apiv1.VolumeDefinition{VolumeNumber: 0, SizeKib: 1024 * 1024}); err != nil {
			t.Fatalf("Create: %v", err)
		}

		err := s.VolumeDefinitions().Update(ctx, "pvc-1",
			&apiv1.VolumeDefinition{VolumeNumber: 0, SizeKib: 2 * 1024 * 1024})
		if err != nil {
			t.Fatalf("Update: %v", err)
		}

		got, err := s.VolumeDefinitions().Get(ctx, "pvc-1", 0)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.SizeKib != 2*1024*1024 {
			t.Errorf("SizeKib after grow: got %d, want %d", got.SizeKib, 2*1024*1024)
		}
	})
	t.Run("CreateNilArg", func(t *testing.T) { testVDCreateNilArg(t, newStore) })
	t.Run("UpdateNilArg", func(t *testing.T) { testVDUpdateNilArg(t, newStore) })
}

// runVolumeDefinitionListAllCase pins ListAll's contract.
//
// ListAll answers for the whole cluster in one request, and keys the
// answer folded. A caller holds whatever spelling its own objects
// carry — for a replica that is Spec.ResourceDefinitionName, which
// need not match the definition's own — and LINSTOR treats the two as
// one object where a map does not. Keyed raw, the lookup silently
// misses and the definition renders as though it had no volumes.
func runVolumeDefinitionListAllCase(t *testing.T, newStore Factory) {
	t.Helper()
	t.Run("ListAllKeysFolded", func(t *testing.T) {
		s := newStore(t)
		ctx := t.Context()

		seedRD(t, s, "PVC-Mixed")
		seedRD(t, s, "pvc-plain")

		for _, rd := range []string{"PVC-Mixed", "pvc-plain"} {
			if err := s.VolumeDefinitions().Create(ctx, rd,
				&apiv1.VolumeDefinition{VolumeNumber: 0, SizeKib: 1024 * 1024}); err != nil {
				t.Fatalf("Create under %s: %v", rd, err)
			}
		}

		all, err := s.VolumeDefinitions().ListAll(ctx)
		if err != nil {
			t.Fatalf("ListAll: %v", err)
		}

		if len(all) != 2 {
			t.Errorf("ListAll returned %d definitions, want 2", len(all))
		}

		// The spelling a replica of that definition carries.
		vds, ok := all[naming.Key("pvc-mixed")]
		if !ok {
			keys := make([]string, 0, len(all))
			for k := range all {
				keys = append(keys, k)
			}

			slices.Sort(keys)

			t.Fatalf("ListAll keys = %v, want an entry reachable under the folded name", keys)
		}

		if len(vds) != 1 || vds[0].SizeKib != 1024*1024 {
			t.Errorf("got %+v, want the one volume that was created", vds)
		}
	})
}

// runVolumeDefinitionAutoNumberCases pins the BUG-048 atomic-allocate
// contract: sequential adds land at 0, 1, 2 … and a hole opened by a
// Delete is reused (upstream LINSTOR's smallest-hole rule). Split out
// of RunVolumeDefinitionStore to keep that function under maintidx.
func runVolumeDefinitionAutoNumberCases(t *testing.T, newStore Factory) {
	t.Helper()

	t.Run("CreateAutoNumberedSequential", func(t *testing.T) {
		s := newStore(t)
		seedRD(t, s, "pvc-1")
		ctx := t.Context()

		for i := range 3 {
			want := int32(i)
			vd := apiv1.VolumeDefinition{SizeKib: 1024 * 1024}

			got, err := s.VolumeDefinitions().CreateAutoNumbered(ctx, "pvc-1", &vd)
			if err != nil {
				t.Fatalf("CreateAutoNumbered #%d: %v", want, err)
			}
			if got != want {
				t.Fatalf("CreateAutoNumbered #%d: got VlmNr=%d, want %d", want, got, want)
			}
			if vd.VolumeNumber != want {
				t.Fatalf("CreateAutoNumbered #%d: vd.VolumeNumber=%d, want %d", want, vd.VolumeNumber, want)
			}
		}
	})
	t.Run("CreateAutoNumberedReusesHole", func(t *testing.T) {
		s := newStore(t)
		seedRD(t, s, "pvc-1")
		ctx := t.Context()

		for range 3 {
			vd := apiv1.VolumeDefinition{SizeKib: 1024 * 1024}
			if _, err := s.VolumeDefinitions().CreateAutoNumbered(ctx, "pvc-1", &vd); err != nil {
				t.Fatalf("seed CreateAutoNumbered: %v", err)
			}
		}
		// Remove the middle volume so a hole opens at 1.
		if err := s.VolumeDefinitions().Delete(ctx, "pvc-1", 1); err != nil {
			t.Fatalf("Delete: %v", err)
		}

		vd := apiv1.VolumeDefinition{SizeKib: 1024 * 1024}

		got, err := s.VolumeDefinitions().CreateAutoNumbered(ctx, "pvc-1", &vd)
		if err != nil {
			t.Fatalf("CreateAutoNumbered after delete: %v", err)
		}
		if got != 1 {
			t.Fatalf("CreateAutoNumbered after delete: got VlmNr=%d, want 1 (smallest hole)", got)
		}
	})
}

func testVDCreateNilArg(t *testing.T, newStore Factory) {
	t.Helper()

	s := newStore(t)
	seedRD(t, s, "pvc-nil")

	err := s.VolumeDefinitions().Create(t.Context(), "pvc-nil", nil)
	if err == nil {
		t.Errorf("Create(nil): want error, got nil")
	}
}

func testVDUpdateNilArg(t *testing.T, newStore Factory) {
	t.Helper()

	s := newStore(t)
	seedRD(t, s, "pvc-nil")

	err := s.VolumeDefinitions().Update(t.Context(), "pvc-nil", nil)
	if err == nil {
		t.Errorf("Update(nil): want error, got nil")
	}
}

// seedRD inserts a minimal ResourceDefinition under `name` so a
// shared test can land a dependent row (Snapshot, Resource, ...)
// without spelling out a full RD literal.
func seedRD(t *testing.T, s store.Store, name string) {
	t.Helper()

	err := s.ResourceDefinitions().Create(t.Context(), &apiv1.ResourceDefinition{Name: name})
	if err != nil {
		t.Fatalf("seed RD %q: %v", name, err)
	}
}

// RunSnapshotStore exercises every branch of store.SnapshotStore.
func RunSnapshotStore(t *testing.T, newStore Factory) {
	t.Helper()
	t.Run("ListEmpty", func(t *testing.T) {
		got, err := newStore(t).Snapshots().List(t.Context())
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if got == nil || len(got) != 0 {
			t.Errorf("got %v, want empty", got)
		}
	})
	// Defensive nil-pointer guard. Both stores reject nil arguments
	// on Create/Update with a non-nil error rather than panicking —
	// pin the contract so a future caller that forgets to check
	// can't crash the controller process.
	t.Run("CreateNilArg", func(t *testing.T) { testSnapshotCreateNilArg(t, newStore) })
	t.Run("UpdateNilArg", func(t *testing.T) { testSnapshotUpdateNilArg(t, newStore) })
	// Bug-021: nil = untouched / non-nil = replace / empty = clear.
	// See annotation_contract.go.
	t.Run("UpdateAnnotationContract", func(t *testing.T) { testSnapshotUpdateAnnotationContract(t, newStore) })
	t.Run("AnySpellingAddressesOneSnapshot", func(t *testing.T) { testAnySpellingAddressesOneSnapshot(t, newStore) })
	t.Run("CreateThenGet", func(t *testing.T) {
		s := newStore(t).Snapshots()
		ctx := t.Context()
		snap := apiv1.Snapshot{
			Name:         "snap-1",
			ResourceName: "pvc-1",
			Nodes:        []string{"n1", "n2"},
		}
		if err := s.Create(ctx, &snap); err != nil {
			t.Fatalf("Create: %v", err)
		}
		got, err := s.Get(ctx, "pvc-1", "snap-1")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Name != "snap-1" || got.ResourceName != "pvc-1" {
			t.Errorf("got %+v", got)
		}
	})
	t.Run("CreateDuplicate", func(t *testing.T) {
		s := newStore(t).Snapshots()
		ctx := t.Context()
		snap := apiv1.Snapshot{Name: "snap-1", ResourceName: "pvc-1"}
		if err := s.Create(ctx, &snap); err != nil {
			t.Fatalf("first: %v", err)
		}
		err := s.Create(ctx, &snap)
		if !errors.Is(err, store.ErrAlreadyExists) {
			t.Errorf("dup: got %v, want ErrAlreadyExists", err)
		}
	})
	t.Run("DeleteOwned", func(t *testing.T) { testSnapshotDeleteOwned(t, newStore) })
	t.Run("PatchOwnedProps", func(t *testing.T) { testSnapshotPatchOwnedProps(t, newStore) })
	t.Run("GetMissing", func(t *testing.T) {
		_, err := newStore(t).Snapshots().Get(t.Context(), "pvc-1", "ghost")
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("got %v, want ErrNotFound", err)
		}
	})
	t.Run("ListByDefinition", func(t *testing.T) {
		s := newStore(t).Snapshots()
		ctx := t.Context()
		for _, snap := range []apiv1.Snapshot{
			{Name: "s1", ResourceName: "pvc-1"},
			{Name: "s2", ResourceName: "pvc-1"},
			{Name: "s1", ResourceName: "pvc-2"},
		} {
			if err := s.Create(ctx, &snap); err != nil {
				t.Fatalf("Create %+v: %v", snap, err)
			}
		}
		got, err := s.ListByDefinition(ctx, "pvc-1")
		if err != nil {
			t.Fatalf("ListByDefinition: %v", err)
		}
		if len(got) != 2 {
			t.Errorf("len: got %d, want 2", len(got))
		}
	})
	t.Run("DeleteRemoves", func(t *testing.T) {
		s := newStore(t).Snapshots()
		ctx := t.Context()
		if err := s.Create(ctx, &apiv1.Snapshot{Name: "s1", ResourceName: "pvc-1"}); err != nil {
			t.Fatalf("Create: %v", err)
		}
		if err := s.Delete(ctx, "pvc-1", "s1"); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		_, err := s.Get(ctx, "pvc-1", "s1")
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("got %v, want ErrNotFound", err)
		}
	})
	// Pin the missing-snapshot sentinel so the dispatcher's per-replica
	// CreateSnapshot fan-out + the Snapshot CRD reconciler's cleanup
	// paths get a consistent ErrNotFound rather than a generic
	// transport error to interpret.
	t.Run("DeleteMissing", func(t *testing.T) {
		s := newStore(t).Snapshots()
		err := s.Delete(t.Context(), "pvc-ghost", "s-ghost")
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("Delete missing: got %v, want ErrNotFound", err)
		}
	})
	// ListSorted pins the cluster-wide /v1/view/snapshots ordering:
	// by ResourceName, then SnapshotName. CSI's ListSnapshots loop
	// polls this and uses pagination tokens that assume stable order
	// — without sort the same poll-pair would skip/duplicate entries.
	t.Run("ListSorted", func(t *testing.T) { testSnapshotListSorted(t, newStore) })
	t.Run("UpdateMissing", func(t *testing.T) {
		err := newStore(t).Snapshots().Update(t.Context(),
			&apiv1.Snapshot{Name: "ghost", ResourceName: "pvc-1"})
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("Update missing: got %v, want ErrNotFound", err)
		}
	})
	t.Run("UpdateChangesProps", func(t *testing.T) {
		s := newStore(t).Snapshots()
		ctx := t.Context()
		if err := s.Create(ctx, &apiv1.Snapshot{Name: "s1", ResourceName: "pvc-1"}); err != nil {
			t.Fatalf("Create: %v", err)
		}
		err := s.Update(ctx, &apiv1.Snapshot{
			Name:         "s1",
			ResourceName: "pvc-1",
			Nodes:        []string{"n1", "n2"},
		})
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
		got, err := s.Get(ctx, "pvc-1", "s1")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if len(got.Nodes) != 2 {
			t.Errorf("Nodes: got %v, want [n1 n2]", got.Nodes)
		}
	})
	// VolumeDefinitions round-trip: linstor-csi reads
	// snap.VolumeDefinitions to know how big the restored volume
	// must be on a CSI restore. Pinning the round-trip protects
	// against a regression where the CRD field gets dropped on
	// crdToWire conversion (silently breaking restore-from-snapshot).
	t.Run("VolumeDefinitionsRoundTrip", func(t *testing.T) {
		s := newStore(t).Snapshots()
		ctx := t.Context()

		want := []apiv1.SnapshotVolumeDef{
			{VolumeNumber: 0, SizeKib: 1024 * 1024},
			{VolumeNumber: 1, SizeKib: 2 * 1024 * 1024},
		}
		if err := s.Create(ctx, &apiv1.Snapshot{
			Name:              "s-vd",
			ResourceName:      "pvc-multi",
			VolumeDefinitions: want,
		}); err != nil {
			t.Fatalf("Create: %v", err)
		}

		got, err := s.Get(ctx, "pvc-multi", "s-vd")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}

		if len(got.VolumeDefinitions) != 2 {
			t.Fatalf("VolumeDefinitions: got %d, want 2", len(got.VolumeDefinitions))
		}

		for i, w := range want {
			if got.VolumeDefinitions[i].VolumeNumber != w.VolumeNumber ||
				got.VolumeDefinitions[i].SizeKib != w.SizeKib {
				t.Errorf("VD[%d]: got %+v, want %+v", i, got.VolumeDefinitions[i], w)
			}
		}
	})
}

func testSnapshotCreateNilArg(t *testing.T, newStore Factory) {
	t.Helper()

	err := newStore(t).Snapshots().Create(t.Context(), nil)
	if err == nil {
		t.Errorf("Create(nil): want error, got nil")
	}
}

func testSnapshotUpdateNilArg(t *testing.T, newStore Factory) {
	t.Helper()

	err := newStore(t).Snapshots().Update(t.Context(), nil)
	if err == nil {
		t.Errorf("Update(nil): want error, got nil")
	}
}

// RunResourceStore exercises every branch of store.ResourceStore.
func RunResourceStore(t *testing.T, newStore Factory) {
	t.Helper()
	t.Run("AnySpellingAddressesOneReplica", func(t *testing.T) { testAnySpellingAddressesOneReplica(t, newStore) })
	t.Run("DeleteDropsConnectionProps", func(t *testing.T) { testResourceDeleteDropsConnectionProps(t, newStore) })
	t.Run("ListEmpty", func(t *testing.T) {
		got, err := newStore(t).Resources().List(t.Context())
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if got == nil || len(got) != 0 {
			t.Errorf("got %v, want empty", got)
		}
	})
	t.Run("CreateThenGet", func(t *testing.T) {
		s := newStore(t).Resources()
		ctx := t.Context()
		r := apiv1.Resource{Name: "pvc-1", NodeName: "n1", Flags: []string{"DRBD_DISKLESS"}}
		if err := s.Create(ctx, &r); err != nil {
			t.Fatalf("Create: %v", err)
		}
		got, err := s.Get(ctx, "pvc-1", "n1")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Name != "pvc-1" || got.NodeName != "n1" {
			t.Errorf("got %+v", got)
		}
	})
	// ListSorted pins the deterministic ordering /v1/view/resources
	// is documented to return: by RD name first, then NodeName. CSI
	// callers don't sort the response client-side; without
	// deterministic order, every poll reorders the list and CSI
	// pagination would skip / duplicate entries.
	t.Run("ListSorted", func(t *testing.T) { testResourceListSorted(t, newStore) })
	// Bug-021: nil = untouched / non-nil = replace / empty = clear.
	// See annotation_contract.go.
	t.Run("UpdateAnnotationContract", func(t *testing.T) { testResourceUpdateAnnotationContract(t, newStore) })
	t.Run("CreateDuplicate", func(t *testing.T) { testResourceCreateDuplicate(t, newStore) })
	t.Run("ListByDefinition", func(t *testing.T) { testResourceListByDefinition(t, newStore) })
	// ListByNode is the read `node delete` refuses on and `--force`
	// cascades from, and the one this store answers with a field selector
	// against the API server and a fallback everywhere else. Both shapes
	// have to agree, and the shared suite is the only place that asks them
	// the same question — its sibling ListByDefinition has been here since
	// the beginning and this one was covered per implementation only.
	t.Run("ListByNode", func(t *testing.T) { testResourceListByNode(t, newStore) })
	// The node-delete gate and its --force cascade. Nodes().Get and Delete
	// fold the name, so the gate has to find the node's replicas under the
	// spelling the operator used, or the refusal passes and the node goes
	// with replicas still pointing at it. Pinned on both implementations so
	// they cannot drift apart.
	t.Run("ReferencesOnNodeUnderAnotherSpelling", func(t *testing.T) {
		testReferencesOnNodeUnderAnotherSpelling(t, newStore)
	})
	// A definition's replicas and snapshots are found whatever spelling the
	// definition is asked in. `rd d PVC-X` over `pvc-x` passed the snapshot
	// gate on zero rows and cascaded nothing, then the folded Delete took the
	// definition and left its replicas and snapshots behind.
	t.Run("ChildrenOfDefinitionUnderAnySpelling", func(t *testing.T) {
		testChildrenOfDefinitionUnderAnySpelling(t, newStore)
	})
	// The node-scoped listing folds the node name the same way.
	t.Run("ListByNodeUnderAnySpelling", func(t *testing.T) {
		testListByNodeUnderAnySpelling(t, newStore)
	})
	// The other direction: the operator types the canonical lowercase name
	// and the node, with its replicas and pools, was registered in upper
	// case, which is how adoption from LINSTOR writes it. Asking in the
	// typed and the folded spelling is one spelling here, and it found
	// nothing.
	t.Run("ReferencesOnNodeUnderTheRegisteredSpelling", func(t *testing.T) {
		testReferencesOnNodeUnderTheRegisteredSpelling(t, newStore)
	})
	t.Run("DeleteRemoves", func(t *testing.T) {
		s := newStore(t).Resources()
		ctx := t.Context()
		if err := s.Create(ctx, &apiv1.Resource{Name: "pvc-1", NodeName: "n1"}); err != nil {
			t.Fatalf("Create: %v", err)
		}
		if err := s.Delete(ctx, "pvc-1", "n1"); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		_, err := s.Get(ctx, "pvc-1", "n1")
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("got %v, want ErrNotFound", err)
		}
	})
	// DeleteMissing pins the per-replica idempotency the controller's
	// runDelete fan-out depends on. Without ErrNotFound on a missing
	// Resource the controller would log spurious errors during normal
	// Resource cleanup races (a peer reconciler beat us to the Delete).
	t.Run("DeleteMissing", func(t *testing.T) {
		s := newStore(t).Resources()
		err := s.Delete(t.Context(), "ghost", "n1")
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("Delete missing: got %v, want ErrNotFound", err)
		}
	})
	// GetMissing pins the same sentinel so the controller-side
	// "did this replica disappear under us?" probe works
	// identically across stores.
	t.Run("GetMissing", func(t *testing.T) {
		s := newStore(t).Resources()
		_, err := s.Get(t.Context(), "ghost", "n1")
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("Get missing: got %v, want ErrNotFound", err)
		}
	})
	// DeleteIfTieBreaker pins the Bug 393 conditional-delete contract
	// across both backends: a TIE_BREAKER row is reaped; a row that has
	// been promoted to diskful (TIE_BREAKER stripped) is left intact and
	// the call reports (false, nil); a missing row is a benign no-op.
	t.Run("DeleteIfTieBreaker", func(t *testing.T) { testResourceDeleteIfTieBreaker(t, newStore) })
	// SetState pins the path the satellite's events2 observer drives:
	// runtime State (InUse) + DRBD-state props land on the existing
	// Resource without disturbing Spec. Tested across both InMemory
	// and CRD-backed stores so they stay behaviourally identical.
	t.Run("SetState", func(t *testing.T) {
		s := newStore(t).Resources()
		ctx := t.Context()
		if err := s.Create(ctx, &apiv1.Resource{Name: "pvc-1", NodeName: "n1"}); err != nil {
			t.Fatalf("Create: %v", err)
		}
		err := s.SetState(ctx, "pvc-1", "n1",
			apiv1.ResourceState{InUse: trueBool(), DrbdState: "UpToDate"},
			nil)
		if err != nil {
			t.Fatalf("SetState: %v", err)
		}
		got, err := s.Get(ctx, "pvc-1", "n1")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.State.InUse == nil || !*got.State.InUse {
			t.Errorf("State.InUse: got %v, want true", got.State.InUse)
		}
		if got.State.DrbdState != "UpToDate" {
			t.Errorf("State.DrbdState: got %q, want UpToDate", got.State.DrbdState)
		}
	})
	t.Run("SetStateMissing", func(t *testing.T) {
		s := newStore(t).Resources()
		err := s.SetState(t.Context(), "pvc-missing", "n1",
			apiv1.ResourceState{InUse: trueBool()}, nil)
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("SetState on missing: got %v, want ErrNotFound", err)
		}
	})
	t.Run("SetStateNilProps", func(t *testing.T) { testResourceSetStateNilProps(t, newStore) })
	t.Run("UpdateMissing", func(t *testing.T) {
		err := newStore(t).Resources().Update(t.Context(),
			&apiv1.Resource{Name: "ghost", NodeName: "n1"})
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("Update missing: got %v, want ErrNotFound", err)
		}
	})
	t.Run("UpdateChangesProps", func(t *testing.T) {
		s := newStore(t).Resources()
		ctx := t.Context()
		if err := s.Create(ctx, &apiv1.Resource{Name: "pvc-1", NodeName: "n1"}); err != nil {
			t.Fatalf("Create: %v", err)
		}
		err := s.Update(ctx, &apiv1.Resource{
			Name:     "pvc-1",
			NodeName: "n1",
			Props:    map[string]string{"StorPoolName": "thin"},
		})
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
		got, err := s.Get(ctx, "pvc-1", "n1")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Props["StorPoolName"] != "thin" {
			t.Errorf("Props: got %v, want StorPoolName=thin", got.Props)
		}
	})
	t.Run("CreateNilArg", func(t *testing.T) { testResourceCreateNilArg(t, newStore) })
	t.Run("UpdateNilArg", func(t *testing.T) { testResourceUpdateNilArg(t, newStore) })
}

func testResourceCreateNilArg(t *testing.T, newStore Factory) {
	t.Helper()

	err := newStore(t).Resources().Create(t.Context(), nil)
	if err == nil {
		t.Errorf("Create(nil): want error, got nil")
	}
}

func testResourceUpdateNilArg(t *testing.T, newStore Factory) {
	t.Helper()

	err := newStore(t).Resources().Update(t.Context(), nil)
	if err == nil {
		t.Errorf("Update(nil): want error, got nil")
	}
}

// testResourceSetStateNilProps pins the drbdProps==nil branch:
// only the Status subresource gets touched, Spec.Props left
// untouched. This is the common path on the events2 observer
// (initial frame for a resource has only InUse, no DRBD-state
// props yet); a regression that always ran the Spec Update would
// race the per-Resource reconciler's own Spec writes and clobber
// concurrent updates.
func testResourceSetStateNilProps(t *testing.T, newStore Factory) {
	t.Helper()

	s := newStore(t).Resources()
	ctx := t.Context()

	if err := s.Create(ctx, &apiv1.Resource{
		Name: "pvc-nil", NodeName: "n1",
		Props: map[string]string{"original": "preserved"},
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	err := s.SetState(ctx, "pvc-nil", "n1",
		apiv1.ResourceState{InUse: trueBool()}, nil) // no per-volume observations
	if err != nil {
		t.Fatalf("SetState: %v", err)
	}

	got, err := s.Get(ctx, "pvc-nil", "n1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	if got.State.InUse == nil || !*got.State.InUse {
		t.Errorf("State.InUse: got %v, want true", got.State.InUse)
	}

	if got.Props["original"] != "preserved" {
		t.Errorf("Props.original: got %q, want preserved (nil-drbdProps must NOT touch Spec)", got.Props["original"])
	}
}

func testRDListSorted(t *testing.T, newStore Factory) {
	s := newStore(t).ResourceDefinitions()
	ctx := t.Context()

	for _, name := range []string{"pvc-c", "pvc-a", "pvc-b"} {
		if err := s.Create(ctx, &apiv1.ResourceDefinition{Name: name}); err != nil {
			t.Fatalf("Create %s: %v", name, err)
		}
	}

	got, err := s.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	want := []string{"pvc-a", "pvc-b", "pvc-c"}
	if len(got) != len(want) {
		t.Fatalf("len: got %d, want %d", len(got), len(want))
	}

	for i, w := range want {
		if got[i].Name != w {
			t.Errorf("[%d]: got %q, want %q", i, got[i].Name, w)
		}
	}
}

func testSnapshotListSorted(t *testing.T, newStore Factory) {
	s := newStore(t).Snapshots()
	ctx := t.Context()

	seed := []apiv1.Snapshot{
		{Name: "s2", ResourceName: "pvc-2"},
		{Name: "s1", ResourceName: "pvc-1"},
		{Name: "s2", ResourceName: "pvc-1"},
	}
	for _, sn := range seed {
		if err := s.Create(ctx, &sn); err != nil {
			t.Fatalf("Create %+v: %v", sn, err)
		}
	}

	got, err := s.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	want := []struct{ rd, snap string }{
		{"pvc-1", "s1"},
		{"pvc-1", "s2"},
		{"pvc-2", "s2"},
	}
	if len(got) != len(want) {
		t.Fatalf("len: got %d, want %d", len(got), len(want))
	}

	for i, w := range want {
		if got[i].ResourceName != w.rd || got[i].Name != w.snap {
			t.Errorf("[%d]: got %s/%s, want %s/%s",
				i, got[i].ResourceName, got[i].Name, w.rd, w.snap)
		}
	}
}

func testResourceListSorted(t *testing.T, newStore Factory) {
	s := newStore(t).Resources()
	ctx := t.Context()

	// Insert in deliberately-out-of-order sequence.
	seed := []apiv1.Resource{
		{Name: "pvc-2", NodeName: "n3"},
		{Name: "pvc-1", NodeName: "n2"},
		{Name: "pvc-1", NodeName: "n1"},
	}
	for _, r := range seed {
		if err := s.Create(ctx, &r); err != nil {
			t.Fatalf("Create %+v: %v", r, err)
		}
	}

	got, err := s.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	want := []struct{ name, node string }{
		{"pvc-1", "n1"},
		{"pvc-1", "n2"},
		{"pvc-2", "n3"},
	}
	if len(got) != len(want) {
		t.Fatalf("len: got %d, want %d", len(got), len(want))
	}

	for i, w := range want {
		if got[i].Name != w.name || got[i].NodeName != w.node {
			t.Errorf("[%d]: got %s/%s, want %s/%s",
				i, got[i].Name, got[i].NodeName, w.name, w.node)
		}
	}
}

// testResourceListByNode pins what a node-scoped read answers: every replica
// on the node asked for, none from anywhere else, and an empty result rather
// than an error for a node nothing references.
func testResourceListByNode(t *testing.T, newStore Factory) {
	t.Helper()

	s := newStore(t).Resources()
	ctx := t.Context()

	for _, r := range []apiv1.Resource{
		{Name: "pvc-1", NodeName: "n1"},
		{Name: "pvc-2", NodeName: "n1"},
		{Name: "pvc-3", NodeName: "n2"},
	} {
		if err := s.Create(ctx, &r); err != nil {
			t.Fatalf("Create %+v: %v", r, err)
		}
	}

	got, err := s.ListByNode(ctx, "n1")
	if err != nil {
		t.Fatalf("ListByNode: %v", err)
	}

	if len(got) != 2 {
		t.Fatalf("len: got %d, want the 2 replicas on n1", len(got))
	}

	for i := range got {
		if got[i].NodeName != "n1" {
			t.Errorf("ListByNode returned a replica on %q", got[i].NodeName)
		}
	}

	// A node nothing references answers empty, not an error: `node delete`
	// reads this to decide whether to refuse, and an error there is a
	// refusal the operator cannot clear.
	none, err := s.ListByNode(ctx, "ghost")
	if err != nil {
		t.Fatalf("ListByNode on an unreferenced node: %v", err)
	}

	if len(none) != 0 {
		t.Errorf("ListByNode on an unreferenced node returned %d replica(s)", len(none))
	}
}

func testResourceCreateDuplicate(t *testing.T, newStore Factory) {
	t.Helper()

	s := newStore(t).Resources()
	ctx := t.Context()
	r := apiv1.Resource{Name: "pvc-1", NodeName: "n1"}

	if err := s.Create(ctx, &r); err != nil {
		t.Fatalf("first: %v", err)
	}

	err := s.Create(ctx, &r)
	if !errors.Is(err, store.ErrAlreadyExists) {
		t.Errorf("dup: got %v, want ErrAlreadyExists", err)
	}
}

func testResourceListByDefinition(t *testing.T, newStore Factory) {
	t.Helper()

	s := newStore(t).Resources()
	ctx := t.Context()

	for _, r := range []apiv1.Resource{
		{Name: "pvc-1", NodeName: "n1"},
		{Name: "pvc-1", NodeName: "n2"},
		{Name: "pvc-2", NodeName: "n1"},
	} {
		if err := s.Create(ctx, &r); err != nil {
			t.Fatalf("Create %+v: %v", r, err)
		}
	}

	got, err := s.ListByDefinition(ctx, "pvc-1")
	if err != nil {
		t.Fatalf("ListByDefinition: %v", err)
	}

	if len(got) != 2 {
		t.Errorf("len: got %d, want 2", len(got))
	}
}

// testResourceDeleteIfTieBreaker pins the Bug 393 conditional-delete
// contract. It must behave identically on both the in-memory and the
// CRD-backed store: a witness row is reaped, a promoted (diskful) row is
// preserved, and a missing row is a benign no-op. This is the store-level
// half of the inactive-return-backfills-redundancy fix — the controller's
// removeWitnesses relies on it to never clobber a freshly-promoted
// backfill replica.
func testResourceDeleteIfTieBreaker(t *testing.T, newStore Factory) {
	t.Helper()

	t.Run("ReapsWitness", func(t *testing.T) {
		s := newStore(t).Resources()
		ctx := t.Context()

		if err := s.Create(ctx, &apiv1.Resource{
			Name: "pvc-1", NodeName: "n1",
			Flags: []string{apiv1.ResourceFlagDiskless, apiv1.ResourceFlagTieBreaker},
		}); err != nil {
			t.Fatalf("Create witness: %v", err)
		}

		deleted, err := s.DeleteIfTieBreaker(ctx, "pvc-1", "n1")
		if err != nil {
			t.Fatalf("DeleteIfTieBreaker: %v", err)
		}

		if !deleted {
			t.Errorf("witness must be reaped: got deleted=false")
		}

		if _, err := s.Get(ctx, "pvc-1", "n1"); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("witness survived: got %v, want ErrNotFound", err)
		}
	})

	t.Run("PreservesPromotedDiskful", func(t *testing.T) {
		s := newStore(t).Resources()
		ctx := t.Context()

		// A diskful replica that USED to be a witness but has since been
		// promoted (TIE_BREAKER stripped). It must never be reaped.
		if err := s.Create(ctx, &apiv1.Resource{
			Name: "pvc-1", NodeName: "n1",
			Props: map[string]string{"StorPoolName": "pool"},
		}); err != nil {
			t.Fatalf("Create diskful: %v", err)
		}

		deleted, err := s.DeleteIfTieBreaker(ctx, "pvc-1", "n1")
		if err != nil {
			t.Fatalf("DeleteIfTieBreaker: %v", err)
		}

		if deleted {
			t.Errorf("promoted diskful must NOT be reaped: got deleted=true")
		}

		if _, err := s.Get(ctx, "pvc-1", "n1"); err != nil {
			t.Errorf("promoted diskful clobbered: %v", err)
		}
	})

	t.Run("MissingIsNoOp", func(t *testing.T) {
		s := newStore(t).Resources()

		deleted, err := s.DeleteIfTieBreaker(t.Context(), "ghost", "n1")
		if err != nil {
			t.Errorf("DeleteIfTieBreaker(missing): got %v, want nil", err)
		}

		if deleted {
			t.Errorf("DeleteIfTieBreaker(missing): got deleted=true, want false")
		}
	})
}

// RunResourceDefinitionStore exercises every branch of
// store.ResourceDefinitionStore.
func RunResourceDefinitionStore(t *testing.T, newStore Factory) {
	t.Helper()

	t.Run("CaseVariantsOutsideRFC1123AreTwoDefinitions", func(t *testing.T) {
		testCaseVariantsOutsideRFC1123AreTwoDefinitions(t, newStore)
	})
	t.Run("AnySpellingAddressesOneDefinition", func(t *testing.T) {
		testAnySpellingAddressesOneDefinition(t, newStore)
	})
	t.Run("ListEmpty", func(t *testing.T) {
		got, err := newStore(t).ResourceDefinitions().List(t.Context())
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if got == nil || len(got) != 0 {
			t.Errorf("List: got %v, want empty non-nil", got)
		}
	})
	t.Run("CreateThenGet", func(t *testing.T) {
		s := newStore(t).ResourceDefinitions()
		ctx := t.Context()
		rd := apiv1.ResourceDefinition{
			Name:              "pvc-1",
			ExternalName:      "pvc-1",
			ResourceGroupName: "rg-1",
			Props:             map[string]string{"foo": "bar"},
		}
		if err := s.Create(ctx, &rd); err != nil {
			t.Fatalf("Create: %v", err)
		}
		got, err := s.Get(ctx, "pvc-1")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Name != "pvc-1" || got.ResourceGroupName != "rg-1" {
			t.Errorf("got %+v", got)
		}
	})
	t.Run("CreateDuplicate", func(t *testing.T) {
		s := newStore(t).ResourceDefinitions()
		ctx := t.Context()
		rd := apiv1.ResourceDefinition{Name: "pvc-1"}
		if err := s.Create(ctx, &rd); err != nil {
			t.Fatalf("first: %v", err)
		}
		err := s.Create(ctx, &rd)
		if !errors.Is(err, store.ErrAlreadyExists) {
			t.Errorf("dup: got %v, want ErrAlreadyExists", err)
		}
	})
	t.Run("CreateRefusedOverDrainingReplicas", func(t *testing.T) {
		testRDCreateRefusedOverDrainingReplicas(t, newStore)
	})
	t.Run("GetMissing", func(t *testing.T) {
		_, err := newStore(t).ResourceDefinitions().Get(t.Context(), "ghost")
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("got %v, want ErrNotFound", err)
		}
	})
	t.Run("DeleteMissing", func(t *testing.T) {
		err := newStore(t).ResourceDefinitions().Delete(t.Context(), "ghost")
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("got %v, want ErrNotFound", err)
		}
	})
	t.Run("DeleteRemoves", func(t *testing.T) {
		s := newStore(t).ResourceDefinitions()
		ctx := t.Context()
		if err := s.Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-1"}); err != nil {
			t.Fatalf("Create: %v", err)
		}
		if err := s.Delete(ctx, "pvc-1"); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		_, err := s.Get(ctx, "pvc-1")
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("post-delete Get: got %v, want ErrNotFound", err)
		}
	})
	// Update tests pin the props/layer-stack mutation path that the
	// REST PUT handler and the CSI layer_list pass-through depend on.
	// Both store implementations must round-trip the new spec verbatim.
	t.Run("UpdateMissing", func(t *testing.T) {
		err := newStore(t).ResourceDefinitions().
			Update(t.Context(), &apiv1.ResourceDefinition{Name: "ghost"})
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("Update missing: got %v, want ErrNotFound", err)
		}
	})
	// ListSorted pins lex ordering for /v1/resource-definitions —
	// linstor-csi's ControllerListVolumes pages over this and uses
	// the response order as its pagination cursor. Without sort,
	// successive paging tokens would skip / duplicate RDs.
	t.Run("ListSorted", func(t *testing.T) { testRDListSorted(t, newStore) })
	// Defensive nil-pointer guard. Both stores reject nil arguments on
	// Create/Update with a non-nil error rather than panicking — pin
	// the contract so a future caller that forgets to check can't
	// crash the controller process.
	t.Run("CreateNilArg", func(t *testing.T) {
		err := newStore(t).ResourceDefinitions().Create(t.Context(), nil)
		if err == nil {
			t.Errorf("Create(nil): want error, got nil")
		}
	})
	t.Run("UpdateNilArg", func(t *testing.T) {
		err := newStore(t).ResourceDefinitions().Update(t.Context(), nil)
		if err == nil {
			t.Errorf("Update(nil): want error, got nil")
		}
	})
	// Bug-021: nil = untouched / non-nil = replace / empty = clear.
	// See annotation_contract.go.
	t.Run("UpdateAnnotationContract", func(t *testing.T) { testRDUpdateAnnotationContract(t, newStore) })
	t.Run("UpdateKeepsADecidedLayerStack", func(t *testing.T) { testRDUpdateKeepsADecidedLayerStack(t, newStore) })
	t.Run("UpdateChangesProps", func(t *testing.T) {
		s := newStore(t).ResourceDefinitions()
		ctx := t.Context()
		if err := s.Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-1"}); err != nil {
			t.Fatalf("Create: %v", err)
		}
		err := s.Update(ctx, &apiv1.ResourceDefinition{
			Name:       "pvc-1",
			Props:      map[string]string{"k": "v"},
			LayerStack: []string{"DRBD", "STORAGE"},
		})
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
		got, err := s.Get(ctx, "pvc-1")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Props["k"] != "v" {
			t.Errorf("Props: got %v, want k=v", got.Props)
		}
		if len(got.LayerStack) != 2 || got.LayerStack[0] != "DRBD" {
			t.Errorf("LayerStack: got %v, want [DRBD STORAGE]", got.LayerStack)
		}
	})
}

// testRDUpdateKeepsADecidedLayerStack: a write-back of a copy read
// before the layer stack was pinned carries no stack. It must leave
// the pin in place, or the RD reconcile would decide again over a
// volume that may already hold data. Replacing a pinned stack with
// another non-empty one still goes through.
func testRDUpdateKeepsADecidedLayerStack(t *testing.T, newStore Factory) {
	t.Helper()
	s := newStore(t).ResourceDefinitions()
	ctx := t.Context()
	if err := s.Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-pin"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	stale, err := s.Get(ctx, "pvc-pin")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	pinned := stale
	pinned.LayerStack = []string{"DRBD", "LUKS", "STORAGE"}
	if err := s.Update(ctx, &pinned); err != nil {
		t.Fatalf("Update (pin): %v", err)
	}
	stale.Props = map[string]string{"k": "v"}
	if err := s.Update(ctx, &stale); err != nil {
		t.Fatalf("Update (stale write-back): %v", err)
	}
	got, err := s.Get(ctx, "pvc-pin")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !slices.Equal(got.LayerStack, []string{"DRBD", "LUKS", "STORAGE"}) {
		t.Errorf("LayerStack after a stale write-back: got %v, want [DRBD LUKS STORAGE]", got.LayerStack)
	}
	if got.Props["k"] != "v" {
		t.Errorf("Props: got %v, want the write-back's k=v", got.Props)
	}
	got.LayerStack = []string{"DRBD", "STORAGE"}
	if err := s.Update(ctx, &got); err != nil {
		t.Fatalf("Update (replace): %v", err)
	}
	got, err = s.Get(ctx, "pvc-pin")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !slices.Equal(got.LayerStack, []string{"DRBD", "STORAGE"}) {
		t.Errorf("LayerStack after a replace: got %v, want [DRBD STORAGE]", got.LayerStack)
	}
}

// RunResourceGroupStore exercises every branch of store.ResourceGroupStore.
func RunResourceGroupStore(t *testing.T, newStore Factory) {
	t.Helper()
	t.Run("ListEmpty", func(t *testing.T) { testRGListEmpty(t, newStore) })
	t.Run("CreateThenGet", func(t *testing.T) { testRGCreateThenGet(t, newStore) })
	t.Run("CreateDuplicate", func(t *testing.T) { testRGCreateDuplicate(t, newStore) })
	t.Run("GetMissing", func(t *testing.T) { testRGGetMissing(t, newStore) })
	t.Run("UpdateMissing", func(t *testing.T) { testRGUpdateMissing(t, newStore) })
	t.Run("UpdateChangesProps", func(t *testing.T) { testRGUpdateChangesProps(t, newStore) })
	t.Run("DeleteMissing", func(t *testing.T) { testRGDeleteMissing(t, newStore) })
	t.Run("DeleteRemoves", func(t *testing.T) { testRGDeleteRemoves(t, newStore) })
	t.Run("VolumeGroupsAndFilterRoundTrip", func(t *testing.T) {
		testRGVolumeGroupsAndFilterRoundTrip(t, newStore)
	})
	// ListSorted pins lex ordering for /v1/resource-groups — operator
	// tooling (`linstor rg list`) relies on stable order for diff
	// comparisons across deploys.
	t.Run("ListSorted", func(t *testing.T) { testRGListSorted(t, newStore) })
	t.Run("CreateNilArg", func(t *testing.T) { testRGCreateNilArg(t, newStore) })
	t.Run("UpdateNilArg", func(t *testing.T) { testRGUpdateNilArg(t, newStore) })
	// Bug-021: nil = untouched / non-nil = replace / empty = clear.
	// See annotation_contract.go.
	t.Run("UpdateAnnotationContract", func(t *testing.T) { testRGUpdateAnnotationContract(t, newStore) })
}

func testRGCreateNilArg(t *testing.T, newStore Factory) {
	t.Helper()

	err := newStore(t).ResourceGroups().Create(t.Context(), nil)
	if err == nil {
		t.Errorf("Create(nil): want error, got nil")
	}
}

func testRGUpdateNilArg(t *testing.T, newStore Factory) {
	t.Helper()

	err := newStore(t).ResourceGroups().Update(t.Context(), nil)
	if err == nil {
		t.Errorf("Update(nil): want error, got nil")
	}
}

func testRGListSorted(t *testing.T, newStore Factory) {
	s := newStore(t).ResourceGroups()
	ctx := t.Context()

	for _, name := range []string{"rg-zeta", "rg-alpha", "rg-mu"} {
		if err := s.Create(ctx, &apiv1.ResourceGroup{Name: name}); err != nil {
			t.Fatalf("Create %s: %v", name, err)
		}
	}

	got, err := s.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	want := []string{"rg-alpha", "rg-mu", "rg-zeta"}
	if len(got) != len(want) {
		t.Fatalf("len: got %d, want %d", len(got), len(want))
	}

	for i, w := range want {
		if got[i].Name != w {
			t.Errorf("[%d]: got %q, want %q", i, got[i].Name, w)
		}
	}
}

// testRGVolumeGroupsAndFilterRoundTrip exercises the rich CRD
// fields the existing CreateRoundTrip test doesn't touch:
// VolumeGroups (linstor `linstor rg vd c` template), and the
// less-common SelectFilter slices (NodeNameList, ReplicasOnSame /
// Different, NotPlaceWithRsc, ProviderList). Without round-trip
// pin a regression that dropped one of these on crdToWireRG would
// silently strip operator-supplied placement constraints.
func testRGVolumeGroupsAndFilterRoundTrip(t *testing.T, newStore Factory) {
	s := newStore(t).ResourceGroups()
	ctx := t.Context()

	rg := apiv1.ResourceGroup{
		Name:        "rg-rich",
		Description: "rich-fields round-trip",
		Props:       map[string]string{"DrbdOptions/Resource/quorum": "majority"},
		PeerSlots:   7,
		SelectFilter: apiv1.AutoSelectFilter{
			PlaceCount:           3,
			StoragePool:          "thin",
			StoragePoolList:      []string{"thin", "zfs"},
			NodeNameList:         []string{"n1", "n2"},
			ReplicasOnSame:       []string{"Aux/zone"},
			ReplicasOnDifferent:  []string{"Aux/rack"},
			NotPlaceWithRsc:      []string{"avoid-1"},
			NotPlaceWithRscRegex: "^scratch-",
			ProviderList:         []string{"LVM_THIN", "ZFS_THIN"},
			LayerStack:           []string{"DRBD", "STORAGE"},
			DisklessOnRemaining:  true,
		},
		VolumeGroups: []apiv1.VolumeGroup{
			{VolumeNumber: 0, Props: map[string]string{"foo": "vol0"}},
			{VolumeNumber: 1, Props: map[string]string{"foo": "vol1"}, Flags: []string{"GROSS_SIZE"}},
		},
	}

	if err := s.Create(ctx, &rg); err != nil {
		t.Fatalf("Create: %v", err)
	}

	got, err := s.Get(ctx, "rg-rich")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	if got.SelectFilter.PlaceCount != 3 {
		t.Errorf("PlaceCount: got %d, want 3", got.SelectFilter.PlaceCount)
	}

	if len(got.SelectFilter.NodeNameList) != 2 {
		t.Errorf("NodeNameList: got %v", got.SelectFilter.NodeNameList)
	}

	if got.SelectFilter.NotPlaceWithRscRegex != "^scratch-" {
		t.Errorf("NotPlaceWithRscRegex: got %q", got.SelectFilter.NotPlaceWithRscRegex)
	}

	if !got.SelectFilter.DisklessOnRemaining {
		t.Errorf("DisklessOnRemaining: got false, want true")
	}

	if len(got.VolumeGroups) != 2 {
		t.Fatalf("VolumeGroups: got %d, want 2", len(got.VolumeGroups))
	}

	if got.VolumeGroups[0].Props["foo"] != "vol0" || got.VolumeGroups[1].Props["foo"] != "vol1" {
		t.Errorf("VolumeGroup props lost: got %+v", got.VolumeGroups)
	}

	if len(got.VolumeGroups[1].Flags) != 1 || got.VolumeGroups[1].Flags[0] != "GROSS_SIZE" {
		t.Errorf("VolumeGroup flags lost: got %+v", got.VolumeGroups[1].Flags)
	}

	if got.PeerSlots != 7 {
		t.Errorf("PeerSlots: got %d, want 7", got.PeerSlots)
	}
}

func testRGListEmpty(t *testing.T, newStore Factory) {
	got, err := newStore(t).ResourceGroups().List(t.Context())
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	if got == nil || len(got) != 0 {
		t.Errorf("List: got %v, want empty non-nil", got)
	}
}

func testRGCreateThenGet(t *testing.T, newStore Factory) {
	s := newStore(t).ResourceGroups()
	ctx := t.Context()

	rg := apiv1.ResourceGroup{
		Name:        "rg-1",
		Description: "test",
		Props:       map[string]string{"DrbdOptions/auto-quorum": "io-error"},
		PeerSlots:   7,
		SelectFilter: apiv1.AutoSelectFilter{
			PlaceCount:  3,
			StoragePool: "pool",
		},
	}
	if err := s.Create(ctx, &rg); err != nil {
		t.Fatalf("Create: %v", err)
	}

	got, err := s.Get(ctx, "rg-1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	if got.Name != "rg-1" || got.Description != "test" || got.PeerSlots != 7 {
		t.Errorf("Get: got %+v", got)
	}

	if got.SelectFilter.PlaceCount != 3 || got.SelectFilter.StoragePool != "pool" {
		t.Errorf("SelectFilter: got %+v", got.SelectFilter)
	}
}

func testRGCreateDuplicate(t *testing.T, newStore Factory) {
	s := newStore(t).ResourceGroups()
	ctx := t.Context()

	rg := apiv1.ResourceGroup{Name: "rg-1"}
	if err := s.Create(ctx, &rg); err != nil {
		t.Fatalf("first Create: %v", err)
	}

	err := s.Create(ctx, &rg)
	if !errors.Is(err, store.ErrAlreadyExists) {
		t.Errorf("second Create: got %v, want ErrAlreadyExists", err)
	}
}

func testRGGetMissing(t *testing.T, newStore Factory) {
	_, err := newStore(t).ResourceGroups().Get(t.Context(), "ghost")
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Get missing: got %v, want ErrNotFound", err)
	}
}

func testRGUpdateMissing(t *testing.T, newStore Factory) {
	err := newStore(t).ResourceGroups().Update(t.Context(), &apiv1.ResourceGroup{Name: "ghost"})
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Update missing: got %v, want ErrNotFound", err)
	}
}

func testRGUpdateChangesProps(t *testing.T, newStore Factory) {
	s := newStore(t).ResourceGroups()
	ctx := t.Context()

	if err := s.Create(ctx, &apiv1.ResourceGroup{Name: "rg-1"}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	if err := s.Update(ctx, &apiv1.ResourceGroup{
		Name:  "rg-1",
		Props: map[string]string{"foo": "bar"},
	}); err != nil {
		t.Fatalf("Update: %v", err)
	}

	got, err := s.Get(ctx, "rg-1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	if got.Props["foo"] != "bar" {
		t.Errorf("Props[foo]: got %q, want bar", got.Props["foo"])
	}
}

func testRGDeleteMissing(t *testing.T, newStore Factory) {
	err := newStore(t).ResourceGroups().Delete(t.Context(), "ghost")
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Delete missing: got %v, want ErrNotFound", err)
	}
}

func testRGDeleteRemoves(t *testing.T, newStore Factory) {
	s := newStore(t).ResourceGroups()
	ctx := t.Context()

	if err := s.Create(ctx, &apiv1.ResourceGroup{Name: "rg-1"}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	if err := s.Delete(ctx, "rg-1"); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	_, err := s.Get(ctx, "rg-1")
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Get after Delete: got %v, want ErrNotFound", err)
	}
}

// RunStoragePoolStore exercises every branch of store.StoragePoolStore.
func RunStoragePoolStore(t *testing.T, newStore Factory) {
	t.Helper()
	t.Run("ListEmpty", func(t *testing.T) { testSPListEmpty(t, newStore) })
	t.Run("CreateRoundTrip", func(t *testing.T) { testSPCreateRoundTrip(t, newStore) })
	t.Run("CreateDuplicate", func(t *testing.T) { testSPCreateDuplicate(t, newStore) })
	t.Run("CreateSameNameDifferentNode", func(t *testing.T) { testSPCreateSameNameDifferentNode(t, newStore) })
	t.Run("GetMissing", func(t *testing.T) { testSPGetMissing(t, newStore) })
	t.Run("ListByNode", func(t *testing.T) { testSPListByNode(t, newStore) })
	t.Run("DeleteMissing", func(t *testing.T) { testSPDeleteMissing(t, newStore) })
	t.Run("DeleteRemoves", func(t *testing.T) { testSPDeleteRemoves(t, newStore) })
	t.Run("ListSorted", func(t *testing.T) { testSPListSorted(t, newStore) })
	// SetCapacity is the satellite's hot-path: ReportPoolCapacity gRPC
	// call lands here every reporting interval. Pinned across
	// implementations so InMemory and CRD stay behaviourally identical
	// when the autoplacer reads free/total figures.
	t.Run("SetCapacity", func(t *testing.T) { testSPSetCapacity(t, newStore) })
	t.Run("SetCapacityMissing", func(t *testing.T) { testSPSetCapacityMissing(t, newStore) })
	// Update is the path Hello's upsertPool uses on a re-Hello to
	// refresh provider_kind / props without losing capacity fields.
	t.Run("UpdateMissing", func(t *testing.T) { testSPUpdateMissing(t, newStore) })
	t.Run("UpdateChangesProps", func(t *testing.T) { testSPUpdateChangesProps(t, newStore) })
	// SharedSpaceID round-trip: pools physically backed by the same
	// LUN (SAN attached, EXOS) carry a non-empty SharedSpaceID. The
	// placer's pkg/placer.tryPlace rejects any candidate whose
	// SharedSpaceID matches an already-placed replica's pool — a
	// 2-replica RD must never land on two pools that share storage.
	// Without round-trip pin a regression dropping the field on
	// crdToWireStoragePool would silently disable shared-LUN anti-
	// affinity, making split-brain on a single-disk failure possible.
	t.Run("SharedSpaceIDRoundTrip", func(t *testing.T) {
		testSPSharedSpaceIDRoundTrip(t, newStore)
	})
	// The shared-LUN kinds (docs/shared-lun.md D2) keep their real kind
	// and space id through the store; only the REST wire maps them to
	// LVM / LVM_THIN. A store that flattened the kind would make every
	// guard that asks apiv1.IsSharedPoolKind see an ordinary LVM pool.
	t.Run("SharedKindRoundTrip", func(t *testing.T) {
		testSPSharedKindRoundTrip(t, newStore)
	})
	t.Run("CreateNilArg", func(t *testing.T) { testSPCreateNilArg(t, newStore) })
	t.Run("UpdateNilArg", func(t *testing.T) { testSPUpdateNilArg(t, newStore) })
}

func testSPSharedKindRoundTrip(t *testing.T, newStore Factory) {
	t.Helper()

	s := newStore(t).StoragePools()
	ctx := t.Context()

	for pool, kind := range map[string]string{
		"san":      apiv1.StoragePoolKindSharedLVM,
		"san-thin": apiv1.StoragePoolKindSharedLVMQcow2,
	} {
		err := s.Create(ctx, &apiv1.StoragePool{
			StoragePoolName: pool,
			NodeName:        "n1",
			ProviderKind:    kind,
			SharedSpaceID:   "san-a",
			Props:           map[string]string{"StorDriver/LvmVg": "san_a"},
		})
		if err != nil {
			t.Fatalf("Create %s: %v", kind, err)
		}

		got, err := s.Get(ctx, "n1", pool)
		if err != nil {
			t.Fatalf("Get %s: %v", kind, err)
		}

		if got.ProviderKind != kind || got.SharedSpaceID != "san-a" || got.FreeSpaceMgrName != "san-a" {
			t.Errorf("%s round-trip: kind %q space %q free_space_mgr_name %q",
				kind, got.ProviderKind, got.SharedSpaceID, got.FreeSpaceMgrName)
		}
	}
}

func testSPCreateNilArg(t *testing.T, newStore Factory) {
	t.Helper()

	err := newStore(t).StoragePools().Create(t.Context(), nil)
	if err == nil {
		t.Errorf("Create(nil): want error, got nil")
	}
}

func testSPUpdateNilArg(t *testing.T, newStore Factory) {
	t.Helper()

	err := newStore(t).StoragePools().Update(t.Context(), nil)
	if err == nil {
		t.Errorf("Update(nil): want error, got nil")
	}
}

func testSPSharedSpaceIDRoundTrip(t *testing.T, newStore Factory) {
	s := newStore(t).StoragePools()
	ctx := t.Context()

	// Use LVM_THIN (in the CRD enum) with a SharedSpaceID set —
	// the unit test cares about the field round-trip, not the
	// provider class. SAN-attached LVM-thin (DRBD's external
	// metadata over a shared SAN volume) is a real combination.
	if err := s.Create(ctx, &apiv1.StoragePool{
		StoragePoolName: "san-thin",
		NodeName:        "n1",
		ProviderKind:    "LVM_THIN",
		SharedSpaceID:   "san-rack-1-controller-a",
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	got, err := s.Get(ctx, "n1", "san-thin")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	if got.SharedSpaceID != "san-rack-1-controller-a" {
		t.Errorf("SharedSpaceID lost: got %q", got.SharedSpaceID)
	}
}

func testSPUpdateMissing(t *testing.T, newStore Factory) {
	err := newStore(t).StoragePools().Update(t.Context(), &apiv1.StoragePool{
		StoragePoolName: "ghost",
		NodeName:        "n1",
	})
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Update missing: got %v, want ErrNotFound", err)
	}
}

func testSPUpdateChangesProps(t *testing.T, newStore Factory) {
	s := newStore(t).StoragePools()
	ctx := t.Context()

	if err := s.Create(ctx, &apiv1.StoragePool{
		StoragePoolName: "thin",
		NodeName:        "n1",
		ProviderKind:    "LVM_THIN",
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	err := s.Update(ctx, &apiv1.StoragePool{
		StoragePoolName: "thin",
		NodeName:        "n1",
		ProviderKind:    "LVM_THIN",
		Props:           map[string]string{"k": "v"},
	})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}

	got, err := s.Get(ctx, "n1", "thin")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	if got.Props["k"] != "v" {
		t.Errorf("Props: got %v, want k=v", got.Props)
	}
}

func testSPSetCapacity(t *testing.T, newStore Factory) {
	s := newStore(t).StoragePools()
	ctx := t.Context()

	pool := apiv1.StoragePool{
		StoragePoolName: "thin",
		NodeName:        "n1",
		ProviderKind:    "LVM_THIN",
	}
	if err := s.Create(ctx, &pool); err != nil {
		t.Fatalf("Create: %v", err)
	}

	err := s.SetCapacity(ctx, "n1", "thin", 500_000, 1_000_000, true)
	if err != nil {
		t.Fatalf("SetCapacity: %v", err)
	}

	got, err := s.Get(ctx, "n1", "thin")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	if got.FreeCapacity != 500_000 || got.TotalCapacity != 1_000_000 {
		t.Errorf("capacity: got free=%d total=%d, want 500000/1000000",
			got.FreeCapacity, got.TotalCapacity)
	}

	if !got.SupportsSnapshot {
		t.Errorf("SupportsSnapshot: got false, want true")
	}
}

func testSPSetCapacityMissing(t *testing.T, newStore Factory) {
	s := newStore(t).StoragePools()
	err := s.SetCapacity(t.Context(), "n1", "missing", 0, 0, false)
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("SetCapacity on missing pool: got %v, want ErrNotFound", err)
	}
}

// --- NodeStore branches ---

func testNodeListEmpty(t *testing.T, newStore Factory) {
	got, err := newStore(t).Nodes().List(t.Context())
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	if got == nil {
		t.Errorf("List returned nil, want empty slice")
	}

	if len(got) != 0 {
		t.Errorf("len: got %d, want 0", len(got))
	}
}

func testNodeCreateThenGet(t *testing.T, newStore Factory) {
	s := newStore(t).Nodes()

	n := apiv1.Node{Name: "alpha", Type: apiv1.NodeTypeSatellite}
	if err := s.Create(t.Context(), &n); err != nil {
		t.Fatalf("Create: %v", err)
	}

	got, err := s.Get(t.Context(), "alpha")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	if got.Name != "alpha" || got.Type != apiv1.NodeTypeSatellite {
		t.Errorf("Get: got name=%q type=%q, want alpha/SATELLITE", got.Name, got.Type)
	}
}

func testNodeCreateDuplicate(t *testing.T, newStore Factory) {
	s := newStore(t).Nodes()
	ctx := t.Context()

	n := apiv1.Node{Name: "alpha", Type: apiv1.NodeTypeSatellite}
	if err := s.Create(ctx, &n); err != nil {
		t.Fatalf("first Create: %v", err)
	}

	err := s.Create(ctx, &n)
	if !errors.Is(err, store.ErrAlreadyExists) {
		t.Errorf("second Create: got %v, want ErrAlreadyExists", err)
	}
}

func testNodeGetMissing(t *testing.T, newStore Factory) {
	_, err := newStore(t).Nodes().Get(t.Context(), "ghost")
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Get missing: got %v, want ErrNotFound", err)
	}
}

func testNodeUpdateMissing(t *testing.T, newStore Factory) {
	err := newStore(t).Nodes().Update(t.Context(), &apiv1.Node{Name: "ghost"})
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Update missing: got %v, want ErrNotFound", err)
	}
}

func testNodeUpdateChangesProps(t *testing.T, newStore Factory) {
	s := newStore(t).Nodes()
	ctx := t.Context()

	if err := s.Create(ctx, &apiv1.Node{
		Name: "n1",
		Type: apiv1.NodeTypeSatellite,
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	if err := s.Update(ctx, &apiv1.Node{
		Name:  "n1",
		Type:  apiv1.NodeTypeSatellite,
		Props: map[string]string{"foo": "bar"},
	}); err != nil {
		t.Fatalf("Update: %v", err)
	}

	got, err := s.Get(ctx, "n1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	if got.Props["foo"] != "bar" {
		t.Errorf("Props[foo]: got %q, want %q", got.Props["foo"], "bar")
	}
}

func testNodeDeleteMissing(t *testing.T, newStore Factory) {
	err := newStore(t).Nodes().Delete(t.Context(), "ghost")
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Delete missing: got %v, want ErrNotFound", err)
	}
}

func testNodeDeleteRemoves(t *testing.T, newStore Factory) {
	s := newStore(t).Nodes()
	ctx := t.Context()

	if err := s.Create(ctx, &apiv1.Node{Name: "n1", Type: apiv1.NodeTypeSatellite}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	if err := s.Delete(ctx, "n1"); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	_, err := s.Get(ctx, "n1")
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Get after Delete: got %v, want ErrNotFound", err)
	}

	list, err := s.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	if len(list) != 0 {
		t.Errorf("List after Delete: got %d, want 0", len(list))
	}
}

func testNodeListSorted(t *testing.T, newStore Factory) {
	s := newStore(t).Nodes()
	ctx := t.Context()

	for _, name := range []string{"charlie", "alpha", "bravo"} {
		if err := s.Create(ctx, &apiv1.Node{Name: name, Type: apiv1.NodeTypeSatellite}); err != nil {
			t.Fatalf("Create %q: %v", name, err)
		}
	}

	got, err := s.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	want := []string{"alpha", "bravo", "charlie"}
	if len(got) != len(want) {
		t.Fatalf("len: got %d, want %d", len(got), len(want))
	}

	for i, w := range want {
		if got[i].Name != w {
			t.Errorf("[%d]: got %q, want %q", i, got[i].Name, w)
		}
	}
}

// --- StoragePoolStore branches ---

func testSPListEmpty(t *testing.T, newStore Factory) {
	got, err := newStore(t).StoragePools().List(t.Context())
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	if got == nil || len(got) != 0 {
		t.Errorf("List: got %v, want empty non-nil", got)
	}
}

func testSPCreateRoundTrip(t *testing.T, newStore Factory) {
	s := newStore(t).StoragePools()
	ctx := t.Context()

	sp := apiv1.StoragePool{
		StoragePoolName: "pool",
		NodeName:        "n1",
		ProviderKind:    apiv1.StoragePoolKindFileThin,
	}
	if err := s.Create(ctx, &sp); err != nil {
		t.Fatalf("Create: %v", err)
	}

	got, err := s.Get(ctx, "n1", "pool")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	if got.StoragePoolName != "pool" || got.NodeName != "n1" {
		t.Errorf("Get: got %s/%s, want n1/pool", got.NodeName, got.StoragePoolName)
	}

	if got.ProviderKind != apiv1.StoragePoolKindFileThin {
		t.Errorf("ProviderKind: got %q", got.ProviderKind)
	}
}

func testSPCreateDuplicate(t *testing.T, newStore Factory) {
	s := newStore(t).StoragePools()
	ctx := t.Context()

	sp := apiv1.StoragePool{StoragePoolName: "pool", NodeName: "n1", ProviderKind: apiv1.StoragePoolKindFile}
	if err := s.Create(ctx, &sp); err != nil {
		t.Fatalf("first Create: %v", err)
	}

	err := s.Create(ctx, &sp)
	if !errors.Is(err, store.ErrAlreadyExists) {
		t.Errorf("second Create: got %v, want ErrAlreadyExists", err)
	}
}

func testSPCreateSameNameDifferentNode(t *testing.T, newStore Factory) {
	s := newStore(t).StoragePools()
	ctx := t.Context()

	if err := s.Create(ctx, &apiv1.StoragePool{
		StoragePoolName: "pool", NodeName: "n1", ProviderKind: apiv1.StoragePoolKindFile,
	}); err != nil {
		t.Fatalf("Create n1: %v", err)
	}

	if err := s.Create(ctx, &apiv1.StoragePool{
		StoragePoolName: "pool", NodeName: "n2", ProviderKind: apiv1.StoragePoolKindFile,
	}); err != nil {
		t.Errorf("Create n2: got %v, want nil", err)
	}

	all, err := s.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	if len(all) != 2 {
		t.Errorf("List len: got %d, want 2", len(all))
	}
}

func testSPGetMissing(t *testing.T, newStore Factory) {
	_, err := newStore(t).StoragePools().Get(t.Context(), "ghost", "pool")
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Get missing: got %v, want ErrNotFound", err)
	}
}

func testSPListByNode(t *testing.T, newStore Factory) {
	s := newStore(t).StoragePools()
	ctx := t.Context()

	for _, sp := range []apiv1.StoragePool{
		{StoragePoolName: "p1", NodeName: "n1", ProviderKind: apiv1.StoragePoolKindFile},
		{StoragePoolName: "p2", NodeName: "n1", ProviderKind: apiv1.StoragePoolKindFile},
		{StoragePoolName: "p3", NodeName: "n2", ProviderKind: apiv1.StoragePoolKindFile},
	} {
		if err := s.Create(ctx, &sp); err != nil {
			t.Fatalf("Create %s/%s: %v", sp.NodeName, sp.StoragePoolName, err)
		}
	}

	got, err := s.ListByNode(ctx, "n1")
	if err != nil {
		t.Fatalf("ListByNode: %v", err)
	}

	if len(got) != 2 {
		t.Errorf("ListByNode n1 len: got %d, want 2", len(got))
	}

	for _, sp := range got {
		if sp.NodeName != "n1" {
			t.Errorf("returned pool from %q (want n1)", sp.NodeName)
		}
	}

	got, err = s.ListByNode(ctx, "ghost")
	if err != nil {
		t.Fatalf("ListByNode ghost: %v", err)
	}

	if got == nil || len(got) != 0 {
		t.Errorf("ListByNode ghost: got %v, want empty", got)
	}
}

func testSPDeleteMissing(t *testing.T, newStore Factory) {
	err := newStore(t).StoragePools().Delete(t.Context(), "ghost", "pool")
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Delete missing: got %v, want ErrNotFound", err)
	}
}

func testSPDeleteRemoves(t *testing.T, newStore Factory) {
	s := newStore(t).StoragePools()
	ctx := t.Context()

	if err := s.Create(ctx, &apiv1.StoragePool{
		StoragePoolName: "p1", NodeName: "n1", ProviderKind: apiv1.StoragePoolKindFile,
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	if err := s.Delete(ctx, "n1", "p1"); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	_, err := s.Get(ctx, "n1", "p1")
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Get after Delete: got %v, want ErrNotFound", err)
	}

	all, err := s.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	if len(all) != 0 {
		t.Errorf("List after Delete: got %d, want 0", len(all))
	}
}

func testSPListSorted(t *testing.T, newStore Factory) {
	s := newStore(t).StoragePools()
	ctx := t.Context()

	for _, sp := range []apiv1.StoragePool{
		{StoragePoolName: "p2", NodeName: "n2", ProviderKind: apiv1.StoragePoolKindFile},
		{StoragePoolName: "p1", NodeName: "n1", ProviderKind: apiv1.StoragePoolKindFile},
		{StoragePoolName: "p2", NodeName: "n1", ProviderKind: apiv1.StoragePoolKindFile},
		{StoragePoolName: "p1", NodeName: "n2", ProviderKind: apiv1.StoragePoolKindFile},
	} {
		if err := s.Create(ctx, &sp); err != nil {
			t.Fatalf("Create: %v", err)
		}
	}

	got, err := s.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}

	wantOrder := [][2]string{
		{"n1", "p1"},
		{"n1", "p2"},
		{"n2", "p1"},
		{"n2", "p2"},
	}

	if len(got) != len(wantOrder) {
		t.Fatalf("len: got %d, want %d", len(got), len(wantOrder))
	}

	for i, want := range wantOrder {
		if got[i].NodeName != want[0] || got[i].StoragePoolName != want[1] {
			t.Errorf("[%d]: got %s/%s, want %s/%s",
				i, got[i].NodeName, got[i].StoragePoolName, want[0], want[1])
		}
	}
}

// trueBool returns *bool pointing at true. Used by SetState tests
// after ResourceState.InUse became a *bool (tri-state: nil = not yet
// observed, false = Secondary, true = Primary).
func trueBool() *bool {
	v := true

	return &v
}

// testVolumeDefinitionListFolds asks for a definition's volumes under a
// spelling it is not stored under, in both directions. The lookup side is
// folded either way, so only a definition stored in mixed case and asked for in
// the canonical spelling tells whether the stored side folds too: that is the
// replica naming a definition `pvc-mixed` whose object was written `PVC-Mixed`.
func testVolumeDefinitionListFolds(t *testing.T, newStore Factory) {
	t.Helper()

	for _, tc := range []struct{ stored, asked string }{
		{stored: "PVC-Fold-Stored", asked: "pvc-fold-stored"},
		{stored: "pvc-fold-asked", asked: "PVC-Fold-Asked"},
	} {
		s := newStore(t)
		ctx := t.Context()

		seedRD(t, s, tc.stored)

		if err := s.VolumeDefinitions().Create(ctx, tc.stored,
			&apiv1.VolumeDefinition{VolumeNumber: 0, SizeKib: 1024 * 1024}); err != nil {
			t.Fatalf("Create under %q: %v", tc.stored, err)
		}

		got, err := s.VolumeDefinitions().List(ctx, tc.asked)
		if err != nil {
			t.Fatalf("List %q stored as %q: %v", tc.asked, tc.stored, err)
		}

		if len(got) != 1 {
			t.Errorf("List %q stored as %q returned %d volume(s), want 1", tc.asked, tc.stored, len(got))
		}
	}
}

func testReferencesOnNodeUnderTheRegisteredSpelling(t *testing.T, newStore Factory) {
	t.Helper()

	s := newStore(t)
	ctx := t.Context()

	if err := s.Nodes().Create(ctx, &apiv1.Node{Name: "NODE-REG", Type: "SATELLITE"}); err != nil {
		t.Fatalf("Create node: %v", err)
	}

	if err := s.Resources().Create(ctx, &apiv1.Resource{Name: "pvc-reg", NodeName: "NODE-REG"}); err != nil {
		t.Fatalf("Create replica: %v", err)
	}

	if err := s.StoragePools().Create(ctx, &apiv1.StoragePool{
		StoragePoolName: "pool-reg", NodeName: "NODE-REG", ProviderKind: apiv1.StoragePoolKindFile,
	}); err != nil {
		t.Fatalf("Create pool: %v", err)
	}

	replicas, pools, err := store.ReferencesOnNode(ctx, s, "node-reg")
	if err != nil {
		t.Fatalf("ReferencesOnNode: %v", err)
	}

	if len(replicas) != 1 || len(pools) != 1 {
		t.Errorf("ReferencesOnNode typed lowercase found %d replica(s) and %d pool(s), want 1 "+
			"and 1: the refusal would pass and the node would go with both on it",
			len(replicas), len(pools))
	}

	if err := store.CascadeOrphansForLostNode(ctx, s, "node-reg"); err != nil {
		t.Fatalf("CascadeOrphansForLostNode: %v", err)
	}

	left, err := s.Resources().ListByNode(ctx, "NODE-REG")
	if err != nil {
		t.Fatalf("ListByNode replicas: %v", err)
	}

	leftPools, err := s.StoragePools().ListByNode(ctx, "NODE-REG")
	if err != nil {
		t.Fatalf("ListByNode pools: %v", err)
	}

	if len(left) != 0 || len(leftPools) != 0 {
		t.Errorf("the lost-node cascade typed lowercase left %d replica(s) and %d pool(s) "+
			"pointing at the node", len(left), len(leftPools))
	}
}

func testReferencesOnNodeUnderAnotherSpelling(t *testing.T, newStore Factory) {
	t.Helper()

	s := newStore(t)
	ctx := t.Context()

	if err := s.Resources().Create(ctx, &apiv1.Resource{Name: "pvc-ref", NodeName: "node-ref"}); err != nil {
		t.Fatalf("Create replica: %v", err)
	}

	replicas, _, err := store.ReferencesOnNode(ctx, s, "NODE-REF")
	if err != nil {
		t.Fatalf("ReferencesOnNode: %v", err)
	}

	if len(replicas) != 1 {
		t.Errorf("ReferencesOnNode under another spelling found %d replica(s), want 1 — "+
			"the refusal would pass and the node would go with a replica on it", len(replicas))
	}
}

// testAnySpellingAddressesOneNode: a node is addressed by the key of its name.
func testAnySpellingAddressesOneNode(t *testing.T, newStore Factory) {
	t.Helper()

	s := newStore(t)
	ctx := t.Context()

	if err := s.Nodes().Create(ctx, &apiv1.Node{Name: "node-1", Type: apiv1.NodeTypeSatellite}); err != nil {
		t.Fatalf("Create node-1: %v", err)
	}

	if _, err := s.Nodes().Get(ctx, "Node-1"); err != nil {
		t.Errorf("Get Node-1 after Create node-1: %v", err)
	}

	if err := s.Nodes().Create(ctx, &apiv1.Node{Name: "Node-1", Type: apiv1.NodeTypeSatellite}); !errors.Is(err, store.ErrAlreadyExists) {
		t.Errorf("Create Node-1 over node-1 = %v, want ErrAlreadyExists", err)
	}
}

// testRDCreateRefusedOverDrainingReplicas: a definition deleted while one of
// its nodes is down leaves that node's replica draining under the name. A new
// definition of the same name is refused until it is gone, as LINSTOR, which
// keeps the old definition until then, refuses it; a replica that is not
// being deleted does not hold the name.
func testRDCreateRefusedOverDrainingReplicas(t *testing.T, newStore Factory) {
	t.Helper()

	s := newStore(t)
	ctx := t.Context()

	if err := s.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-d"}); err != nil {
		t.Fatalf("Create definition: %v", err)
	}

	draining := apiv1.Resource{Name: "pvc-d", NodeName: "node-down", Flags: []string{apiv1.ResourceFlagDelete}}
	if err := s.Resources().Create(ctx, &draining); err != nil {
		t.Fatalf("Create draining replica: %v", err)
	}

	if err := s.Resources().Create(ctx, &apiv1.Resource{Name: "pvc-d", NodeName: "node-up"}); err != nil {
		t.Fatalf("Create orphan replica: %v", err)
	}

	if err := s.ResourceDefinitions().Delete(ctx, "pvc-d"); err != nil {
		t.Fatalf("Delete definition: %v", err)
	}

	err := s.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-d"})
	if !errors.Is(err, store.ErrDefinitionReplicasDraining) || !errors.Is(err, store.ErrAlreadyExists) {
		t.Fatalf("Create over a draining replica = %v, want ErrDefinitionReplicasDraining and ErrAlreadyExists", err)
	}

	if !strings.Contains(err.Error(), "node-down") || strings.Contains(err.Error(), "node-up") {
		t.Errorf("refusal %q should name the draining replica's node and only it", err)
	}

	if _, getErr := s.ResourceDefinitions().Get(ctx, "pvc-d"); !errors.Is(getErr, store.ErrNotFound) {
		t.Errorf("Get after the refused create = %v, want ErrNotFound", getErr)
	}

	if err := s.Resources().Delete(ctx, "pvc-d", "node-down"); err != nil {
		t.Fatalf("Delete draining replica: %v", err)
	}

	if err := s.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-d"}); err != nil {
		t.Errorf("Create once the draining replica is gone: %v", err)
	}
}

// testAnySpellingAddressesOneReplica: a replica is addressed by the keys of
// its definition's and its node's names.
func testAnySpellingAddressesOneReplica(t *testing.T, newStore Factory) {
	t.Helper()

	s := newStore(t)
	ctx := t.Context()

	if err := s.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-x"}); err != nil {
		t.Fatalf("Create definition: %v", err)
	}

	if err := s.Resources().Create(ctx, &apiv1.Resource{Name: "pvc-x", NodeName: "node-1"}); err != nil {
		t.Fatalf("Create replica: %v", err)
	}

	if _, err := s.Resources().Get(ctx, "Pvc-X", "Node-1"); err != nil {
		t.Errorf("Get Pvc-X on Node-1 after Create pvc-x on node-1: %v", err)
	}

	if err := s.Resources().Create(ctx, &apiv1.Resource{Name: "PVC-X", NodeName: "NODE-1"}); !errors.Is(err, store.ErrAlreadyExists) {
		t.Errorf("Create PVC-X on NODE-1 over it = %v, want ErrAlreadyExists", err)
	}
}

// testAnySpellingAddressesOneSnapshot: a snapshot is addressed by the key of
// its definition's and its own names joined, which is its CR name in the
// Kubernetes store. Inside RFC 1123 every spelling of either is one snapshot.
func testAnySpellingAddressesOneSnapshot(t *testing.T, newStore Factory) {
	t.Helper()

	s := newStore(t)
	ctx := t.Context()

	if err := s.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-x"}); err != nil {
		t.Fatalf("Create definition: %v", err)
	}

	if err := s.Snapshots().Create(ctx, &apiv1.Snapshot{Name: "snap-1", ResourceName: "pvc-x", Nodes: []string{"n1"}}); err != nil {
		t.Fatalf("Create snapshot: %v", err)
	}

	if _, err := s.Snapshots().Get(ctx, "PVC-X", "Snap-1"); err != nil {
		t.Errorf("Get PVC-X/Snap-1 after Create pvc-x/snap-1: %v", err)
	}

	err := s.Snapshots().Create(ctx, &apiv1.Snapshot{Name: "SNAP-1", ResourceName: "Pvc-X", Nodes: []string{"n1"}})
	if !errors.Is(err, store.ErrAlreadyExists) {
		t.Errorf("Create Pvc-X/SNAP-1 over it = %v, want ErrAlreadyExists", err)
	}

	if err := s.Snapshots().Delete(ctx, "pvc-X", "snap-1"); err != nil {
		t.Fatalf("Delete pvc-X/snap-1: %v", err)
	}

	if _, err := s.Snapshots().Get(ctx, "pvc-x", "snap-1"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Get pvc-x/snap-1 after the delete = %v, want ErrNotFound", err)
	}
}

// testAnySpellingAddressesOneDefinition: a definition is addressed by the key
// of its name (naming.Key), in every store. Created as pvc-x it is found as
// Pvc-X, updated and deleted as PVC-X, and a create of Pvc-X while it exists
// conflicts.
func testAnySpellingAddressesOneDefinition(t *testing.T, newStore Factory) {
	t.Helper()

	s := newStore(t)
	ctx := t.Context()

	if err := s.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-x"}); err != nil {
		t.Fatalf("Create pvc-x: %v", err)
	}

	if _, err := s.ResourceDefinitions().Get(ctx, "Pvc-X"); err != nil {
		t.Errorf("Get Pvc-X after Create pvc-x: %v", err)
	}

	if err := s.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "Pvc-X"}); !errors.Is(err, store.ErrAlreadyExists) {
		t.Errorf("Create Pvc-X over pvc-x = %v, want ErrAlreadyExists", err)
	}

	if err := s.ResourceDefinitions().Delete(ctx, "PVC-X"); err != nil {
		t.Fatalf("Delete PVC-X: %v", err)
	}

	if _, err := s.ResourceDefinitions().Get(ctx, "pvc-x"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Get pvc-x after Delete PVC-X = %v, want ErrNotFound", err)
	}
}

// testCaseVariantsOutsideRFC1123AreTwoDefinitions: a name outside RFC 1123 is
// keyed by a hash of the name as given (naming.Key), so My_Res and my_res are
// two definitions in every store.
func testCaseVariantsOutsideRFC1123AreTwoDefinitions(t *testing.T, newStore Factory) {
	t.Helper()

	s := newStore(t)
	ctx := t.Context()

	for _, rd := range []string{"My_Res", "my_res"} {
		if err := s.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: rd, Props: map[string]string{"Aux/spelling": rd}}); err != nil {
			t.Fatalf("Create definition %q: %v", rd, err)
		}
	}

	for _, rd := range []string{"My_Res", "my_res"} {
		got, err := s.ResourceDefinitions().Get(ctx, rd)
		if err != nil {
			t.Fatalf("Get %q: %v", rd, err)
		}

		if got.Props["Aux/spelling"] != rd {
			t.Errorf("Get %q returned the definition created as %q", rd, got.Props["Aux/spelling"])
		}
	}
}

func testChildrenOfDefinitionUnderAnySpelling(t *testing.T, newStore Factory) {
	t.Helper()

	s := newStore(t)
	ctx := t.Context()

	if err := s.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "Pvc-Mix"}); err != nil {
		t.Fatalf("Create definition: %v", err)
	}

	// Written in a spelling other than the definition's own.
	if err := s.Resources().Create(ctx, &apiv1.Resource{Name: "PVC-MIX", NodeName: "n1"}); err != nil {
		t.Fatalf("Create replica: %v", err)
	}

	if err := s.Snapshots().Create(ctx, &apiv1.Snapshot{
		Name: "snap-mix", ResourceName: "PVC-MIX", Nodes: []string{"n1"},
	}); err != nil {
		t.Fatalf("Create snapshot: %v", err)
	}

	for _, asked := range []string{"Pvc-Mix", "pvc-mix", "PVC-MIX"} {
		replicas, err := s.Resources().ListByDefinition(ctx, asked)
		if err != nil {
			t.Fatalf("ListByDefinition %q: %v", asked, err)
		}

		if len(replicas) != 1 {
			t.Errorf("ListByDefinition %q found %d replica(s), want 1", asked, len(replicas))
		}

		snaps, err := s.Snapshots().ListByDefinition(ctx, asked)
		if err != nil {
			t.Fatalf("Snapshots ListByDefinition %q: %v", asked, err)
		}

		if len(snaps) != 1 {
			t.Errorf("Snapshots ListByDefinition %q found %d snapshot(s), want 1", asked, len(snaps))
		}
	}
}

func testListByNodeUnderAnySpelling(t *testing.T, newStore Factory) {
	t.Helper()

	s := newStore(t)
	ctx := t.Context()

	if err := s.Nodes().Create(ctx, &apiv1.Node{Name: "Node-Mix", Type: "SATELLITE"}); err != nil {
		t.Fatalf("Create node: %v", err)
	}

	// Written in a spelling other than the node's own.
	if err := s.Resources().Create(ctx, &apiv1.Resource{Name: "pvc-node-mix", NodeName: "NODE-MIX"}); err != nil {
		t.Fatalf("Create replica: %v", err)
	}

	for _, asked := range []string{"Node-Mix", "node-mix", "NODE-MIX"} {
		got, err := s.Resources().ListByNode(ctx, asked)
		if err != nil {
			t.Fatalf("ListByNode %q: %v", asked, err)
		}

		if len(got) != 1 {
			t.Errorf("ListByNode %q found %d replica(s), want 1", asked, len(got))
		}
	}
}

// testResourceDeleteDropsConnectionProps pins that a replica delete takes
// the resource-connection props of its node along, on whichever path it
// runs (CLI, lost-node cascade, tiebreaker reap), not only on the REST
// one: a replica created on the node later must not inherit a stale
// allow-two-primaries. The connections of the other nodes stay.
func testResourceDeleteDropsConnectionProps(t *testing.T, newStore Factory) {
	t.Helper()

	st := newStore(t)
	ctx := t.Context()

	ab := apiv1.ResourceConnectionPropKey("n1", "n2", "DrbdOptions/Net/allow-two-primaries")
	ac := apiv1.ResourceConnectionPropKey("n1", "n3", "DrbdOptions/Net/protocol")
	bc := apiv1.ResourceConnectionPropKey("n2", "n3", "DrbdOptions/Net/protocol")

	err := st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{
		Name:  "pvc-conn",
		Props: map[string]string{ab: "yes", ac: "C", bc: "C", "DrbdOptions/Net/protocol": "A"},
	})
	if err != nil {
		t.Fatalf("seed RD: %v", err)
	}

	for _, node := range []string{"n1", "n2", "n3"} {
		flags := []string{}
		if node == "n3" {
			flags = []string{apiv1.ResourceFlagDiskless, apiv1.ResourceFlagTieBreaker}
		}

		err = st.Resources().Create(ctx, &apiv1.Resource{Name: "pvc-conn", NodeName: node, Flags: flags})
		if err != nil {
			t.Fatalf("seed replica on %s: %v", node, err)
		}
	}

	if err = st.Resources().Delete(ctx, "pvc-conn", "n2"); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	waitForProps(t, st, "pvc-conn", map[string]string{ac: "C", "DrbdOptions/Net/protocol": "A"})

	reaped, err := st.Resources().DeleteIfTieBreaker(ctx, "pvc-conn", "n3")
	if err != nil || !reaped {
		t.Fatalf("DeleteIfTieBreaker: %v, %v", reaped, err)
	}

	waitForProps(t, st, "pvc-conn", map[string]string{"DrbdOptions/Net/protocol": "A"})
}

// waitForProps polls the definition until its props are want: a
// Kubernetes-backed store reads through an informer cache.
func waitForProps(t *testing.T, st store.Store, rdName string, want map[string]string) {
	t.Helper()

	var got map[string]string

	for range 100 {
		rd, err := st.ResourceDefinitions().Get(t.Context(), rdName)
		if err != nil {
			t.Fatalf("Get RD: %v", err)
		}

		got = rd.Props
		if maps.Equal(got, want) {
			return
		}

		time.Sleep(50 * time.Millisecond)
	}

	t.Fatalf("RD props\n got %v\nwant %v", got, want)
}

// testSnapshotPatchOwnedProps pins PatchOwnedSnapshotProps: it writes the
// props of the snapshot the owner names, by UID or by group id, and over any
// other one under the name answers ErrNotOwned without running mutate; it
// answers the UID of the snapshot it wrote.
func testSnapshotPatchOwnedProps(t *testing.T, newStore Factory) {
	t.Helper()

	s := newStore(t).Snapshots()
	ctx := t.Context()

	snap := apiv1.Snapshot{Name: "s1", ResourceName: "pvc-1", GroupID: "mine"}
	if err := s.Create(ctx, &snap); err != nil {
		t.Fatalf("Create: %v", err)
	}

	set := func(key string) func(map[string]string) error {
		return func(props map[string]string) error {
			props[key] = "x"

			return nil
		}
	}

	for _, owner := range []store.SnapshotOwner{{UID: "another"}, {GroupID: "theirs"}, {}} {
		_, err := s.PatchOwnedSnapshotProps(ctx, "pvc-1", "s1", owner, set("not-mine"))
		if !errors.Is(err, store.ErrNotOwned) {
			t.Errorf("owner %+v: got %v, want ErrNotOwned", owner, err)
		}
	}

	for key, owner := range map[string]store.SnapshotOwner{"by-uid": {UID: snap.UUID}, "by-group": {GroupID: "mine"}} {
		uid, err := s.PatchOwnedSnapshotProps(ctx, "pvc-1", "s1", owner, set(key))
		if err != nil {
			t.Errorf("owner %+v: %v", owner, err)
		}

		if uid != snap.UUID {
			t.Errorf("owner %+v: answered UID %q, want the one written, %q", owner, uid, snap.UUID)
		}
	}

	got, err := s.Get(ctx, "pvc-1", "s1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	if got.Props["by-uid"] != "x" || got.Props["by-group"] != "x" || got.Props["not-mine"] != "" {
		t.Errorf("props: got %v, want by-uid and by-group only", got.Props)
	}

	_, err = s.PatchOwnedSnapshotProps(ctx, "pvc-1", "ghost", store.SnapshotOwner{GroupID: "mine"}, set("x"))
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("missing snapshot: got %v, want ErrNotFound", err)
	}
}

// testSnapshotDeleteOwned pins DeleteOwned: it deletes the snapshot the
// owner names, by the UID Create filled in or by its group id, and leaves
// any other one under the name, one deleted and created again included.
func testSnapshotDeleteOwned(t *testing.T, newStore Factory) {
	t.Helper()

	s := newStore(t).Snapshots()
	ctx := t.Context()

	snaps := map[string]*apiv1.Snapshot{}

	for _, snap := range []apiv1.Snapshot{
		{Name: "by-uid", ResourceName: "pvc-1"},
		{Name: "by-group", ResourceName: "pvc-1", GroupID: "mine"},
		{Name: "theirs", ResourceName: "pvc-1", GroupID: "theirs"},
		{Name: "none", ResourceName: "pvc-1"},
		{Name: "again", ResourceName: "pvc-1", GroupID: "mine"},
	} {
		if err := s.Create(ctx, &snap); err != nil {
			t.Fatalf("Create %s: %v", snap.Name, err)
		}

		if snap.UUID == "" {
			t.Fatalf("Create %s filled in no UUID", snap.Name)
		}

		snaps[snap.Name] = &snap
	}

	if err := s.DeleteOwned(ctx, "pvc-1", "by-uid", store.SnapshotOwner{UID: snaps["by-uid"].UUID}); err != nil {
		t.Errorf("DeleteOwned by UID: %v", err)
	}

	if err := s.DeleteOwned(ctx, "pvc-1", "by-group", store.SnapshotOwner{GroupID: "mine"}); err != nil {
		t.Errorf("DeleteOwned by group: %v", err)
	}

	// Deleted and created again under the name, with the same group even:
	// the old UID names the old snapshot only.
	if err := s.Delete(ctx, "pvc-1", "again"); err != nil {
		t.Fatalf("Delete again: %v", err)
	}

	again := apiv1.Snapshot{Name: "again", ResourceName: "pvc-1", GroupID: "mine"}
	if err := s.Create(ctx, &again); err != nil {
		t.Fatalf("Create again: %v", err)
	}

	for name, owner := range map[string]store.SnapshotOwner{
		"theirs": {GroupID: "mine"},
		"none":   {GroupID: "mine"},
		"again":  {UID: snaps["again"].UUID, GroupID: "mine"},
	} {
		if err := s.DeleteOwned(ctx, "pvc-1", name, owner); !errors.Is(err, store.ErrNotOwned) {
			t.Errorf("DeleteOwned of %s: got %v, want ErrNotOwned", name, err)
		}

		if _, err := s.Get(ctx, "pvc-1", name); err != nil {
			t.Errorf("%s was deleted: %v", name, err)
		}
	}

	if err := s.DeleteOwned(ctx, "pvc-1", "none", store.SnapshotOwner{}); !errors.Is(err, store.ErrNotOwned) {
		t.Errorf("DeleteOwned with no owner: got %v, want ErrNotOwned", err)
	}

	if err := s.DeleteOwned(ctx, "pvc-1", "ghost", store.SnapshotOwner{GroupID: "mine"}); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("DeleteOwned of a missing snapshot: got %v, want ErrNotFound", err)
	}
}
