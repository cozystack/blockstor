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

package layer_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
)

// hookedStore runs before once, the first time the removal reads the
// volumes directly: a write that lands between the removal's mark and
// its read, or a lagging informer whose view the removal must not trust.
type hookedStore struct {
	*store.InMemory

	vols *hookedVolumes
}

func (h *hookedStore) SharedVolumes() store.SharedVolumeStore { return h.vols }

type hookedVolumes struct {
	store.SharedVolumeStore

	before func()
}

func (v *hookedVolumes) ListDirect(ctx context.Context) ([]crdv1alpha1.SharedVolume, error) {
	if v.before != nil {
		before := v.before
		v.before = nil
		before()
	}

	vols, err := v.SharedVolumeStore.ListDirect(ctx)
	if err != nil {
		return nil, fmt.Errorf("list: %w", err)
	}

	return vols, nil
}

func newHooked(t *testing.T) *hookedStore {
	t.Helper()

	mem := store.NewInMemory()
	ctx := context.Background()

	for _, l := range []crdv1alpha1.SharedLayer{frozen("0000000a", ""), frozen("0000000b", "0000000a")} {
		if err := mem.SharedLayers().Create(ctx, &l); err != nil {
			t.Fatal(err)
		}
	}

	// The cache stays at the two layers: every decision below is on
	// direct reads (S22).
	mem.LagSharedReads()

	return &hookedStore{InMemory: mem, vols: &hookedVolumes{SharedVolumeStore: mem.SharedVolumes()}}
}

// restore writes a volume over layer a, then runs the reference check of
// S22 as a restore does.
func restore(ctx context.Context, st store.SharedStore) error {
	vol := volume("vm-r-0001", "0000000a")

	err := st.SharedVolumes().Create(ctx, &vol)
	if err != nil {
		return fmt.Errorf("create: %w", err)
	}

	err = layer.CheckReferences(ctx, st, &layer.Check{Chain: vol.Spec.Chain})
	if err != nil {
		return fmt.Errorf("check: %w", err)
	}

	return nil
}

func spec(t *testing.T, st store.SharedStore, id string) crdv1alpha1.SharedLayerSpec {
	t.Helper()

	l, err := st.SharedLayers().GetDirect(context.Background(), layer.ObjectName(space, id))
	if err != nil {
		t.Fatal(err)
	}

	return l.Spec
}

func TestTryRemoveAnUnreferencedLayer(t *testing.T) {
	t.Parallel()

	st := newHooked(t)
	ctx := context.Background()

	got, err := layer.TryRemove(ctx, st, layer.ObjectName(space, "0000000b"))
	if err != nil || got != layer.Confirmed {
		t.Fatalf("TryRemove = %v, %v; want Confirmed", got, err)
	}

	if s := spec(t, st, "0000000b"); !s.Removing || !s.RemoveConfirmed {
		t.Fatalf("spec = %+v; want removing and removeConfirmed", s)
	}

	// a is the backing of b, which is still there: kept.
	got, err = layer.TryRemove(ctx, st, layer.ObjectName(space, "0000000a"))
	if err != nil || got != layer.Kept {
		t.Fatalf("TryRemove(a) = %v, %v; want Kept while b is built on it", got, err)
	}

	if s := spec(t, st, "0000000a"); s.Removing {
		t.Fatal("removing left set on a layer that was kept")
	}
}

// A restore written before removing: the removal's direct read sees it.
func TestTryRemoveAgainstARestoreWrittenBefore(t *testing.T) {
	t.Parallel()

	st := newHooked(t)
	ctx := context.Background()

	if err := st.SharedLayers().Delete(ctx, layer.ObjectName(space, "0000000b")); err != nil {
		t.Fatal(err)
	}

	if err := restore(ctx, st); err != nil {
		t.Fatalf("restore: %v", err)
	}

	got, err := layer.TryRemove(ctx, st, layer.ObjectName(space, "0000000a"))
	if err != nil || got != layer.Kept {
		t.Fatalf("TryRemove = %v, %v; want Kept", got, err)
	}
}

// A restore written after removing and before the read: both see each
// other. The removal keeps the layer; the restore's own check refuses,
// and its retry succeeds once removing is cleared.
func TestTryRemoveAgainstARestoreWrittenAfterTheMark(t *testing.T) {
	t.Parallel()

	st := newHooked(t)
	ctx := context.Background()

	if err := st.SharedLayers().Delete(ctx, layer.ObjectName(space, "0000000b")); err != nil {
		t.Fatal(err)
	}

	var restoreErr error

	st.vols.before = func() { restoreErr = restore(ctx, st) }

	got, err := layer.TryRemove(ctx, st, layer.ObjectName(space, "0000000a"))
	if err != nil || got != layer.Kept {
		t.Fatalf("TryRemove = %v, %v; want Kept", got, err)
	}

	if !errors.Is(restoreErr, layer.ErrReferenceRefused) {
		t.Fatalf("the restore's check = %v; want it refused while removing is set", restoreErr)
	}

	err = layer.CheckReferences(ctx, st, &layer.Check{Chain: entries("0000000a")})
	if err != nil {
		t.Fatalf("the restore's retry: %v", err)
	}
}

// A restore after removeConfirmed is refused, and the confirm stands.
func TestARestoreAfterTheConfirmIsRefused(t *testing.T) {
	t.Parallel()

	st := newHooked(t)
	ctx := context.Background()

	got, err := layer.TryRemove(ctx, st, layer.ObjectName(space, "0000000b"))
	if err != nil || got != layer.Confirmed {
		t.Fatalf("TryRemove = %v, %v", got, err)
	}

	err = layer.CheckReferences(ctx, st, &layer.Check{Layers: []string{layer.ObjectName(space, "0000000b")}})
	if !errors.Is(err, layer.ErrReferenceRefused) {
		t.Fatalf("check = %v; want refused", err)
	}

	// A second removal pass finds the confirm and changes nothing.
	got, err = layer.TryRemove(ctx, st, layer.ObjectName(space, "0000000b"))
	if err != nil || got != layer.Confirmed {
		t.Fatalf("second TryRemove = %v, %v", got, err)
	}
}

// A snapshot that names the layer keeps it, and so does a volume that
// only releases it.
func TestTryRemoveSeesSnapshotsAndReleasing(t *testing.T) {
	t.Parallel()

	st := newHooked(t)
	ctx := context.Background()
	b := layer.ObjectName(space, "0000000b")

	snap := apiv1.Snapshot{Name: "s1", ResourceName: "vm-a"}
	if err := st.Snapshots().Create(ctx, &snap); err != nil {
		t.Fatal(err)
	}

	if err := st.SnapshotLayers().Set(ctx, "vm-a", "s1", []crdv1alpha1.SnapshotSharedLayer{{Layer: b}}); err != nil {
		t.Fatal(err)
	}

	if got, err := layer.TryRemove(ctx, st, b); err != nil || got != layer.Kept {
		t.Fatalf("TryRemove with a snapshot = %v, %v; want Kept", got, err)
	}

	if err := st.Snapshots().Delete(ctx, "vm-a", "s1"); err != nil {
		t.Fatal(err)
	}

	_, err := st.SharedLayers().Update(ctx, b, func(l *crdv1alpha1.SharedLayer) (bool, error) {
		l.Spec.Releasing = []crdv1alpha1.SharedLayerRelease{{Volume: "vm-a-0000", SinceEpoch: 7}}

		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if got, err := layer.TryRemove(ctx, st, b); err != nil || got != layer.Kept {
		t.Fatalf("TryRemove while a volume releases it = %v, %v; want Kept", got, err)
	}
}

// The reference check refuses what S22 lists: a Freezing layer not frozen
// by this write, a foreign merge record, a chain whose backing links
// disagree, a layer that is gone.
func TestCheckReferences(t *testing.T) {
	t.Parallel()

	st := newHooked(t)
	ctx := context.Background()
	a, b := layer.ObjectName(space, "0000000a"), layer.ObjectName(space, "0000000b")

	if err := layer.CheckReferences(ctx, st, &layer.Check{Chain: entries("0000000a", "0000000b")}); err != nil {
		t.Fatalf("a consistent chain: %v", err)
	}

	if err := layer.CheckReferences(ctx, st, &layer.Check{Chain: entries("0000000b")}); !errors.Is(err, layer.ErrReferenceRefused) {
		t.Fatalf("a chain missing b's backing: %v", err)
	}

	err := layer.CheckReferences(ctx, st, &layer.Check{Layers: []string{layer.ObjectName(space, "0000000c")}})
	if !errors.Is(err, layer.ErrReferenceRefused) || !strings.Contains(err.Error(), "is gone") {
		t.Fatalf("a layer that is gone: %v", err)
	}

	err = st.SharedLayers().PatchStatus(ctx, b, func(s *crdv1alpha1.SharedLayerStatus) { s.Phase = crdv1alpha1.SharedLayerPhaseFreezing })
	if err != nil {
		t.Fatal(err)
	}

	if err := layer.CheckReferences(ctx, st, &layer.Check{Layers: []string{b}}); !errors.Is(err, layer.ErrReferenceRefused) {
		t.Fatalf("a Freezing layer: %v", err)
	}

	if err := layer.CheckReferences(ctx, st, &layer.Check{Layers: []string{b}, Freezing: []string{b}}); err != nil {
		t.Fatalf("the layer this write froze: %v", err)
	}

	_, err = st.SharedLayers().Update(ctx, a, func(l *crdv1alpha1.SharedLayer) (bool, error) {
		l.Spec.Merge = &crdv1alpha1.SharedLayerMerge{Volume: "vm-a-0000", Node: "n1", Epoch: 3, Role: crdv1alpha1.SharedLayerMergeRoleBase}

		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := layer.CheckReferences(ctx, st, &layer.Check{Layers: []string{a}, Volume: "vm-r-0001"}); !errors.Is(err, layer.ErrReferenceRefused) {
		t.Fatalf("a layer held by another volume's merge: %v", err)
	}

	if err := layer.CheckReferences(ctx, st, &layer.Check{Layers: []string{a}, Volume: "vm-a-0000"}); err != nil {
		t.Fatalf("a layer held by this volume's merge: %v", err)
	}
}

// The store refuses what the CRD refuses: a confirm in the write that sets
// removing, and a clear after the confirm.
func TestTheStoreKeepsTheRemovalOrder(t *testing.T) {
	t.Parallel()

	st := newHooked(t)
	ctx := context.Background()
	b := layer.ObjectName(space, "0000000b")

	_, err := st.SharedLayers().Update(ctx, b, func(l *crdv1alpha1.SharedLayer) (bool, error) {
		l.Spec.Removing, l.Spec.RemoveConfirmed = true, true

		return true, nil
	})
	if !errors.Is(err, store.ErrSharedLayerRefused) {
		t.Fatalf("confirm with the mark: %v", err)
	}

	if _, err := layer.TryRemove(ctx, st, b); err != nil {
		t.Fatal(err)
	}

	_, err = st.SharedLayers().Update(ctx, b, func(l *crdv1alpha1.SharedLayer) (bool, error) {
		l.Spec.Removing, l.Spec.RemoveConfirmed = false, false

		return true, nil
	})
	if !errors.Is(err, store.ErrSharedLayerRefused) {
		t.Fatalf("clear after the confirm: %v", err)
	}
}
