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
	"context"
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
)

const restored = "pvc-2-00000"

func frozenLayer(t *testing.T, st *store.InMemory, id, backing string, mutate func(*crdv1alpha1.SharedLayer)) {
	t.Helper()

	item := &crdv1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: layer.ObjectName(space, id)},
		Spec:       crdv1alpha1.SharedLayerSpec{SharedSpaceID: space, ID: id, LVName: layer.LVName(id), VirtualSizeKib: 1 << 20, Backing: backing},
	}
	if mutate != nil {
		mutate(item)
	}

	err := st.SharedLayers().Create(t.Context(), item)
	if err != nil {
		t.Fatal(err)
	}

	err = st.SharedLayers().PatchStatus(t.Context(), item.Name, func(s *crdv1alpha1.SharedLayerStatus) {
		s.Phase = crdv1alpha1.SharedLayerPhaseReady
	})
	if err != nil {
		t.Fatal(err)
	}
}

func restore(t *testing.T, st *store.InMemory, id string) error {
	t.Helper()

	_, err := restoreChain(t, st, id)

	return err
}

// restoreChain restores pvc-2 from the layer id and returns the chain it
// wrote.
func restoreChain(t *testing.T, st *store.InMemory, id string) ([]crdv1alpha1.SharedChainEntry, error) {
	t.Helper()

	return take.Restore(t.Context(), st, layer.ObjectName(space, id), //nolint:wrapcheck // the restore's own answer
		&take.Target{
			Definition: "pvc-2", VolumeNumber: 0, VirtualSizeKib: 2 << 20,
			Owner: &metav1.OwnerReference{APIVersion: "blockstor.org/v1alpha1", Kind: "ResourceDefinition", Name: "pvc-2", UID: "uid-2"},
		}, ids())
}

// S10: the restored volume's chain is the layer's chain then the layer,
// under a new pristine top; a larger size is kept. A retry finds the
// volume it created.
func TestRestoreBuildsTheChain(t *testing.T) {
	t.Parallel()

	st := setup(t, nil)
	frozenLayer(t, st, idA, "", nil)
	frozenLayer(t, st, idB, layer.ObjectName(space, idA), nil)

	for range 2 {
		if err := restore(t, st, idB); err != nil {
			t.Fatal(err)
		}
	}

	vol, err := st.SharedVolumes().Get(t.Context(), restored)
	if err != nil {
		t.Fatal(err)
	}

	if len(vol.Spec.Chain) != 2 || vol.Spec.Chain[0].ID != idA || vol.Spec.Chain[1].ID != idB ||
		vol.Spec.Top == nil || !vol.Spec.Top.Pristine || vol.Spec.Top.ID != "0a0a0a0a" ||
		vol.Spec.VirtualSizeKib != 2<<20 || vol.Spec.Format != crdv1alpha1.SharedVolumeFormatQcow2 ||
		vol.Labels[take.LabelRestoredFrom] != layer.ObjectName(space, idB) ||
		len(vol.OwnerReferences) != 1 || vol.OwnerReferences[0].UID != "uid-2" {
		t.Fatalf("%+v", vol)
	}
}

// S22: a restore whose layer is being removed is refused and its volume
// taken back; a volume of that name the restore did not create is left.
func TestRestoreRefusals(t *testing.T) {
	t.Parallel()

	st := setup(t, nil)
	frozenLayer(t, st, idA, "", func(l *crdv1alpha1.SharedLayer) { l.Spec.Removing = true })

	err := restore(t, st, idA)
	if !errors.Is(err, take.ErrRestoreRefused) {
		t.Fatalf("a removing layer: %v", err)
	}

	if _, err := st.SharedVolumes().Get(t.Context(), restored); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("the refused volume stayed: %v", err)
	}

	err = restore(t, st, "0c0c0c0c")
	if !errors.Is(err, take.ErrRestoreRefused) {
		t.Fatalf("a gone layer: %v", err)
	}

	frozenLayer(t, st, idB, "", nil)

	other := &crdv1alpha1.SharedVolume{ObjectMeta: metav1.ObjectMeta{Name: restored}}
	other.Spec = crdv1alpha1.SharedVolumeSpec{SharedSpaceID: space, ResourceDefinition: "pvc-2", Format: crdv1alpha1.SharedVolumeFormatQcow2}
	// Even one with the same chain: only the restore's own label counts.
	other.Spec.Chain = []crdv1alpha1.SharedChainEntry{{Layer: layer.ObjectName(space, idB), ID: idB, LVName: layer.LVName(idB)}}

	if err := st.SharedVolumes().Create(t.Context(), other); err != nil {
		t.Fatal(err)
	}

	err = restore(t, st, idB)
	if !errors.Is(err, take.ErrRestoreRefused) {
		t.Fatalf("a foreign volume: %v", err)
	}

	if _, err := st.SharedVolumes().Get(t.Context(), restored); err != nil {
		t.Fatalf("a foreign volume was deleted: %v", err)
	}
}

// Review r1 M12: a retry that finds the volume an earlier call created
// takes it back on a refused check while no node was ever granted it; a
// volume granted since is in use and stays.
func TestARetriedRestoreTakesBackItsVolume(t *testing.T) {
	t.Parallel()

	for name, granted := range map[string]bool{"never granted": false, "granted": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			st := setup(t, nil)
			frozenLayer(t, st, idA, "", nil)

			if err := restore(t, st, idA); err != nil {
				t.Fatal(err)
			}

			// The cache lags behind the grant and the removal below.
			st.LagSharedReads()

			if granted {
				_, err := st.SharedVolumes().UpdateAttach(t.Context(), restored,
					func(*crdv1alpha1.SharedVolume) (crdv1alpha1.SharedVolumeAttach, bool, error) {
						return crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"n1"}, WriterNode: "n1"}, true, nil
					})
				if err != nil {
					t.Fatal(err)
				}
			}

			// The removal of the layer starts after the first call.
			_, err := st.SharedLayers().Update(t.Context(), layer.ObjectName(space, idA),
				func(l *crdv1alpha1.SharedLayer) (bool, error) {
					l.Spec.Removing = true

					return true, nil
				})
			if err != nil {
				t.Fatal(err)
			}

			if err := restore(t, st, idA); !errors.Is(err, take.ErrRestoreRefused) {
				t.Fatalf("the retry: %v", err)
			}

			_, err = st.SharedVolumes().GetDirect(t.Context(), restored)
			if gone := errors.Is(err, store.ErrNotFound); gone == granted {
				t.Fatalf("gone %v: %v", gone, err)
			}
		})
	}
}

// S25: a restore refused because a merge of another volume holds its
// chain cancels that merge and keeps merges off its layers for the
// retry; a refusal for another reason cancels nothing.
func TestARefusedRestoreCancelsTheMergeThatHoldsItsChain(t *testing.T) {
	t.Parallel()

	const idC, idD = "0000000c", "0000000d"

	st := setup(t, func(v *crdv1alpha1.SharedVolume) {
		v.Spec.Chain = []crdv1alpha1.SharedChainEntry{
			{Layer: layer.ObjectName(space, idC), ID: idC, LVName: layer.LVName(idC)},
			{Layer: layer.ObjectName(space, idD), ID: idD, LVName: layer.LVName(idD)},
		}
		v.Spec.Merge = &crdv1alpha1.SharedVolumeMerge{Kind: crdv1alpha1.SharedVolumeMergeCommit, Layer: idC, Into: idD}
	})

	record := func(role crdv1alpha1.SharedLayerMergeRole) func(*crdv1alpha1.SharedLayer) {
		return func(l *crdv1alpha1.SharedLayer) {
			l.Spec.Merge = &crdv1alpha1.SharedLayerMerge{Volume: vname, Node: "node-a", Epoch: 3, Role: role}
		}
	}

	frozenLayer(t, st, idC, "", record(crdv1alpha1.SharedLayerMergeRoleBase))
	frozenLayer(t, st, idD, layer.ObjectName(space, idC), record(crdv1alpha1.SharedLayerMergeRoleTop))

	epoch := volume(t, st).Spec.Attach.Epoch
	before := time.Now()

	err := restore(t, st, idD)
	if !errors.Is(err, take.ErrRestoreRefused) {
		t.Fatalf("restore: %v", err)
	}

	if vol := volume(t, st); vol.Spec.Merge != nil || vol.Spec.Attach.Epoch != epoch+1 {
		t.Fatalf("the merge was not cancelled: %+v (%v)", vol.Spec, err)
	}

	for _, id := range []string{idC, idD} {
		item, err := st.SharedLayers().Get(t.Context(), layer.ObjectName(space, id))
		if err != nil {
			t.Fatal(err)
		}

		hold := item.Spec.MergeHold
		if hold == nil || hold.Reason != layer.MergeHoldHolderPending || hold.Until.Time.Before(before.Add(layer.MergeHoldFor)) {
			t.Fatalf("hold on %s: %+v", id, hold)
		}
	}

	if _, err := st.SharedVolumes().Get(t.Context(), restored); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("the refused volume stayed: %v", err)
	}
}

// A chain under the layer whose link is gone is refused.
func TestRestoreOfABrokenChain(t *testing.T) {
	t.Parallel()

	st := setup(t, nil)
	frozenLayer(t, st, idB, layer.ObjectName(space, idA), nil)

	if err := restore(t, st, idB); !errors.Is(err, take.ErrRestoreRefused) {
		t.Fatalf("%v", err)
	}
}

// S10, review r1 MINOR 10: the undo of a restore takes back its own
// volume while its top was never granted a writer, also once its epoch
// was raised without a grant (review r3, decision 1), and leaves a
// granted one, one granted and released, one a node holds without a
// writer, one an offline snapshot gave a longer chain under a new
// pristine top (review r4 MINOR 7), one another restore made, and a
// gone one.
func TestUnrestoreTakesBackOnlyItsOwnUngrantedVolume(t *testing.T) {
	t.Parallel()

	target := &take.Target{Definition: "pvc-2", VolumeNumber: 0}
	// A grant of a writer, and that writer letting go.
	written := crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"n1"}, WriterNode: "n1"}
	releasing := crdv1alpha1.SharedVolumeAttach{Epoch: 2, Releasing: []crdv1alpha1.SharedVolumeRelease{{Node: "n1", SinceEpoch: 2}}}

	for name, tc := range map[string]struct {
		from        string
		attach      []crdv1alpha1.SharedVolumeAttach
		snapshotted bool
		gone        bool
	}{
		"its own":          {from: layer.ObjectName(space, idA), gone: true},
		"after a snapshot": {from: layer.ObjectName(space, idA), attach: []crdv1alpha1.SharedVolumeAttach{{Epoch: 1}}, gone: true},
		"granted":          {from: layer.ObjectName(space, idA), attach: []crdv1alpha1.SharedVolumeAttach{written}},
		"released":         {from: layer.ObjectName(space, idA), attach: []crdv1alpha1.SharedVolumeAttach{written, releasing, {Epoch: 3}}},
		"held, no writer":  {from: layer.ObjectName(space, idA), attach: []crdv1alpha1.SharedVolumeAttach{{Epoch: 1, Nodes: []string{"n1"}}}},
		"snapshotted":      {from: layer.ObjectName(space, idA), snapshotted: true},
		"another restore":  {from: layer.ObjectName(space, idB)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			st := setup(t, nil)
			frozenLayer(t, st, idA, "", nil)
			frozenLayer(t, st, idB, "", nil)

			chain, err := restoreChain(t, st, idA)
			if err != nil {
				t.Fatal(err)
			}

			if tc.snapshotted {
				offlineSnapshot(t, st)
			}

			// The cache lags behind the grant below.
			st.LagSharedReads()

			for _, next := range tc.attach {
				_, err := st.SharedVolumes().UpdateAttach(t.Context(), restored,
					func(*crdv1alpha1.SharedVolume) (crdv1alpha1.SharedVolumeAttach, bool, error) {
						return next, true, nil
					})
				if err != nil {
					t.Fatal(err)
				}
			}

			if err := take.Unrestore(t.Context(), st, tc.from, chain, target); err != nil {
				t.Fatal(err)
			}

			_, err = st.SharedVolumes().GetDirect(t.Context(), restored)
			if gone := errors.Is(err, store.ErrNotFound); gone != tc.gone {
				t.Fatalf("gone %v: %v", gone, err)
			}

			if err := take.Unrestore(t.Context(), st, tc.from, chain, target); err != nil {
				t.Fatalf("again: %v", err)
			}
		})
	}
}

// offlineSnapshot freezes the restored volume's top under a new
// pristine top, as a snapshot of a volume no node holds does (S9).
func offlineSnapshot(t *testing.T, st *store.InMemory) {
	t.Helper()

	const next = "0000000f"

	_, err := st.SharedVolumes().UpdateChain(t.Context(), restored,
		func(vol *crdv1alpha1.SharedVolume) (store.ChainWrite, bool, error) {
			out := store.ChainOf(vol)
			out.Chain = append(append([]crdv1alpha1.SharedChainEntry{}, vol.Spec.Chain...), crdv1alpha1.SharedChainEntry{
				Layer: layer.ObjectName(space, vol.Spec.Top.ID), ID: vol.Spec.Top.ID, LVName: vol.Spec.Top.LVName,
			})
			out.Top = &crdv1alpha1.SharedVolumeTop{ID: next, LVName: layer.LVName(next), PhysicalSizeKib: 4096, Pristine: true}
			out.Attach = *vol.Spec.Attach.DeepCopy()
			out.Attach.Epoch++

			return out, true, nil
		})
	if err != nil {
		t.Fatal(err)
	}
}

// grantedAfterRead is a store in which a grant of the volume lands just
// after each direct read of it.
type grantedAfterRead struct {
	*store.InMemory
}

func (s grantedAfterRead) SharedVolumes() store.SharedVolumeStore {
	return grantingVolumes{SharedVolumeStore: s.InMemory.SharedVolumes()}
}

type grantingVolumes struct {
	store.SharedVolumeStore
}

func (v grantingVolumes) GetDirect(ctx context.Context, name string) (crdv1alpha1.SharedVolume, error) {
	found, err := v.SharedVolumeStore.GetDirect(ctx, name)
	if err != nil {
		return found, err //nolint:wrapcheck // the store's own answer
	}

	_, err = v.UpdateAttach(ctx, name, func(*crdv1alpha1.SharedVolume) (crdv1alpha1.SharedVolumeAttach, bool, error) {
		return crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"n1"}, WriterNode: "n1"}, true, nil
	})

	return found, err //nolint:wrapcheck // the store's own answer
}

// Review r5 MINOR 8: the undo takes back by the chain the restore wrote,
// not one read again from the layer, which may be gone since.
func TestUnrestoreTakesBackAfterItsLayerIsGone(t *testing.T) {
	t.Parallel()

	st := setup(t, nil)
	frozenLayer(t, st, idA, "", nil)

	chain, err := restoreChain(t, st, idA)
	if err != nil {
		t.Fatal(err)
	}

	if err := st.SharedLayers().Delete(t.Context(), layer.ObjectName(space, idA)); err != nil {
		t.Fatal(err)
	}

	target := &take.Target{Definition: "pvc-2", VolumeNumber: 0}

	if err := take.Unrestore(t.Context(), st, layer.ObjectName(space, idA), chain, target); err != nil {
		t.Fatal(err)
	}

	if _, err := st.SharedVolumes().GetDirect(t.Context(), restored); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("the restored volume was kept: %v", err)
	}
}

// Review r2 MINOR 11: a grant written between the read that finds the
// volume never granted and its delete keeps the volume.
func TestUnrestoreKeepsAVolumeGrantedSinceItsRead(t *testing.T) {
	t.Parallel()

	st := setup(t, nil)
	frozenLayer(t, st, idA, "", nil)

	chain, err := restoreChain(t, st, idA)
	if err != nil {
		t.Fatal(err)
	}

	target := &take.Target{Definition: "pvc-2", VolumeNumber: 0}

	err = take.Unrestore(t.Context(), grantedAfterRead{InMemory: st}, layer.ObjectName(space, idA), chain, target)
	if err != nil {
		t.Fatal(err)
	}

	got, err := st.SharedVolumes().GetDirect(t.Context(), restored)
	if err != nil || got.Spec.Attach.Epoch != 1 {
		t.Fatalf("the granted volume was taken back: %+v %v", got.Spec.Attach, err)
	}
}
