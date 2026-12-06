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

package door

import (
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/store"
)

// docs/shared-lun-snapshots.md S5: a volume whose chain holds a layer
// left writable outside a merge, or a layer that is gone, is not granted.
func TestGrantableChecksTheChain(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	layers := st.SharedLayers()

	for _, id := range []string{"0000000a", "0000000b"} {
		err := layers.Create(t.Context(), &crdv1alpha1.SharedLayer{
			ObjectMeta: metav1.ObjectMeta{Name: "san-a." + id},
			Spec:       crdv1alpha1.SharedLayerSpec{SharedSpaceID: "san-a", ID: id, LVName: "bsl_" + id, VirtualSizeKib: 1},
		})
		if err != nil {
			t.Fatal(err)
		}

		ready(t, st, "san-a."+id)
	}

	err := layers.PatchStatus(t.Context(), "san-a.0000000b", func(s *crdv1alpha1.SharedLayerStatus) {
		s.Permission = crdv1alpha1.SharedLayerPermissionReadWrite
	})
	if err != nil {
		t.Fatal(err)
	}

	entry := func(id string) crdv1alpha1.SharedChainEntry {
		return crdv1alpha1.SharedChainEntry{Layer: "san-a." + id, ID: id, LVName: "bsl_" + id}
	}

	for name, tc := range map[string]struct {
		chain []crdv1alpha1.SharedChainEntry
		ok    bool
	}{
		"no chain":       {ok: true},
		"read-only":      {chain: []crdv1alpha1.SharedChainEntry{entry("0000000a")}, ok: true},
		"writable":       {chain: []crdv1alpha1.SharedChainEntry{entry("0000000a"), entry("0000000b")}},
		"a layer absent": {chain: []crdv1alpha1.SharedChainEntry{entry("0000000c")}},
	} {
		vol := &crdv1alpha1.SharedVolume{ObjectMeta: metav1.ObjectMeta{Name: "pvc-1-00000"}}
		vol.Spec.Chain = tc.chain

		err := grantable(t.Context(), st, vol)
		if (err == nil) != tc.ok || (err != nil && !errors.Is(err, attach.ErrNotReady)) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// S22, review r2 MINOR 13: the check reads the layers directly, so a
// removal a lagging cache does not show yet still refuses the grant.
func TestGrantableSeesARemovalTheCacheLags(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()

	err := st.SharedLayers().Create(t.Context(), &crdv1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a.0000000a"},
		Spec:       crdv1alpha1.SharedLayerSpec{SharedSpaceID: "san-a", ID: "0000000a", LVName: "bsl_0000000a", VirtualSizeKib: 1},
	})
	if err != nil {
		t.Fatal(err)
	}

	st.LagSharedReads()

	_, err = st.SharedLayers().Update(t.Context(), "san-a.0000000a", func(l *crdv1alpha1.SharedLayer) (bool, error) {
		l.Spec.Removing = true

		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// A volume granted before: its grant checks the chain alone.
	vol := &crdv1alpha1.SharedVolume{ObjectMeta: metav1.ObjectMeta{Name: "pvc-1-00000"}}
	vol.Spec.Chain = []crdv1alpha1.SharedChainEntry{{Layer: "san-a.0000000a", ID: "0000000a", LVName: "bsl_0000000a"}}
	vol.Spec.Attach.Epoch = 3

	if err := grantable(t.Context(), st, vol); !errors.Is(err, attach.ErrNotReady) {
		t.Fatalf("a layer being removed was granted: %v", err)
	}
}

// ready marks the layer name Ready.
func ready(t *testing.T, st *store.InMemory, name string) {
	t.Helper()

	err := st.SharedLayers().PatchStatus(t.Context(), name, func(s *crdv1alpha1.SharedLayerStatus) {
		s.Phase = crdv1alpha1.SharedLayerPhaseReady
	})
	if err != nil {
		t.Fatal(err)
	}
}

// S22, review r2 MINOR 12: the first grant of a volume runs the
// reference check of its chain, so a restore whose check was refused
// and whose take-back failed is not attached; a layer held by a merge of
// another volume refuses it, as one not Ready does. A volume granted
// before is not checked again.
func TestTheFirstGrantChecksTheReferences(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		mutate func(*crdv1alpha1.SharedLayer)
		ready  bool
		epoch  int64
		ok     bool
	}{
		"checked":            {ready: true, ok: true},
		"held by a merge":    {mutate: mergedFor("pvc-9-00000"), ready: true},
		"held by its merge":  {mutate: mergedFor("pvc-1-00000"), ready: true, ok: true},
		"not ready":          {},
		"granted before":     {mutate: mergedFor("pvc-9-00000"), ready: true, epoch: 3, ok: true},
		"granted, not ready": {epoch: 3, ok: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			st := store.NewInMemory()
			item := &crdv1alpha1.SharedLayer{
				ObjectMeta: metav1.ObjectMeta{Name: "san-a.0000000a"},
				Spec:       crdv1alpha1.SharedLayerSpec{SharedSpaceID: "san-a", ID: "0000000a", LVName: "bsl_0000000a", VirtualSizeKib: 1},
			}

			if tc.mutate != nil {
				tc.mutate(item)
			}

			if err := st.SharedLayers().Create(t.Context(), item); err != nil {
				t.Fatal(err)
			}

			if tc.ready {
				ready(t, st, item.Name)
			}

			vol := &crdv1alpha1.SharedVolume{ObjectMeta: metav1.ObjectMeta{Name: "pvc-1-00000"}}
			vol.Spec.Chain = []crdv1alpha1.SharedChainEntry{{Layer: item.Name, ID: "0000000a", LVName: "bsl_0000000a"}}
			vol.Spec.Attach.Epoch = tc.epoch

			err := grantable(t.Context(), st, vol)
			if (err == nil) != tc.ok || (err != nil && !errors.Is(err, attach.ErrNotReady)) {
				t.Fatalf("%v", err)
			}
		})
	}
}

// mergedFor holds the layer by a merge of the volume named.
func mergedFor(volume string) func(*crdv1alpha1.SharedLayer) {
	return func(l *crdv1alpha1.SharedLayer) {
		l.Spec.Merge = &crdv1alpha1.SharedLayerMerge{
			Node: "n1", Volume: volume, Epoch: 1, Role: crdv1alpha1.SharedLayerMergeRoleBase,
		}
	}
}
