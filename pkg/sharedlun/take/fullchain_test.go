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
	"fmt"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/validate"
)

// fullChain is a chain of the most layers a chain may hold.
func fullChain() []crdv1alpha1.SharedChainEntry {
	chain := make([]crdv1alpha1.SharedChainEntry, 0, crdv1alpha1.MaxChainEntries)
	for i := range crdv1alpha1.MaxChainEntries {
		id := fmt.Sprintf("1%07x", i)
		chain = append(chain, crdv1alpha1.SharedChainEntry{Layer: layer.ObjectName(space, id), ID: id, LVName: layer.LVName(id)})
	}

	return chain
}

// Review r4 M2: a take that would add a layer to a full chain is
// refused before it asks for a next top, which it could never switch
// to; a pristine top over a full chain adds none and is taken.
func TestATakeOfAFullChainIsRefused(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		pristine bool
		chain    int
		refused  bool
	}{
		"full":                 {chain: crdv1alpha1.MaxChainEntries, refused: true},
		"one short":            {chain: crdv1alpha1.MaxChainEntries - 1},
		"pristine over a full": {chain: crdv1alpha1.MaxChainEntries, pristine: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			vol := crdv1alpha1.SharedVolume{ObjectMeta: metav1.ObjectMeta{Name: vname}}
			vol.Spec = crdv1alpha1.SharedVolumeSpec{
				SharedSpaceID: space, Format: crdv1alpha1.SharedVolumeFormatQcow2,
				Top:   &crdv1alpha1.SharedVolumeTop{ID: idB, LVName: layer.LVName(idB), Pristine: tc.pristine},
				Chain: fullChain()[:tc.chain],
			}

			_, err := take.NewPlan(&vol, ids())
			if (err != nil) != tc.refused || (err != nil && !errors.Is(err, take.ErrInUse)) {
				t.Fatalf("plan: %v", err)
			}

			if err := take.Takeable(&vol); (err != nil) != tc.refused {
				t.Fatalf("takeable: %v", err)
			}
		})
	}
}

// refusingChains is a store whose switches, the chain writes that take
// the next top, the chain rules refuse.
type refusingChains struct{ *store.InMemory }

func (s refusingChains) SharedVolumes() store.SharedVolumeStore {
	return refusingVolumes{s.InMemory.SharedVolumes()}
}

type refusingVolumes struct{ store.SharedVolumeStore }

func (v refusingVolumes) UpdateChain(ctx context.Context, name string, decide store.ChainDecision) (crdv1alpha1.SharedVolume, error) {
	vol, err := v.Get(ctx, name)
	if err != nil {
		return vol, err //nolint:wrapcheck // the store's own answer
	}

	next, write, err := decide(vol.DeepCopy())
	if err == nil && write && vol.Spec.NextTop != nil && next.NextTop == nil {
		return vol, fmt.Errorf("%w: %w", store.ErrSharedAttachRefused, validate.ErrSharedChain)
	}

	return v.SharedVolumeStore.UpdateChain(ctx, name, decide) //nolint:wrapcheck // the store's own answer
}

// Review r4 M2: a switch the chain rules refuse fails the take; it is
// not a write the next step tries again.
func TestARefusedChainFailsTheTake(t *testing.T) {
	t.Parallel()

	st := setup(t, nil)
	vol := volume(t, st)

	plan, err := take.NewPlan(&vol, ids())
	if err != nil {
		t.Fatal(err)
	}

	if _, err := step(t, st, plan); err != nil {
		t.Fatal(err)
	}

	created(t, st, plan.Next)

	_, err = take.Step(t.Context(), refusingChains{st}, noReports, vname, plan, nil, time.Now())
	if !errors.Is(err, take.ErrFailed) {
		t.Fatalf("the refused switch: %v", err)
	}
}

// Review r5 MINOR 9: a full chain whose every layer a snapshot names is
// sealed: no merge can shorten it. One with a layer no snapshot names is
// not, and neither is a chain short of the bound or under a pristine top.
func TestAChainEverySnapshotNamesIsSealed(t *testing.T) {
	t.Parallel()

	named := func(chain []crdv1alpha1.SharedChainEntry) []store.SnapshotLayerRef {
		refs := make([]store.SnapshotLayerRef, 0, len(chain))
		for i, entry := range chain {
			refs = append(refs, store.SnapshotLayerRef{Definition: "pvc-1", Snapshot: fmt.Sprintf("s%d", i), Layer: entry.Layer})
		}

		return refs
	}

	for name, tc := range map[string]struct {
		pristine bool
		chain    []crdv1alpha1.SharedChainEntry
		refs     func([]crdv1alpha1.SharedChainEntry) []store.SnapshotLayerRef
		sealed   bool
	}{
		"every layer named": {chain: fullChain(), refs: named, sealed: true},
		"one layer hidden": {chain: fullChain(), refs: func(c []crdv1alpha1.SharedChainEntry) []store.SnapshotLayerRef {
			return named(c)[1:]
		}},
		"short of the bound": {chain: fullChain()[1:], refs: named},
		"pristine top":       {pristine: true, chain: fullChain(), refs: named},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			vol := &crdv1alpha1.SharedVolume{Spec: crdv1alpha1.SharedVolumeSpec{
				Chain: tc.chain, Top: &crdv1alpha1.SharedVolumeTop{ID: "0000000c", Pristine: tc.pristine},
			}}

			err := take.Sealed(vol, tc.refs(tc.chain))
			if errors.Is(err, take.ErrChainSealed) != tc.sealed || (!tc.sealed && err != nil) {
				t.Fatalf("sealed %v, want %v", err, tc.sealed)
			}
		})
	}
}
