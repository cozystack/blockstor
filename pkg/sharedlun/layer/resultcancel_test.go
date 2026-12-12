// SPDX-License-Identifier: Apache-2.0

package layer_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
)

var errWriteLost = errors.New("the write was lost")

// hookedLayers runs hook after a write to the layer named on, once: a
// cancel that lands between two writes of a result, or a pass that
// stops there.
type hookedLayers struct {
	store.SharedLayerStore

	on   string
	hook func() error
	done bool
}

func (h *hookedLayers) Update(ctx context.Context, name string,
	mutate store.LayerMutation,
) (crdv1alpha1.SharedLayer, error) {
	out, err := h.SharedLayerStore.Update(ctx, name, mutate)
	if err != nil {
		return out, fmt.Errorf("update %s: %w", name, err)
	}

	if name != h.on || h.done {
		return out, nil
	}

	h.done = true

	return out, h.hook()
}

// layersStore is the in-memory store with its layers wrapped.
type layersStore struct {
	*store.InMemory

	layers store.SharedLayerStore
}

func (s layersStore) SharedLayers() store.SharedLayerStore { return s.layers }

// commitUnderO is a started commit of B into A under a frozen O = C.
func commitUnderO(t *testing.T) (*store.InMemory, *layer.Merge, crdv1alpha1.SharedVolumeMerge) {
	t.Helper()

	mem := mergeStore(t, func(v *crdv1alpha1.SharedVolume) { v.Spec.Chain = entries("0000000a", "0000000b", "0000000c") })

	above := frozen("0000000c", "0000000b")

	err := mem.SharedLayers().Create(context.Background(), &above)
	if err != nil {
		t.Fatal(err)
	}

	merge := commitAB()
	merge.Above = layer.ObjectName(space, "0000000c")

	return mem, merge, startedMerge(t, mem, merge)
}

// passes steps the flow until it settles on want.
func passes(t *testing.T, st store.SharedStore, m *layer.Merge, want layer.MergeStep) {
	t.Helper()

	for range 5 {
		state, err := layer.StepMerge(context.Background(), st, observed(6, 0), m, mergeNow())
		if err != nil {
			t.Fatal(err)
		}

		if state.Step == want {
			return
		}
	}

	t.Fatalf("the flow did not reach %s", want)
}

// chainMatches: every layer of the volume's chain is backed by the one
// below it (S29).
func chainMatches(t *testing.T, mem *store.InMemory) {
	t.Helper()

	vol := volumeOf(t, mem)
	below := ""

	for _, e := range vol.Spec.Chain {
		if got := spec(t, mem, e.ID).Backing; got != below {
			t.Fatalf("chain %v: %s is backed by %q, want %q", chainIDs(&vol), e.ID, got, below)
		}

		below = e.Layer
	}
}

// Review r1 M5: a cancel that lands while the result is being written,
// before the chain's write, leaves a chain the layers match: O stays
// backed by C, which the chain still holds.
func TestACancelBeforeTheResultsChainLeavesItConsistent(t *testing.T) {
	t.Parallel()

	mem, merge, job := commitUnderO(t)
	hooked := layersStore{InMemory: mem, layers: &hookedLayers{
		SharedLayerStore: mem.SharedLayers(), on: layer.ObjectName(space, "0000000b"),
		hook: func() error { return layer.CancelMerge(context.Background(), mem, "vm-a-0001") },
	}}

	_, err := layer.StepMerge(context.Background(), hooked, reported(4, job, crdv1alpha1.ResourceSharedMergeDone), merge,
		mergeNow())
	if err == nil {
		t.Fatal("the result was written over a cancel")
	}

	// The flow goes on to close the records.
	passes(t, mem, merge, layer.MergeClosingGrowth)
	chainMatches(t, mem)

	if vol := volumeOf(t, mem); !slices.Equal(chainIDs(&vol), []string{"0000000a", "0000000b", "0000000c"}) {
		t.Fatalf("chain %v", chainIDs(&vol))
	}
}

// M5: a result whose chain was written but whose pass stopped before O's
// backing moved is finished by the next pass, whatever moved the epoch
// since, before the records go.
func TestAResultsChainWrittenIsFinished(t *testing.T) {
	t.Parallel()

	mem, merge, job := commitUnderO(t)
	// The write of O's backing is lost.
	hooked := layersStore{InMemory: mem, layers: lostWrite{SharedLayerStore: mem.SharedLayers(), on: layer.ObjectName(space, "0000000c")}}

	_, err := layer.StepMerge(context.Background(), hooked, reported(4, job, crdv1alpha1.ResourceSharedMergeDone), merge,
		mergeNow())
	if err == nil {
		t.Fatal("the lost write went unnoticed")
	}

	bumpEpoch(t, mem, nil)
	passes(t, mem, merge, layer.MergeClosingGrowth)
	chainMatches(t, mem)

	if vol := volumeOf(t, mem); !slices.Equal(chainIDs(&vol), []string{"0000000a", "0000000c"}) {
		t.Fatalf("chain %v", chainIDs(&vol))
	}
}

// lostWrite fails every write to the layer named on without making it.
type lostWrite struct {
	store.SharedLayerStore

	on string
}

func (l lostWrite) Update(ctx context.Context, name string,
	mutate store.LayerMutation,
) (crdv1alpha1.SharedLayer, error) {
	if name == l.on {
		return crdv1alpha1.SharedLayer{}, errWriteLost
	}

	out, err := l.SharedLayerStore.Update(ctx, name, mutate)
	if err != nil {
		return out, fmt.Errorf("update %s: %w", name, err)
	}

	return out, nil
}
