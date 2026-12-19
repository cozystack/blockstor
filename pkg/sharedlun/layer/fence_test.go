// SPDX-License-Identifier: Apache-2.0

package layer_test

import (
	"context"
	"errors"
	"testing"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
)

// unenforcedSpaces answers every space with its fence no longer
// enforced.
type unenforcedSpaces struct {
	store.SharedSpaceStore
}

func (s unenforcedSpaces) Get(ctx context.Context, id string) (crdv1alpha1.SharedSpace, error) {
	space, err := s.SharedSpaceStore.Get(ctx, id)
	space.Spec.ReservationsEnforced = false

	return space, err //nolint:wrapcheck // the store's error as is
}

type unenforcedStore struct {
	*store.InMemory
}

func (s unenforcedStore) SharedSpaces() store.SharedSpaceStore {
	return unenforcedSpaces{SharedSpaceStore: s.InMemory.SharedSpaces()}
}

// 7.3, S25: a space that stops being enforced cancels its running
// commits, and a commit not started yet closes its records instead; a
// stream goes on.
func TestALostFenceCancelsACommit(t *testing.T) {
	t.Parallel()

	t.Run("running", func(t *testing.T) {
		t.Parallel()

		mem := mergeStore(t)
		merge := commitAB()
		startedMerge(t, mem, merge)

		state, err := layer.StepMerge(context.Background(), unenforcedStore{mem}, observed(4, 0), merge, mergeNow())
		if err != nil || state.Step != layer.MergeCancelled {
			t.Fatalf("step %+v, %v", state, err)
		}

		if vol := volumeOf(t, mem); vol.Spec.Merge != nil || vol.Spec.Attach.Epoch != 5 {
			t.Fatalf("volume %+v", vol.Spec)
		}
	})

	t.Run("not started", func(t *testing.T) {
		t.Parallel()

		mem := mergeStore(t)
		merge := takeCommit(t, mem)
		step(t, mem, observed(3, 0), merge, layer.MergeRechecked)
		layerStatus(t, mem, "0000000a", func(s *crdv1alpha1.SharedLayerStatus) {
			s.Permission = crdv1alpha1.SharedLayerPermissionReadWrite
		})

		state, err := layer.StepMerge(context.Background(), unenforcedStore{mem}, observed(3, 0), merge, mergeNow())

		var wait *layer.WaitError
		if err != nil || state.Step != layer.MergeClosingGrowth || !errors.As(state.Waits, &wait) ||
			wait.Reason != layer.WaitFenceNotEnforced {
			t.Fatalf("step %+v, %v", state, err)
		}

		if volumeOf(t, mem).Spec.Merge != nil {
			t.Fatal("a commit started on an unenforced space")
		}
	})

	t.Run("a stream", func(t *testing.T) {
		t.Parallel()

		mem := mergeStore(t)
		merge := &layer.Merge{
			Volume: "vm-a-0001", Node: writer, Epoch: 3, Kind: crdv1alpha1.SharedVolumeMergeStream,
			Layer: layer.ObjectName(space, "0000000b"),
		}
		startedMerge(t, mem, merge)

		state, err := layer.StepMerge(context.Background(), unenforcedStore{mem}, observed(4, 0), merge, mergeNow())
		if err != nil || state.Step != layer.MergeRunning {
			t.Fatalf("step %+v, %v", state, err)
		}
	})
}
