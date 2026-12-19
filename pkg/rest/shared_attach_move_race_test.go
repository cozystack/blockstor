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

package rest

import (
	"context"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/store"
)

// racingStore is the in-memory store whose next attach write, once armed,
// first lets another call's write land: the volume changed between the
// door's read and its own write.
type racingStore struct {
	*store.InMemory

	vols *racingVolumes
}

func (s *racingStore) SharedVolumes() store.SharedVolumeStore { return s.vols }

type racingVolumes struct {
	store.SharedVolumeStore

	mu     sync.Mutex
	before func(ctx context.Context, inner store.SharedVolumeStore)
}

func (v *racingVolumes) UpdateAttach(ctx context.Context, name string, decide store.AttachDecision,
) (crdv1alpha1.SharedVolume, error) {
	v.mu.Lock()
	before := v.before
	v.before = nil
	v.mu.Unlock()

	if before != nil {
		before(ctx, v.SharedVolumeStore)
	}

	return v.SharedVolumeStore.UpdateAttach(ctx, name, decide) //nolint:wrapcheck // the store's own answer
}

func (v *racingVolumes) arm(before func(ctx context.Context, inner store.SharedVolumeStore)) {
	v.mu.Lock()
	defer v.mu.Unlock()

	v.before = before
}

// D59: the door decides on the ask against the volume as its write finds
// it, not as it read it. Here n3 became a second consumer between the
// door's read and its ask: n1 is no longer the one active node, so
// nothing is asked and nothing waited for, and the call ends at the gate
// as a third node.
func TestAQcow2MoveAsksNothingWhenTheVolumeChangedSinceTheRead(t *testing.T) {
	t.Parallel()

	inner := seedSharedVolume(t, crdv1alpha1.SharedVolumeFormatQcow2)
	st := &racingStore{InMemory: inner, vols: &racingVolumes{SharedVolumeStore: inner.SharedVolumes()}}
	base := startSharedServer(t, st)

	code, out := makeAvailable(t, base, "n1", "")
	if code != http.StatusOK {
		t.Fatalf("n1: %d %s", code, out)
	}

	first := attachOf(t, inner).Epoch
	reportAs(t, inner, "n1", crdv1alpha1.ResourceSharedStateActive, first, false)

	st.vols.arm(func(ctx context.Context, vols store.SharedVolumeStore) {
		_, err := vols.UpdateAttach(ctx, thickVolume,
			func(fresh *crdv1alpha1.SharedVolume) (crdv1alpha1.SharedVolumeAttach, bool, error) {
				next := fresh.Spec.Attach.DeepCopy()
				next.Epoch++
				next.Nodes = []string{"n1", "n3"}

				return *next, true, nil
			})
		if err != nil {
			t.Errorf("the other call's write: %v", err)
		}
	})

	start := time.Now()

	code, out = makeAvailable(t, base, "n2", "")
	if code == http.StatusOK {
		t.Fatalf("n2 got a third node: %d %s", code, out)
	}

	cur := attachOf(t, inner)
	if cur.Epoch != first+1 || !slices.Equal(cur.Nodes, []string{"n1", "n3"}) || cur.WriterNode != "n1" {
		t.Fatalf("attach %+v: an ask was written on top of the other call's write", cur)
	}

	if took := time.Since(start); took > 250*time.Millisecond {
		t.Fatalf("the call waited %v for a report nobody asked for", took)
	}
}
