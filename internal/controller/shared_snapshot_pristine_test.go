// SPDX-License-Identifier: Apache-2.0

package controller_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

// staleVolumes answers Get with the volume as it was, as a lagging
// informer cache does; GetDirect reads the API server.
type staleVolumes struct {
	store.SharedVolumeStore

	before blockstoriov1alpha1.SharedVolume
}

func (s staleVolumes) Get(context.Context, string) (blockstoriov1alpha1.SharedVolume, error) {
	return *s.before.DeepCopy(), nil
}

type staleVolumeStore struct {
	store.SharedStore

	vols staleVolumes
}

func (s staleVolumeStore) SharedVolumes() store.SharedVolumeStore { return s.vols }

// S9, review r1 M2: the plan of a restored volume's snapshot reads the
// volume directly: a top written to since, though a lagging cache still
// shows it pristine, is frozen under a new top instead of naming the
// layer under it.
func TestSharedSnapshotPlansOnADirectRead(t *testing.T) {
	t.Parallel()

	cli := takeFixture(t, func(v *blockstoriov1alpha1.SharedVolume) {
		v.Spec.Top.Pristine = true
		v.Spec.Chain = []blockstoriov1alpha1.SharedChainEntry{
			{Layer: layer.ObjectName("san-a", "0b0b0b0b"), ID: "0b0b0b0b", LVName: layer.LVName("0b0b0b0b")},
		}
	})
	before := takeVolume(t, cli)

	// A grant took the pristine mark off and the guest wrote; the
	// volume was released again since.
	written := before.DeepCopy()
	written.Spec.Top.Pristine = false
	written.Spec.Attach.Epoch = 5

	if err := cli.Update(t.Context(), written); err != nil {
		t.Fatal(err)
	}

	shared := storek8s.New(cli)
	r := &controllerpkg.SharedSnapshotReconciler{
		SnapshotReconciler: controllerpkg.SnapshotReconciler{Client: cli},
		Shared:             staleVolumeStore{SharedStore: shared, vols: staleVolumes{SharedVolumeStore: shared.SharedVolumes(), before: before}},
		Random:             bytes.NewReader([]byte{10, 10, 10, 10, 11, 11, 11, 11}),
		Now:                func() time.Time { return takeStart },
	}

	_, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: "pvc-1.snap1"}})
	if err != nil {
		t.Fatal(err)
	}

	snap := takeSnapshot(t, cli)
	if got := snap.Annotations[blockstoriov1alpha1.SnapshotAnnotationSharedTakePrefix+"0"]; got != takeTop+":"+takeNext {
		t.Fatalf("plan %q", got)
	}
}
