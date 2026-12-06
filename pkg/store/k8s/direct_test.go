// SPDX-License-Identifier: Apache-2.0

package k8s_test

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/store/k8s"
)

// laggingStore is a store whose client answers as a cache that lags: it
// holds the objects as they were, the API reader as they are now.
func laggingStore(t *testing.T, was, now []client.Object) *k8s.Store {
	t.Helper()

	scheme := runtime.NewScheme()
	if err := crdv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	build := func(objs []client.Object) client.Client {
		return fake.NewClientBuilder().WithScheme(scheme).
			WithStatusSubresource(&crdv1alpha1.SharedLayer{}, &crdv1alpha1.SharedVolume{}).
			WithObjects(objs...).Build()
	}

	return k8s.NewWithAPIReader(build(was), build(now))
}

func pristineVolume(pristine bool) *crdv1alpha1.SharedVolume {
	return &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "vm-a-00000"},
		Spec: crdv1alpha1.SharedVolumeSpec{
			SharedSpaceID: "san-a", ResourceDefinition: "vm-a", Format: crdv1alpha1.SharedVolumeFormatQcow2,
			Top: &crdv1alpha1.SharedVolumeTop{ID: "0000000a", LVName: "bsl_0000000a", Pristine: pristine},
		},
	}
}

// The direct reads of a volume go past the cache (S9, S22).
func TestSharedVolumeDirectReadsPassTheCache(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := laggingStore(t, []client.Object{pristineVolume(true)}, []client.Object{pristineVolume(false)})

	cached, err := st.SharedVolumes().Get(ctx, "vm-a-00000")
	if err != nil || !cached.Spec.Top.Pristine {
		t.Fatalf("the cached read: %+v, %v", cached.Spec.Top, err)
	}

	got, err := st.SharedVolumes().GetDirect(ctx, "vm-a-00000")
	if err != nil || got.Spec.Top.Pristine {
		t.Fatalf("GetDirect = %+v, %v", got.Spec.Top, err)
	}

	list, err := st.SharedVolumes().ListDirect(ctx)
	if err != nil || len(list) != 1 || list[0].Spec.Top.Pristine {
		t.Fatalf("ListDirect = %+v, %v", list, err)
	}
}

// The direct reads of the layers, the snapshot layers and the space go
// past the cache (S22, S25).
func TestSharedLayerDirectReadsPassTheCache(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	layerAs := func(removing bool) *crdv1alpha1.SharedLayer {
		return &crdv1alpha1.SharedLayer{
			ObjectMeta: metav1.ObjectMeta{Name: "san-a.0000000a"},
			Spec:       crdv1alpha1.SharedLayerSpec{SharedSpaceID: "san-a", ID: "0000000a", LVName: "bsl_0000000a", Removing: removing},
		}
	}
	snapWith := func(layers ...crdv1alpha1.SnapshotSharedLayer) *crdv1alpha1.Snapshot {
		return &crdv1alpha1.Snapshot{
			ObjectMeta: metav1.ObjectMeta{Name: "vm-a.s1"},
			Spec:       crdv1alpha1.SnapshotSpec{ResourceDefinitionName: "vm-a", SnapshotName: "s1", SharedLayers: layers},
		}
	}
	spaceAs := func(vg string) *crdv1alpha1.SharedSpace {
		return &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "san-a"}, Spec: crdv1alpha1.SharedSpaceSpec{VGName: vg}}
	}

	st := laggingStore(t,
		[]client.Object{layerAs(false), snapWith(), spaceAs("was")},
		[]client.Object{layerAs(true), snapWith(crdv1alpha1.SnapshotSharedLayer{Layer: "san-a.0000000a"}), spaceAs("now")})

	if cached, err := st.SharedLayers().Get(ctx, "san-a.0000000a"); err != nil || cached.Spec.Removing {
		t.Fatalf("the cached read: %+v, %v", cached.Spec, err)
	}

	if got, err := st.SharedLayers().GetDirect(ctx, "san-a.0000000a"); err != nil || !got.Spec.Removing {
		t.Fatalf("GetDirect = %+v, %v", got.Spec, err)
	}

	if list, err := st.SharedLayers().ListDirect(ctx); err != nil || len(list) != 1 || !list[0].Spec.Removing {
		t.Fatalf("ListDirect = %+v, %v", list, err)
	}

	if cached, err := st.SnapshotLayers().List(ctx); err != nil || len(cached) != 0 {
		t.Fatalf("the cached snapshot layers: %+v, %v", cached, err)
	}

	if refs, err := st.SnapshotLayers().ListDirect(ctx); err != nil || len(refs) != 1 || refs[0].Layer != "san-a.0000000a" {
		t.Fatalf("SnapshotLayers ListDirect = %+v, %v", refs, err)
	}

	if cached, err := st.SharedSpaces().Get(ctx, "san-a"); err != nil || cached.Spec.VGName != "was" {
		t.Fatalf("the cached space: %+v, %v", cached.Spec, err)
	}

	if space, err := st.SharedSpaces().GetDirect(ctx, "san-a"); err != nil || space.Spec.VGName != "now" {
		t.Fatalf("SharedSpaces GetDirect = %+v, %v", space.Spec, err)
	}
}
