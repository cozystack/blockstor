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
