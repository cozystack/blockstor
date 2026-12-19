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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

const takenFrom = "san-a.0000000a"

// k8sRestored is a Kubernetes store over a fake API server that holds the
// volume a restore from takenFrom made, never granted. Its cache, the
// client's reads, sees no SharedVolume; a delete of one first runs
// beforeDelete with the API server's client.
func k8sRestored(t *testing.T, beforeDelete func(ctx context.Context, cli client.WithWatch)) (*storek8s.Store, client.Reader) {
	t.Helper()

	scheme := runtime.NewScheme()
	if err := crdv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	vol := &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: restored, Labels: map[string]string{take.LabelRestoredFrom: takenFrom}},
		Spec: crdv1alpha1.SharedVolumeSpec{
			SharedSpaceID: "san-a", ResourceDefinition: "pvc-2", Format: crdv1alpha1.SharedVolumeFormatQcow2,
			Chain: []crdv1alpha1.SharedChainEntry{{Layer: takenFrom, ID: "0000000a", LVName: "bsl_0000000a"}},
			Top:   &crdv1alpha1.SharedVolumeTop{ID: "0000000b", LVName: "bsl_0000000b", Pristine: true},
		},
	}

	src := &crdv1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: takenFrom},
		Spec:       crdv1alpha1.SharedLayerSpec{SharedSpaceID: "san-a", ID: "0000000a", LVName: "bsl_0000000a"},
	}

	api := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&crdv1alpha1.SharedVolume{}).WithObjects(vol, src).Build()

	cache := interceptor.NewClient(api, interceptor.Funcs{
		Get: func(ctx context.Context, cli client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*crdv1alpha1.SharedVolume); ok {
				return apierrors.NewNotFound(schema.GroupResource{Resource: "sharedvolumes"}, key.Name)
			}

			return cli.Get(ctx, key, obj, opts...)
		},
		Delete: func(ctx context.Context, cli client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*crdv1alpha1.SharedVolume); ok && beforeDelete != nil {
				beforeDelete(ctx, cli)
			}

			return cli.Delete(ctx, obj, opts...)
		},
	})

	return storek8s.NewWithAPIReader(cache, api), api
}

// bumpStatus writes the volume's status, as the coordinator does: the
// spec and labels stay, the resourceVersion moves.
func bumpStatus(ctx context.Context, t *testing.T, cli client.Client) {
	t.Helper()

	var vol crdv1alpha1.SharedVolume
	if err := cli.Get(ctx, client.ObjectKey{Name: restored}, &vol); err != nil {
		t.Error(err)

		return
	}

	vol.Status.PhysicalSizeKib++
	if err := cli.Status().Update(ctx, &vol); err != nil {
		t.Error(err)
	}
}

// S10, review r3 MINOR 7 and 10: the undo of a restore over Kubernetes
// reads the volume past a cache that does not see it yet, and a delete
// that lost to a status write reads it again and takes it back; one
// that keeps losing is an error, not a silent success.
func TestUnrestoreOverKubernetes(t *testing.T) {
	t.Parallel()

	target := &take.Target{Definition: "pvc-2", VolumeNumber: 0}

	for name, tc := range map[string]struct {
		bumps int
		fails bool
	}{
		"unchanged":         {},
		"a status write":    {bumps: 1},
		"writes throughout": {bumps: 100, fails: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			bumps := tc.bumps
			st, api := k8sRestored(t, func(ctx context.Context, cli client.WithWatch) {
				if bumps > 0 {
					bumps--

					bumpStatus(ctx, t, cli)
				}
			})

			chain := []crdv1alpha1.SharedChainEntry{{Layer: takenFrom, ID: "0000000a", LVName: "bsl_0000000a"}}

			err := take.Unrestore(t.Context(), st, takenFrom, chain, target)
			if (err != nil) != tc.fails || (err != nil && !errors.Is(err, store.ErrChanged)) {
				t.Fatalf("unrestore: %v", err)
			}

			err = api.Get(t.Context(), client.ObjectKey{Name: restored}, &crdv1alpha1.SharedVolume{})
			if gone := apierrors.IsNotFound(err); gone == tc.fails {
				t.Fatalf("gone %v: %v", gone, err)
			}
		})
	}
}
