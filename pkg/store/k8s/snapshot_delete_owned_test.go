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

package k8s_test

import (
	"context"
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/store/k8s"
)

// A snapshot of the group deleted and created again by somebody else
// between DeleteOwned's read and its delete is not deleted: the delete is
// made on the object read, and the replacement is checked again.
func TestDeleteOwnedLeavesASnapshotReplacedAfterItsRead(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	if err := crdv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}

	mine := &crdv1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-a.s1"},
		Spec:       crdv1alpha1.SnapshotSpec{ResourceDefinitionName: "pvc-a", SnapshotName: "s1", GroupID: "mine"},
	}

	replaced := false

	base := fake.NewClientBuilder().WithScheme(scheme).WithObjects(mine).Build()
	cli := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil || replaced {
				return err //nolint:wrapcheck // pass-through test double
			}

			replaced = true

			if err := c.Delete(ctx, mine.DeepCopy()); err != nil {
				return err //nolint:wrapcheck // pass-through test double
			}

			theirs := &crdv1alpha1.Snapshot{
				ObjectMeta: metav1.ObjectMeta{Name: "pvc-a.s1"},
				Spec:       crdv1alpha1.SnapshotSpec{ResourceDefinitionName: "pvc-a", SnapshotName: "s1"},
			}

			return c.Create(ctx, theirs)
		},
	})

	err := k8s.New(cli).Snapshots().DeleteOwned(context.Background(), "pvc-a", "s1", store.SnapshotOwner{GroupID: "mine"})
	if !errors.Is(err, store.ErrNotOwned) {
		t.Fatalf("got %v, want ErrNotOwned", err)
	}

	var left crdv1alpha1.Snapshot
	if err := base.Get(context.Background(), client.ObjectKey{Name: "pvc-a.s1"}, &left); err != nil {
		t.Fatalf("the replacement was deleted: %v", err)
	}

	if left.Spec.GroupID != "" {
		t.Fatalf("left %+v, want the replacement", left.Spec)
	}
}
