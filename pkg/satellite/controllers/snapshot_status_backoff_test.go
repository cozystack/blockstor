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

package controllers

import (
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
)

func TestSnapshotStatusRetriesPastFiveConflicts(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	if err := blockstoriov1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("register Snapshot: %v", err)
	}

	snap := &blockstoriov1alpha1.Snapshot{ObjectMeta: metav1.ObjectMeta{Name: "rd.snap"}}
	const conflicts = 6

	attempts := 0
	cli := fake.NewClientBuilder().WithScheme(scheme).WithObjects(snap).WithStatusSubresource(snap).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, c client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				attempts++
				if attempts <= conflicts {
					gr := schema.GroupResource{Group: blockstoriov1alpha1.GroupVersion.Group, Resource: "snapshots"}

					return apierrors.NewConflict(gr, obj.GetName(), nil)
				}

				return errors.Wrap(c.SubResource(name).Update(ctx, obj, opts...), "write Snapshot status")
			},
		}).Build()

	r := &SnapshotReconciler{Client: cli, Config: Config{NodeName: "node-1"}}
	if err := r.stampSnapshotPerNodeSuspendAcked(t.Context(), snap); err != nil {
		t.Fatalf("stamp Snapshot after %d conflicts: %v", conflicts, err)
	}

	if attempts != conflicts+1 {
		t.Fatalf("write attempts = %d, want %d", attempts, conflicts+1)
	}
}
