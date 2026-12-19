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

package controller_test

import (
	"context"
	"slices"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

// D61: a space is never given a member without the finalizer of its
// removal. A delete that lands right after the first members are written
// holds the space for its teardown, which the members' keys and the
// coordinator's Lease wait for, instead of dropping it without one.
func TestASpaceGetsItsFinalizerBeforeItsMembers(t *testing.T) {
	t.Parallel()

	base, ok := sharedFixture(t, propNode("n1", nil),
		&blockstoriov1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "san-a"}}).(client.WithWatch)
	if !ok {
		t.Fatal("the fixture's client cannot watch")
	}

	deleted := false

	cli := interceptor.NewClient(base, interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			err := c.Update(ctx, obj, opts...)

			space, isSpace := obj.(*blockstoriov1alpha1.SharedSpace)
			if err != nil || !isSpace || deleted || len(space.Spec.Members) == 0 {
				return err
			}

			// `sp d` of the space lands right after its members.
			deleted = true

			return c.Delete(ctx, space.DeepCopy())
		},
	})

	reconcileSpace(t, &controllerpkg.FenceReconciler{Client: cli, Store: storek8s.New(cli)})

	if !deleted {
		t.Fatal("the space was given no member")
	}

	var space blockstoriov1alpha1.SharedSpace
	if err := base.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &space); err != nil {
		t.Fatalf("a space with members went without its teardown: %v", err)
	}

	if space.DeletionTimestamp.IsZero() || !slices.Contains(space.Finalizers, blockstoriov1alpha1.SharedSpaceFinalizer) {
		t.Fatalf("want the deleted space held by the finalizer of its removal, got %+v", space.ObjectMeta)
	}
}
