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
	"errors"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

var errHoldRefused = errors.New("the hold is refused")

// Review r4 MINOR 8: after a timeout in a row the controller holds the
// commit off for the grown hold, and a hold whose write failed is the
// same timeout on its retry, not the next.
func TestSharedMergeHoldsLongerAfterATimeoutInARow(t *testing.T) {
	t.Parallel()

	base, merge := mergeFixture(t)
	writerReports(t, base, 3, takeTop)

	// Every hold of the first try is refused, so none stands.
	refusing := false
	cli := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if l, ok := obj.(*blockstoriov1alpha1.SharedLayer); ok && l.Spec.MergeHold != nil && refusing {
				return errHoldRefused
			}

			return c.Update(ctx, obj, opts...)
		},
	})

	start := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	now := start
	r := &controllerpkg.SharedMergeReconciler{
		Client: cli, Shared: storek8s.New(cli), Store: storek8s.New(cli), Now: func() time.Time { return now },
	}
	req := reconcile.Request{NamespacedName: client.ObjectKey{Name: store.SharedVolumeName("pvc-1", 0)}}

	// One timeout of this commit's layer before.
	r.MergeTimedOut(merge, start)

	reconcileWith := func() error {
		_, err := r.Reconcile(t.Context(), req)

		return err
	}

	if err := reconcileWith(); err != nil {
		t.Fatal(err)
	}

	mergeLayerStatus(t, base, mergeBase, func(s *blockstoriov1alpha1.SharedLayerStatus) {
		s.Permission = blockstoriov1alpha1.SharedLayerPermissionReadWrite
	})

	if err := reconcileWith(); err != nil {
		t.Fatal(err)
	}

	now = now.Add(layer.ExtensionWait)
	refusing = true

	if err := reconcileWith(); !errors.Is(err, errHoldRefused) {
		t.Fatalf("the refused hold: %v", err)
	}

	refusing = false

	if err := reconcileWith(); err != nil {
		t.Fatal(err)
	}

	for _, id := range []string{mergeBase, mergeTop} {
		hold := mergeLayer(t, base, id).Spec.MergeHold
		if want := now.Add(2 * layer.ExtensionHoldFor); hold == nil || !hold.Until.Time.Equal(want) {
			t.Fatalf("the hold of %s %+v, want until %s", id, hold, want)
		}
	}
}
