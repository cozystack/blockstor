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
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/store/k8s"
)

// An undo by group id goes by the snapshot it marked: one of the group that
// replaced the snapshot it first read is the one it deletes and waits for,
// and while a satellite holds that one the undo answers it as pending.
func TestUndoSnapshotByGroupWaitsForTheOneItMarked(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	if err := crdv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}

	base := fake.NewClientBuilder().WithScheme(scheme).Build()

	ctx := t.Context()

	first := apiv1.Snapshot{ResourceName: "pvc-a", Name: "s1", GroupID: "mine"}
	if err := k8s.New(base).Snapshots().Create(ctx, &first); err != nil {
		t.Fatal(err)
	}

	replaced := false

	cli := interceptor.NewClient(base, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := c.List(ctx, list, opts...); err != nil {
				return err //nolint:wrapcheck // pass-through test double
			}

			snaps, ok := list.(*crdv1alpha1.SnapshotList)
			if !ok || replaced || len(snaps.Items) != 1 {
				return nil
			}

			// The undo has read the first snapshot; another of its group
			// takes the name, held by a satellite.
			replaced = true

			old := snaps.Items[0].DeepCopy()
			if err := c.Delete(ctx, old); err != nil {
				return err //nolint:wrapcheck // pass-through test double
			}

			next := old.DeepCopy()
			next.ResourceVersion = ""
			next.UID = types.UID("replacement")
			next.Finalizers = []string{"test.blockstor.org/satellite"}

			return c.Create(ctx, next)
		},
	})

	undoCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()

	err := store.UndoSnapshot(undoCtx, k8s.New(cli), "pvc-a", "s1", store.SnapshotOwner{GroupID: "mine"}, 10*time.Millisecond)
	if !replaced {
		t.Fatal("the snapshot was never replaced")
	}

	if !errors.Is(err, store.ErrSnapshotDeletePending) {
		t.Errorf("got %v, want ErrSnapshotDeletePending for the held replacement", err)
	}

	var left crdv1alpha1.SnapshotList
	if err := base.List(ctx, &left); err != nil {
		t.Fatal(err)
	}

	if len(left.Items) != 1 || left.Items[0].UID != "replacement" || left.Items[0].DeletionTimestamp.IsZero() {
		t.Errorf("want the replacement deleted and held, got %#v", left.Items)
	}
}
