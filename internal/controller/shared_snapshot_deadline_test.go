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
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

var errSwitchRefused = errors.New("the switch is refused")

// Review r4 M2: a take whose step keeps failing in a way no retry
// mends, here the write of its switch, retries until the take's
// deadline and then fails, its next top cleared; it does not retry for
// good.
func TestSharedSnapshotFailsAtItsDeadlineOnAStepError(t *testing.T) {
	t.Parallel()

	base := takeFixture(t, nil)
	takeReconcile(t, base, takeStart)

	vol := takeVolume(t, base)
	vol.Status.NextTop = &blockstoriov1alpha1.SharedVolumeTopStatus{ID: takeNext, LVUUID: "u", PhysicalSizeKib: 4096}

	if err := base.Status().Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	// The switch, the write that makes the next top the top, is refused.
	cli := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if v, ok := obj.(*blockstoriov1alpha1.SharedVolume); ok && v.Spec.Top != nil && v.Spec.Top.ID == takeNext {
				return errSwitchRefused
			}

			return c.Update(ctx, obj, opts...)
		},
	})

	reconcileAt := func(now time.Time) error {
		r := &controllerpkg.SharedSnapshotReconciler{
			SnapshotReconciler: controllerpkg.SnapshotReconciler{Client: cli},
			Shared:             storek8s.New(cli),
			Random:             bytes.NewReader(nil),
			Now:                func() time.Time { return now },
		}

		_, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: "pvc-1.snap1"}})

		return err
	}

	if err := reconcileAt(takeStart.Add(time.Second)); !errors.Is(err, errSwitchRefused) {
		t.Fatalf("before the deadline: %v", err)
	}

	if snap := takeSnapshot(t, base); len(snap.Status.Flags) != 0 {
		t.Fatalf("ended before the deadline: %+v", snap.Status)
	}

	if err := reconcileAt(takeStart.Add(3 * time.Minute)); err != nil {
		t.Fatalf("past the deadline: %v", err)
	}

	if snap := takeSnapshot(t, base); !slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagFailed) {
		t.Fatalf("not failed past the deadline: %+v", snap.Status)
	}

	if vol := takeVolume(t, base); vol.Spec.NextTop != nil || vol.Spec.Top.ID != takeTop {
		t.Fatalf("the volume after the failure: %+v", vol.Spec)
	}
}
