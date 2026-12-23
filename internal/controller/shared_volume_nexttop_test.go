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
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	"github.com/cozystack/blockstor/pkg/store"
)

// nextTopGrace is the controller's sharedNextTopGrace: the take's
// deadline and a minute.
const nextTopGrace = 3 * time.Minute

// S31, review r3 M5: the next top of a snapshot deleted mid-take, which
// no take abandons, leaves the record once the grace passed, not before;
// so does one whose take failed or was aborted without abandoning it.
// One a live take drives stays, and a live take of another next top
// does not hold it.
func TestTheSweepClearsANextTopNoTakeDrives(t *testing.T) {
	t.Parallel()

	cases := map[string]struct {
		change func(t *testing.T, cli client.Client, snap *blockstoriov1alpha1.Snapshot)
		swept  bool
	}{
		"deleted": {
			// A finalizer keeps the snapshot listed while it is deleted.
			change: func(t *testing.T, cli client.Client, snap *blockstoriov1alpha1.Snapshot) {
				t.Helper()

				snap.Finalizers = []string{"test/hold"}
				if err := cli.Update(t.Context(), snap); err != nil {
					t.Fatal(err)
				}

				if err := cli.Delete(t.Context(), snap); err != nil {
					t.Fatal(err)
				}
			},
			swept: true,
		},
		"another next top": {
			change: func(t *testing.T, cli client.Client, snap *blockstoriov1alpha1.Snapshot) {
				t.Helper()

				snap.Annotations[blockstoriov1alpha1.SnapshotAnnotationSharedTakePrefix+"0"] = takeTop + ":0b0b0b0b"
				if err := cli.Update(t.Context(), snap); err != nil {
					t.Fatal(err)
				}
			},
			swept: true,
		},
		// Review r4 MINOR 5: a take that ended without abandoning its
		// next top drives it no more.
		"failed": {
			change: func(t *testing.T, cli client.Client, snap *blockstoriov1alpha1.Snapshot) {
				t.Helper()

				snap.Status.Flags = append(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagFailed)
				if err := cli.Status().Update(t.Context(), snap); err != nil {
					t.Fatal(err)
				}
			},
			swept: true,
		},
		"aborted": {
			change: func(t *testing.T, cli client.Client, snap *blockstoriov1alpha1.Snapshot) {
				t.Helper()

				snap.Spec.AbortReason = "aborted by the test"
				if err := cli.Update(t.Context(), snap); err != nil {
					t.Fatal(err)
				}
			},
			swept: true,
		},
		"live": {change: func(*testing.T, client.Client, *blockstoriov1alpha1.Snapshot) {}},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cli := takeFixture(t, nil)
			takeReconcile(t, cli, takeStart)

			if vol := takeVolume(t, cli); vol.Spec.NextTop == nil || vol.Spec.NextTop.ID != takeNext {
				t.Fatalf("the take asked for no next top: %+v", vol.Spec)
			}

			snap := takeSnapshot(t, cli)
			tc.change(t, cli, &snap)

			now := takeStart.Add(time.Second)
			r := &controllerpkg.SharedVolumeReconciler{Client: cli, Now: func() time.Time { return now }}
			req := reconcile.Request{NamespacedName: client.ObjectKey{Name: store.SharedVolumeName("pvc-1", 0)}}

			res, err := r.ReconcileSharedVolume(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}

			// A driven next top is looked at again too: the deletion of
			// its snapshot does not wake the volume.
			if res.RequeueAfter != nextTopGrace {
				t.Fatalf("not due at the grace: %+v", res)
			}

			if vol := takeVolume(t, cli); vol.Spec.NextTop == nil {
				t.Fatal("swept before the grace")
			}

			now = now.Add(nextTopGrace)

			if _, err := r.ReconcileSharedVolume(t.Context(), req); err != nil {
				t.Fatal(err)
			}

			if vol := takeVolume(t, cli); (vol.Spec.NextTop == nil) != tc.swept {
				t.Fatalf("after the grace: %+v", vol.Spec.NextTop)
			}
		})
	}
}
