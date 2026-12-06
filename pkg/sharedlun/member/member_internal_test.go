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

package member

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

type devices map[string][]string

func (d devices) Resolve(_ context.Context, uuids []string) ([]string, error) {
	var out []string

	for _, uuid := range uuids {
		if len(d[uuid]) != 1 {
			return nil, vg.ErrDeviceNotFound
		}

		out = append(out, d[uuid][0])
	}

	return out, nil
}

func (d devices) Scan(context.Context) (map[string][]string, error) { return d, nil }

func newClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()

	scheme := runtime.NewScheme()
	if err := crdv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	return fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&crdv1alpha1.SharedSpace{}).WithObjects(objs...).Build()
}

func space(mutate func(*crdv1alpha1.SharedSpace)) *crdv1alpha1.SharedSpace {
	s := &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a", Annotations: map[string]string{}},
		Spec:       crdv1alpha1.SharedSpaceSpec{VGName: "san_a"},
	}
	mutate(s)

	return s
}

func lun() *vg.Fake {
	lvm := vg.NewFake()
	lvm.VGName, lvm.UUID, lvm.SizeKib = "san_a", "vg-uuid", 1<<20
	lvm.Labels["/dev/sdb"] = "pv-uuid"

	return lvm
}

// 4.3: a node's pool is usable only when it sees a VG with the recorded
// UUID on the recorded PV.
func TestCheckPool(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		vgUUID string
		devs   devices
		want   string
	}{
		"sees it":         {"vg-uuid", devices{"pv-uuid": {"/dev/sdb"}}, ""},
		"another VG":      {"other-uuid", devices{"pv-uuid": {"/dev/sdb"}}, ReasonVGMismatch},
		"no device":       {"vg-uuid", devices{}, ReasonDevicesNotFound},
		"not initialised": {"", devices{"pv-uuid": {"/dev/sdb"}}, ReasonNotInitialized},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cli := newClient(t, space(func(s *crdv1alpha1.SharedSpace) {
				s.Status.VGUUID = tc.vgUUID
				s.Status.PVUUIDs = []string{"pv-uuid"}
			}))
			m := &Member{Node: "node-a", Client: cli, LVM: lun(), Devices: tc.devs, Log: logr.Discard()}

			got := m.CheckPool(t.Context(), "san-a")
			if got.Reason != tc.want || (tc.want == "" && got.TotalKib != 1<<20) {
				t.Fatalf("got %+v, want reason %q", got, tc.want)
			}
		})
	}
}

// 4.3: sp create with no SharedSpace adopts a hand-made VG from what the
// named node reads, and refuses one with autoactivation on (D7).
func TestAdopt(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		autoactivation bool
		adoptNode      string
		want           string
	}{
		"adopted":             {false, "node-a", ""},
		"autoactivation on":   {true, "node-a", ReasonAutoactivationEnabled},
		"another node adopts": {false, "node-b", ReasonNotInitialized},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			lvm := lun()
			lvm.AutoActivation = tc.autoactivation
			cli := newClient(t, space(func(s *crdv1alpha1.SharedSpace) {
				s.Annotations[crdv1alpha1.SharedSpaceAdoptNodeAnnotation] = tc.adoptNode
			}))
			m := &Member{Node: "node-a", Client: cli, LVM: lvm, Devices: devices{"pv-uuid": {"/dev/sdb"}}, Log: logr.Discard()}

			got := m.CheckPool(t.Context(), "san-a")
			if got.Reason != tc.want {
				t.Fatalf("got %+v, want %q", got, tc.want)
			}

			var stored crdv1alpha1.SharedSpace
			_ = cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &stored)

			if adopted := stored.Status.VGUUID == "vg-uuid"; adopted != (tc.want == "") {
				t.Fatalf("status %+v", stored.Status)
			}

			if tc.autoactivation && !meta.IsStatusConditionFalse(stored.Status.Conditions, crdv1alpha1.SharedSpaceConditionInitialized) {
				t.Fatalf("conditions %+v", stored.Status.Conditions)
			}

			if len(lvm.Writes()) != 0 {
				t.Fatalf("adoption wrote %v", lvm.Writes())
			}
		})
	}
}

type busy bool

func (b busy) LVMBusy([]string) (bool, string, error) { return bool(b), "42: lvcreate san_a", nil }

// D30: a node does not stand while an LVM command of an earlier run of it
// is alive on the host; once none is, it clears its old claim and stands.
// The claim is read when the candidate first reaches for the Lease: the
// term it starts claims the space again once it holds the Lease, so a read
// after sync races that term.
func TestRunnerStandsOnlyWhenIdle(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		busy  bool
		stood bool
	}{
		"busy": {true, false},
		"idle": {false, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			pool := &crdv1alpha1.StoragePool{
				ObjectMeta: metav1.ObjectMeta{Name: "san.node-a"},
				Spec: crdv1alpha1.StoragePoolSpec{
					NodeName: "node-a", PoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a",
				},
			}
			sp := space(func(s *crdv1alpha1.SharedSpace) {
				s.Status.VGUUID = "vg-uuid"
				s.Status.PVUUIDs = []string{"pv-uuid"}
				s.Status.Coordinator.Node = "node-a"
			})
			cli := newClient(t, pool, sp)

			// The claim as it stands when the candidate first reaches
			// for the Lease, before any term of it runs.
			claimAtStand := make(chan string, 1)

			var once sync.Once

			leases := kubefake.NewClientset()
			leases.PrependReactor("*", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
				once.Do(func() {
					var stored crdv1alpha1.SharedSpace
					_ = cli.Get(context.Background(), client.ObjectKey{Name: "san-a"}, &stored)
					claimAtStand <- stored.Status.Coordinator.Node
				})

				return false, nil, nil
			})

			r := &Runner{
				Member:    Member{Node: "node-a", Client: cli, LVM: lun(), Devices: devices{"pv-uuid": {"/dev/sdb"}}, Log: logr.Discard()},
				Processes: busy(tc.busy), Timings: coordinator.DefaultTimings(), Interval: time.Hour,
				Namespace: "default", Leases: leases.CoordinationV1(), BackupDir: t.TempDir(),
			}

			ctx, cancel := context.WithCancel(t.Context())

			// The term writes into BackupDir: it has to be gone before
			// the test's cleanup removes the directory.
			defer r.candidates.Wait()
			defer cancel()

			r.sync(ctx)

			r.mu.Lock()
			_, stood := r.running["san-a"]
			r.mu.Unlock()

			if stood != tc.stood {
				t.Fatalf("stood %v, want %v", stood, tc.stood)
			}

			if !tc.stood {
				var stored crdv1alpha1.SharedSpace
				_ = cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &stored)

				if stored.Status.Coordinator.Node != "node-a" {
					t.Fatalf("a busy node cleared its claim: coordinator.node %q", stored.Status.Coordinator.Node)
				}

				return
			}

			if claim := <-claimAtStand; claim != "" {
				t.Fatalf("stood with its old claim in place: coordinator.node %q", claim)
			}
		})
	}
}
