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

package rest

import (
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
)

// docs/shared-lun.md 9.6, D48, docs/cli-parity-known-deltas.md row 124:
// the pools of a shared space carry a Warning, with upstream's MASK_WARN
// so `linstor sp l` shows it in State, when the LUN serves no working
// reservation or the pool's node is fenced. A space whose reservation is
// held and persistent adds nothing.
func TestSharedPoolReservationWarnings(t *testing.T) {
	for name, tc := range map[string]struct {
		mutate func(*crdv1alpha1.SharedSpace)
		want   map[string]string // node -> substring of its warning; "" for none
	}{
		"enabled and persistent": {
			mutate: func(*crdv1alpha1.SharedSpace) {},
			want:   map[string]string{"n1": "", "n2": ""},
		},
		"unsupported": {
			mutate: func(s *crdv1alpha1.SharedSpace) {
				s.Status.Reservations = crdv1alpha1.SharedSpaceReservations{
					State: crdv1alpha1.SharedSpaceReservationsUnsupported, Reason: "refused",
				}
			},
			want: map[string]string{
				"n1": "the LUN does not support persistent reservations; the volumes of an unreachable node move to " +
					"another node only on the out-of-service taint or node lost, which are trusted as given",
				"n2": "the LUN does not support persistent reservations",
			},
		},
		"disabled": {
			mutate: func(s *crdv1alpha1.SharedSpace) {
				s.Spec.Reservations = crdv1alpha1.SharedSpaceReservationsDisabled
			},
			want: map[string]string{"n1": "reservations are disabled", "n2": "reservations are disabled"},
		},
		"not persistent": {
			mutate: func(s *crdv1alpha1.SharedSpace) { s.Status.Reservations.PersistThroughPowerLoss = false },
			want:   map[string]string{"n1": "fences are lost if the target restarts", "n2": "fences are lost"},
		},
		"not probed yet": {
			mutate: func(s *crdv1alpha1.SharedSpace) { s.Status.Reservations.State, s.Spec.ReservationsEnforced = "", false },
			want:   map[string]string{"n1": "reservations are not enabled yet", "n2": "trusted as given"},
		},
		// M2 of review r4: a coordinator on a device-mapper device with no
		// other member to take over leaves the space unprobed, and says so.
		"unprobed, coordinator on a multipath map": {
			mutate: func(s *crdv1alpha1.SharedSpace) {
				s.Status.Reservations.State, s.Spec.ReservationsEnforced = "", false
				s.Status.Coordinator.Node = "n1"
				s.Status.Reservations.Nodes[0] = crdv1alpha1.SharedSpaceNodeReservation{
					Node: "n1", State: crdv1alpha1.SharedSpaceNodeUnregistered, KeyEpoch: 1, Reason: reservation.ReasonDeviceMapper,
				}
			},
			want: map[string]string{
				"n1": "reservations are not enabled yet: the coordinator, node n1, cannot probe: device-mapper device",
				"n2": "no other member whose device takes reservation commands is ONLINE",
			},
		},
		// m1 of review r5: the dm coordinator's cause wins over a state
		// it found and left, Enabling and Disabled after Auto.
		"enabling, coordinator on a multipath map": {
			mutate: func(s *crdv1alpha1.SharedSpace) {
				s.Status.Reservations.State, s.Spec.ReservationsEnforced = crdv1alpha1.SharedSpaceReservationsEnabling, false
				s.Status.Coordinator.Node = "n1"
				s.Status.Reservations.Nodes[0] = crdv1alpha1.SharedSpaceNodeReservation{
					Node: "n1", State: crdv1alpha1.SharedSpaceNodeUnregistered, KeyEpoch: 1, Reason: reservation.ReasonDeviceMapper,
				}
			},
			want: map[string]string{"n1": "not enabled yet: the coordinator, node n1, cannot probe", "n2": "ONLINE"},
		},
		"auto after disabled": {
			mutate: func(s *crdv1alpha1.SharedSpace) {
				s.Status.Reservations = crdv1alpha1.SharedSpaceReservations{State: crdv1alpha1.SharedSpaceReservationsStateDisabled}
				s.Spec.ReservationsEnforced = false
			},
			want: map[string]string{"n1": "not enabled yet: spec.reservations is Auto again", "n2": "Auto again"},
		},
		"auto after disabled, coordinator on a multipath map": {
			mutate: func(s *crdv1alpha1.SharedSpace) {
				s.Status.Reservations = crdv1alpha1.SharedSpaceReservations{
					State: crdv1alpha1.SharedSpaceReservationsStateDisabled,
					Nodes: []crdv1alpha1.SharedSpaceNodeReservation{{
						Node: "n1", State: crdv1alpha1.SharedSpaceNodeUnregistered, KeyEpoch: 1, Reason: reservation.ReasonDeviceMapper,
					}},
				}
				s.Spec.ReservationsEnforced = false
				s.Status.Coordinator.Node = "n1"
			},
			want: map[string]string{"n1": "node n1, cannot probe: device-mapper device", "n2": "cannot probe"},
		},
		"probe retrying": {
			mutate: func(s *crdv1alpha1.SharedSpace) {
				s.Status.Reservations.State, s.Spec.ReservationsEnforced = "", false
				s.Status.Conditions = []metav1.Condition{{
					Type: crdv1alpha1.SharedSpaceConditionReservations, Status: metav1.ConditionFalse,
					Reason: coordinator.ReasonProbeRetrying, Message: "the keys cannot be read: sense key 0x7",
					LastTransitionTime: metav1.Now(),
				}}
			},
			want: map[string]string{"n1": "not enabled yet: the keys cannot be read: sense key 0x7", "n2": "sense key 0x7"},
		},
		"enabling": {
			mutate: func(s *crdv1alpha1.SharedSpace) {
				s.Status.Reservations.State = crdv1alpha1.SharedSpaceReservationsEnabling
				s.Spec.ReservationsEnforced = false
			},
			want: map[string]string{"n1": "reservations are being enabled", "n2": "trusted as given"},
		},
		"a fenced node": {
			mutate: func(s *crdv1alpha1.SharedSpace) {
				s.Spec.Members[1].Fenced, s.Spec.Members[1].Evidence = true, "tainted"
				s.Spec.Members[1].Preempted = true
				s.Status.Reservations.Nodes[1].State = crdv1alpha1.SharedSpaceNodeFenced
				s.Status.Reservations.Nodes[1].Preempted = true
			},
			want: map[string]string{
				"n1": "", "n2": "node n2 is fenced on shared space san-a (reservation key preempted); its volumes are stopped",
			},
		},
		"a node being fenced": {
			mutate: func(s *crdv1alpha1.SharedSpace) {
				s.Spec.Members[1].Fenced, s.Spec.Members[1].Evidence = true, "tainted"
			},
			want: map[string]string{
				"n1": "", "n2": "node n2 is being fenced on shared space san-a; its volumes stay where they are",
			},
		},
		// m2 of review r5: checks that reached no decision for a while.
		"a node whose check fails": {
			mutate: func(s *crdv1alpha1.SharedSpace) { s.Status.Reservations.Nodes[1].CheckFailing = "path failed" },
			want: map[string]string{
				"n1": "", "n2": "node n2 cannot check its reservation key on shared space san-a; the registration is kept " +
					"and the check repeated (path failed)",
			},
		},
		"a node whose check is stuck": {
			mutate: func(s *crdv1alpha1.SharedSpace) {
				s.Status.Reservations.Nodes[1].CheckFailing, s.Status.Reservations.Nodes[1].CheckStuck = "path failed", true
			},
			want: map[string]string{"n1": "", "n2": "no new volume of the space is placed on it"},
		},
		"a node that cannot register": {
			mutate: func(s *crdv1alpha1.SharedSpace) {
				s.Status.Reservations.Nodes[1].State = crdv1alpha1.SharedSpaceNodeUnregistered
				s.Status.Reservations.Nodes[1].Reason = "KeyCollision: n1"
			},
			want: map[string]string{"n1": "", "n2": "node n2 cannot register its reservation key"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			st := seedThickDefinition(t)
			space := &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "san-a"}}
			space.Spec.Members = []crdv1alpha1.SharedSpaceMember{{Node: "n1", KeyEpoch: 1}, {Node: "n2", KeyEpoch: 1}}
			space.Spec.ReservationsEnforced = true
			space.Status.Reservations = crdv1alpha1.SharedSpaceReservations{
				State: crdv1alpha1.SharedSpaceReservationsEnabled, PersistThroughPowerLoss: true,
				Nodes: []crdv1alpha1.SharedSpaceNodeReservation{
					{Node: "n1", State: crdv1alpha1.SharedSpaceNodeRegistered, KeyEpoch: 1},
					{Node: "n2", State: crdv1alpha1.SharedSpaceNodeRegistered, KeyEpoch: 1},
				},
			}
			tc.mutate(space)
			must(t, st.SharedSpaces().Create(t.Context(), space))

			base := startSharedServer(t, st)

			var pools []apiv1.StoragePool

			getJSON(t, base+"/v1/view/storage-pools", &pools)

			for i := range pools {
				want, ok := tc.want[pools[i].NodeName]
				if !ok {
					continue
				}

				checkWarning(t, pools[i].NodeName, pools[i].Reports, want)
			}

			var one apiv1.StoragePool

			getJSON(t, base+"/v1/nodes/n2/storage-pools/san", &one)
			checkWarning(t, "n2 (get)", one.Reports, tc.want["n2"])
		})
	}
}

func checkWarning(t *testing.T, node string, reports []apiv1.APICallRc, want string) {
	t.Helper()

	if want == "" {
		if len(reports) != 0 {
			t.Errorf("%s: want no report, got %+v", node, reports)
		}

		return
	}

	for _, rc := range reports {
		// Upstream MASK_WARN: the two top bits are 10.
		if uint64(rc.RetCode)>>62 == 2 && strings.Contains(rc.Message+" ("+rc.Cause+")", want) {
			return
		}
	}

	t.Errorf("%s: want a warning containing %q, got %+v", node, want, reports)
}

// QN11 of docs/shared-lun-qcow2.md: a qcow2 pool of a space without a
// held reservation is served, and its Warning says plainly what a false
// fence costs there; the raw pool of the same space does not say it.
func TestSharedQcow2PoolWarnsOfAFalseFence(t *testing.T) {
	st := seedThickDefinition(t)

	must(t, st.StoragePools().Create(t.Context(), &apiv1.StoragePool{
		StoragePoolName: "thin", NodeName: "n1", ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2,
		SharedSpaceID: "san-a", FreeCapacity: 1 << 30, TotalCapacity: 1 << 30,
	}))

	space := &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "san-a"}}
	space.Spec.Members = []crdv1alpha1.SharedSpaceMember{{Node: "n1", KeyEpoch: 1}}
	space.Status.Reservations = crdv1alpha1.SharedSpaceReservations{
		State: crdv1alpha1.SharedSpaceReservationsUnsupported, Reason: "refused",
	}
	must(t, st.SharedSpaces().Create(t.Context(), space))

	base := startSharedServer(t, st)

	var qcow2, raw apiv1.StoragePool

	getJSON(t, base+"/v1/nodes/n1/storage-pools/thin", &qcow2)
	getJSON(t, base+"/v1/nodes/n1/storage-pools/san", &raw)

	checkWarning(t, "qcow2", qcow2.Reports, "beyond what qemu-img check repairs")

	for _, rc := range raw.Reports {
		if strings.Contains(rc.Message, "qemu-img") {
			t.Fatalf("the raw pool warns of qcow2: %+v", rc)
		}
	}
}

// Q5 of the qcow2 stand: the satellite of one node stopped updating its
// pool, and a scheduler took the shared space's free capacity from that
// stale row. Every node's row of a shared pool shows the capacity the
// space's coordinator recorded; a node that does not see the volume
// group keeps its own, empty one.
func TestSharedPoolRowsShowTheSpaceCapacity(t *testing.T) {
	st := seedThickDefinition(t)
	ctx := t.Context()

	stale, err := st.StoragePools().Get(ctx, "n1", "san")
	must(t, err)

	stale.FreeCapacity, stale.TotalCapacity = 3<<20, 20<<20
	must(t, st.StoragePools().Update(ctx, &stale))

	blind, err := st.StoragePools().Get(ctx, "n2", "san")
	must(t, err)

	blind.PoolMissing, blind.FreeCapacity, blind.TotalCapacity = true, 0, 0
	must(t, st.StoragePools().Update(ctx, &blind))

	space := &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "san-a"}}
	space.Status.TotalCapacity, space.Status.FreeCapacity = 20<<20, 10<<20
	must(t, st.SharedSpaces().Create(ctx, space))

	base := startSharedServer(t, st)

	var pools []apiv1.StoragePool

	getJSON(t, base+"/v1/view/storage-pools", &pools)

	if len(pools) == 0 {
		t.Fatal("no pools")
	}

	for _, pool := range pools {
		want := int64(10 << 20)
		if pool.NodeName == "n2" {
			want = 0
		}

		if pool.FreeCapacity != want {
			t.Errorf("%s: free %d of %d KiB, want %d free", pool.NodeName, pool.FreeCapacity, pool.TotalCapacity, want)
		}
	}

	var one apiv1.StoragePool

	getJSON(t, base+"/v1/nodes/n1/storage-pools/san", &one)

	if one.FreeCapacity != 10<<20 {
		t.Errorf("get: free %d KiB", one.FreeCapacity)
	}
}
