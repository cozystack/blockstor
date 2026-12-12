//go:build integration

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

package integration_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-logr/logr"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/internal/controller"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	"github.com/cozystack/blockstor/pkg/sharedlun/member"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
	"github.com/cozystack/blockstor/pkg/store"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
	"github.com/cozystack/blockstor/tests/integration/harness"
)

const teardownLeaseNamespace = "default"

// teardownDevices resolves the one PV of the LUN on every node.
type teardownDevices struct{}

func (teardownDevices) Resolve(_ context.Context, uuids []string) ([]string, error) {
	if len(uuids) != 1 || uuids[0] != "pv-uuid" {
		return nil, vg.ErrDeviceNotFound
	}

	return []string{"/dev/sdb"}, nil
}

func (teardownDevices) Scan(context.Context) (map[string][]string, error) {
	return map[string][]string{"pv-uuid": {"/dev/sdb"}}, nil
}

type idleHost struct{}

func (idleHost) LVMBusy([]string) (bool, string, error) { return false, "", nil }

func teardownLUN() *vg.Fake {
	lvm := vg.NewFake()
	lvm.VGName, lvm.UUID, lvm.SizeKib = "san_a", "vg-uuid", 1<<20
	lvm.Labels["/dev/sdb"] = "pv-uuid"

	return lvm
}

// teardownStand is space san-a on two nodes whose pools were deleted: both
// members registered on the fake LUN, the reservation held, each node
// with its metadata copies, the node property and the coordinator Lease.
type teardownStand struct {
	cli     client.Client
	target  *reservation.FakeTarget
	fence   *controller.FenceReconciler
	backups map[string]string
	now     time.Time
}

func newTeardownStand(t *testing.T, offline string) *teardownStand {
	t.Helper()

	env := harness.Start(t)
	cli := env.Client
	ctx := t.Context()
	target := reservation.NewFakeTarget()
	s := &teardownStand{cli: cli, target: target, backups: map[string]string{}, now: time.Now()}

	for _, name := range []string{"n1", "n2"} {
		node := &crdv1alpha1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: crdv1alpha1.NodeSpec{Type: "SATELLITE", Props: map[string]string{
				apiv1.SharedSpaceNodeProp("san-a"): "true",
			}},
		}
		if err := cli.Create(ctx, node); err != nil {
			t.Fatal(err)
		}

		node.Status.ConnectionStatus = crdv1alpha1.NodeConnectionStatusOnline
		if name == offline {
			node.Status.ConnectionStatus = crdv1alpha1.NodeConnectionStatusOffline
		}

		node.Status.StorageProviders = []string{apiv1.StoragePoolKindSharedLVM}
		if err := cli.Status().Update(ctx, node); err != nil {
			t.Fatal(err)
		}

		dev, err := target.Opener(name).Open("/dev/sdb")
		if err == nil {
			err = dev.Register(0, reservation.Key(name, 1))
		}

		if err != nil {
			t.Fatal(err)
		}

		s.backups[name] = t.TempDir()
		if err := os.MkdirAll(filepath.Join(s.backups[name], "san-a"), 0o700); err != nil {
			t.Fatal(err)
		}
	}

	dev, err := target.Opener("n1").Open("/dev/sdb")
	if err == nil {
		err = dev.Reserve(reservation.Key("n1", 1))
	}

	if err != nil {
		t.Fatal(err)
	}

	space := &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
		Spec: crdv1alpha1.SharedSpaceSpec{VGName: "san_a", Members: []crdv1alpha1.SharedSpaceMember{
			{Node: "n1", KeyEpoch: 1}, {Node: "n2", KeyEpoch: 1},
		}},
	}
	if err := cli.Create(ctx, space); err != nil {
		t.Fatal(err)
	}

	space.Status.VGUUID, space.Status.PVUUIDs = "vg-uuid", []string{"pv-uuid"}
	space.Status.Reservations.State = crdv1alpha1.SharedSpaceReservationsEnabled

	if err := cli.Status().Update(ctx, space); err != nil {
		t.Fatal(err)
	}

	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{
		Name: coordinator.LeaseName("san-a"), Namespace: teardownLeaseNamespace,
	}}
	if err := cli.Create(ctx, lease); err != nil {
		t.Fatal(err)
	}

	s.fence = &controller.FenceReconciler{
		Client: cli, Reader: cli, Store: storek8s.New(cli), Namespace: teardownLeaseNamespace,
		Now: func() time.Time { return s.now },
	}

	return s
}

func (s *teardownStand) reconcile(t *testing.T) {
	t.Helper()

	_, err := s.fence.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: "san-a"}})
	if err != nil {
		t.Fatal(err)
	}
}

// satellite runs node's shared-space runner until ctx ends.
func (s *teardownStand) satellite(ctx context.Context, name string) {
	runner := &member.Runner{
		Member: member.Member{
			Node: name, Client: s.cli, LVM: teardownLUN(), Devices: teardownDevices{}, Log: logr.Discard(),
		},
		Processes: idleHost{}, Timings: coordinator.DefaultTimings(), BackupDir: s.backups[name],
		Interval: 50 * time.Millisecond, Reservations: s.target.Opener(name), Reader: s.cli,
	}

	go func() { _ = runner.Start(ctx) }()
}

func (s *teardownStand) space(t *testing.T) (crdv1alpha1.SharedSpace, bool) {
	t.Helper()

	var space crdv1alpha1.SharedSpace

	err := s.cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &space)
	if apierrors.IsNotFound(err) {
		return space, false
	}

	if err != nil {
		t.Fatal(err)
	}

	return space, true
}

// waitDone waits until nodes reported their part of the teardown done.
func (s *teardownStand) waitDone(t *testing.T, nodes ...string) {
	t.Helper()

	deadline := time.Now().Add(20 * time.Second)

	for time.Now().Before(deadline) {
		space, _ := s.space(t)
		done := 0

		for _, n := range space.Status.Teardown.Nodes {
			for _, want := range nodes {
				if n.Node == want && n.Done {
					done++
				}
			}
		}

		if done == len(nodes) {
			return
		}

		time.Sleep(100 * time.Millisecond)
	}

	space, _ := s.space(t)
	t.Fatalf("members %v did not report done: %+v", nodes, space.Status.Teardown)
}

func (s *teardownStand) leaseGone(t *testing.T) bool {
	t.Helper()

	var lease coordinationv1.Lease

	err := s.cli.Get(t.Context(), client.ObjectKey{Name: coordinator.LeaseName("san-a"), Namespace: teardownLeaseNamespace}, &lease)

	return apierrors.IsNotFound(err)
}

// D61 against the API server: a space whose pools are all gone is
// removed. Each member releases the reservation and unregisters its key,
// removes its metadata copies; the controller then deletes the Lease and
// the node properties and lets the object go. The volume group is not
// touched, and the same volume group is adopted again by the next `sp c`.
func TestSharedSpaceTeardownWithEveryNodeOnline(t *testing.T) {
	s := newTeardownStand(t, "")
	ctx, cancel := context.WithCancel(t.Context())

	defer cancel()

	s.reconcile(t) // the space is deleted
	s.reconcile(t) // the teardown starts

	s.satellite(ctx, "n1")
	s.satellite(ctx, "n2")
	s.waitDone(t, "n1", "n2")

	s.reconcile(t)

	if _, ok := s.space(t); ok {
		t.Fatal("the space must be gone once every member reported")
	}

	if keys := s.target.Keys(); len(keys) != 0 || s.target.Reserved() {
		t.Fatalf("keys %v and reservation %v left on the LUN", keys, s.target.Reserved())
	}

	if !s.leaseGone(t) {
		t.Fatal("the coordinator Lease must be gone")
	}

	for name, dir := range s.backups {
		if _, err := os.Stat(filepath.Join(dir, "san-a")); !os.IsNotExist(err) {
			t.Fatalf("the metadata copies on %s must be gone", name)
		}

		var node crdv1alpha1.Node
		if err := s.cli.Get(t.Context(), client.ObjectKey{Name: name}, &node); err != nil {
			t.Fatal(err)
		}

		if apiv1.NodeInSharedSpace(node.Spec.Props, "san-a") {
			t.Fatalf("the property of the space is left on %s", name)
		}
	}

	cancel()

	// The same volume group is adopted again as a new space.
	st := storek8s.New(s.cli)

	nodeObj, err := st.Nodes().Get(t.Context(), "n1")
	if err != nil {
		t.Fatal(err)
	}

	pool := &apiv1.StoragePool{
		NodeName: "n1", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM,
		SharedSpaceID: "san-a", Props: map[string]string{"StorDriver/LvmVg": "san_a"},
	}

	err = store.RegisterSharedPool(t.Context(), st, &nodeObj, pool, nil)
	if err != nil {
		t.Fatalf("the volume group of a removed space must be adopted again: %v", err)
	}

	m := member.Member{Node: "n1", Client: s.cli, LVM: teardownLUN(), Devices: teardownDevices{}, Log: logr.Discard()}
	if state := m.CheckPool(t.Context(), "san-a"); state.Reason != "" {
		t.Fatalf("adoption of the volume group again: %+v", state)
	}

	if space, _ := s.space(t); space.Status.VGUUID != "vg-uuid" || !space.DeletionTimestamp.IsZero() {
		t.Fatalf("want the space adopted anew, got %+v", space)
	}
}

// D61: a member that is offline holds the removal up to TeardownWait, and
// its key, which only its own nexus or a preempt can remove, is reported
// left behind; the online member's key and the reservation are gone.
func TestSharedSpaceTeardownWithANodeOffline(t *testing.T) {
	s := newTeardownStand(t, "n2")
	ctx, cancel := context.WithCancel(t.Context())

	defer cancel()

	s.reconcile(t)
	s.reconcile(t)

	s.satellite(ctx, "n1")
	s.waitDone(t, "n1")
	s.reconcile(t)

	if _, ok := s.space(t); !ok {
		t.Fatal("the removal must wait for an offline member within the bound")
	}

	s.now = s.now.Add(controller.TeardownWait + time.Second)
	s.reconcile(t)

	if _, ok := s.space(t); ok {
		t.Fatal("past the bound the space must go")
	}

	keys := s.target.Keys()
	if len(keys) != 1 || keys[0] != reservation.Key("n2", 1) || s.target.Reserved() {
		t.Fatalf("want only the offline member's key left and no reservation, got %v reserved %v", keys, s.target.Reserved())
	}
}

// D61: a pool whose door runs while the controller removes its space is
// refused, and nothing of it is left; while a pool still names the space,
// a deletion by hand is held and nothing is torn down.
func TestSharedSpaceTeardownRacesAPoolCreate(t *testing.T) {
	s := newTeardownStand(t, "")
	st := storek8s.New(s.cli)

	nodeObj, err := st.Nodes().Get(t.Context(), "n1")
	if err != nil {
		t.Fatal(err)
	}

	s.reconcile(t) // the space is deleted, held by its finalizer

	pool := &apiv1.StoragePool{
		NodeName: "n1", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM,
		SharedSpaceID: "san-a", Props: map[string]string{"StorDriver/LvmVg": "san_a"},
	}

	err = store.RegisterSharedPool(t.Context(), st, &nodeObj, pool, nil)
	if !errors.Is(err, store.ErrSharedSpaceRemoving) {
		t.Fatalf("want the pool refused, got %v", err)
	}

	if _, err = st.StoragePools().Get(t.Context(), "n1", "san"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("the refused pool was left: %v", err)
	}

	// A pool written past every door (kubectl apply) holds the teardown.
	crdPool := &crdv1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: "san.n1"},
		Spec: crdv1alpha1.StoragePoolSpec{
			NodeName: "n1", PoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a",
		},
	}
	if err = s.cli.Create(t.Context(), crdPool); err != nil {
		t.Fatal(err)
	}

	s.reconcile(t)
	s.reconcile(t)

	space, ok := s.space(t)
	if !ok || space.Status.Teardown.Since != nil || len(s.target.Keys()) != 2 {
		t.Fatalf("a space a pool names must not be torn down: %+v keys %v", space.Status.Teardown, s.target.Keys())
	}
}
