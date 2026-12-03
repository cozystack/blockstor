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
	"strings"
	"testing"

	"github.com/go-logr/logr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
)

const node = "node-b"

type regWorld struct {
	cli    client.Client
	target *reservation.FakeTarget
	runner *Runner
}

func newRegWorld(t *testing.T, entry crdv1alpha1.SharedSpaceNodeReservation, mutate func(*crdv1alpha1.SharedSpace)) *regWorld {
	t.Helper()

	spc := space(func(s *crdv1alpha1.SharedSpace) {
		s.Status.VGUUID, s.Status.PVUUIDs = "vg-uuid", []string{"pv-uuid"}
		s.Status.Reservations = crdv1alpha1.SharedSpaceReservations{
			State: crdv1alpha1.SharedSpaceReservationsEnabled,
			Nodes: []crdv1alpha1.SharedSpaceNodeReservation{
				{Node: "node-a", State: crdv1alpha1.SharedSpaceNodeRegistered, KeyEpoch: 1},
				entry,
			},
		}

		if mutate != nil {
			mutate(s)
		}
	})
	cli := newClient(t, spc)
	target := reservation.NewFakeTarget()

	return &regWorld{cli: cli, target: target, runner: &Runner{
		Member: Member{
			Node: node, Client: cli, LVM: lun(), Devices: devices{"pv-uuid": {"/dev/sdb"}}, Log: logr.Discard(),
		},
		Reservations: target.Opener(node),
		Swept:        &Swept{},
	}}
}

func (w *regWorld) entry(t *testing.T) crdv1alpha1.SharedSpaceNodeReservation {
	t.Helper()

	var spc crdv1alpha1.SharedSpace

	err := w.cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &spc)
	if err != nil {
		t.Fatal(err)
	}

	for _, e := range spc.Status.Reservations.Nodes {
		if naming.Same(e.Node, node) {
			return e
		}
	}

	t.Fatal("no entry")

	return crdv1alpha1.SharedSpaceNodeReservation{}
}

func unregistered(epoch int64) crdv1alpha1.SharedSpaceNodeReservation {
	return crdv1alpha1.SharedSpaceNodeReservation{Node: node, State: crdv1alpha1.SharedSpaceNodeUnregistered, KeyEpoch: epoch}
}

func TestANodeRegistersOnlyAfterItsSweep(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, unregistered(1), nil)

	err := w.runner.register(t.Context(), "san-a")
	if err != nil {
		t.Fatal(err)
	}

	if isRegistered(w.target) {
		t.Fatal("no registration before the orphan sweep finished")
	}

	w.runner.Swept.Mark("san-a")

	err = w.runner.register(t.Context(), "san-a")
	if err != nil {
		t.Fatal(err)
	}

	if !isRegistered(w.target) || w.entry(t).State != crdv1alpha1.SharedSpaceNodeRegistered {
		t.Fatalf("want registered, entry %+v", w.entry(t))
	}
}

func TestAFencedNodeDoesNotRegister(t *testing.T) {
	t.Parallel()

	fenced := unregistered(1)
	fenced.State = crdv1alpha1.SharedSpaceNodeFenced
	w := newRegWorld(t, fenced, nil)
	w.runner.Swept.Mark("san-a")

	err := w.runner.register(t.Context(), "san-a")
	if err != nil {
		t.Fatal(err)
	}

	if isRegistered(w.target) {
		t.Fatal("a fenced node must not register")
	}
}

func TestALostKeyIsReportedNotReplaced(t *testing.T) {
	t.Parallel()

	registered := unregistered(1)
	registered.State = crdv1alpha1.SharedSpaceNodeRegistered
	w := newRegWorld(t, registered, nil)
	w.runner.Swept.Mark("san-a")
	w.target.RegisterAs(node, reservation.Key(node, 1))

	err := w.runner.register(t.Context(), "san-a")
	if err != nil || w.entry(t).State != crdv1alpha1.SharedSpaceNodeRegistered {
		t.Fatalf("a registered key must pass the check: %v %+v", err, w.entry(t))
	}

	w.target.Relogin(node) // a new session: the key stays with the old port

	err = w.runner.register(t.Context(), "san-a")
	if err != nil {
		t.Fatal(err)
	}

	e := w.entry(t)
	if e.State != crdv1alpha1.SharedSpaceNodeUnregistered || e.Reason != coordinator.ReasonRegistrationLost || e.KeyEpoch != 1 {
		t.Fatalf("want Unregistered with the reason at the same epoch, got %+v", e)
	}

	// Still at the same epoch: it does not register again by itself.
	err = w.runner.register(t.Context(), "san-a")
	if err != nil {
		t.Fatal(err)
	}

	if isRegistered(w.target) {
		t.Fatal("the node must wait for the coordinator's next epoch")
	}
}

func isRegistered(target *reservation.FakeTarget) bool {
	_, ok := target.Registered(node)

	return ok
}

func TestANodeWhoseKeyCollidesRefuses(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, unregistered(1), nil)
	w.runner.keyHash = func(string) uint32 { return 1 }
	w.runner.Swept.Mark("san-a")

	err := w.runner.register(t.Context(), "san-a")
	if err != nil {
		t.Fatal(err)
	}

	if isRegistered(w.target) || !strings.HasPrefix(w.entry(t).Reason, "KeyCollision") {
		t.Fatalf("a colliding node must not register, entry %+v", w.entry(t))
	}
}

func TestRegisteringReplacesAnOlderKeyOfThisPath(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, unregistered(3), nil)
	w.runner.Swept.Mark("san-a")
	w.target.RegisterAs(node, reservation.Key(node, 2))

	err := w.runner.register(t.Context(), "san-a")
	if err != nil {
		t.Fatal(err)
	}

	keys := w.target.Keys()
	if len(keys) != 1 || keys[0] != reservation.Key(node, 3) {
		t.Fatalf("want only the key of epoch 3, got %x", keys)
	}
}
