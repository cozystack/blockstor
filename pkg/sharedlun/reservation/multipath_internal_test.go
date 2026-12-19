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

package reservation

import (
	"errors"
	"testing"
)

func openMP(t *testing.T, target *FakeTarget, node string) Multipath {
	t.Helper()

	dev, err := target.Opener(node).Open("/dev/mapper/mpatha")
	if err != nil {
		t.Fatal(err)
	}

	mp, ok := dev.(Multipath)
	if !ok {
		t.Fatalf("want a multipath device, got %T", dev)
	}

	return mp
}

// D52: a registration belongs to a path; the map's register acts on every
// live path, the check tells all, none and some apart, and a dead path
// is neither registered nor taken for a lost registration.
func TestAMultipathMapRegistersEveryLivePath(t *testing.T) {
	t.Parallel()

	target := NewFakeTarget()
	target.Multipath = map[string][]string{"a": {"sdc", "sdd"}}
	target.DownPaths = map[string]bool{"a/sdd": true}
	key := Key("a", 1)

	mp := openMP(t, target, "a")
	if len(mp.Paths()) != 1 || mp.Paths()[0].Name != "sdc" {
		t.Fatalf("a dead path must be left out, got %v", mp.Paths())
	}

	err := mp.Register(0, key)
	if err != nil {
		t.Fatal(err)
	}

	if _, ok := target.RegisteredPath("a", "sdd"); ok {
		t.Fatal("a dead path must not be registered")
	}

	err = mp.Register(key, key)
	if err != nil {
		t.Fatalf("every live path holds the key: %v", err)
	}

	// The path comes back unregistered: the check says some.
	target.DownPaths = nil
	mp = openMP(t, target, "a")

	err = mp.Register(key, key)
	if !errors.Is(err, ErrPartial) || errors.Is(err, ErrConflict) {
		t.Fatalf("want ErrPartial, got %v", err)
	}

	// A register from zero adds the missing path and keeps the other.
	err = mp.Register(0, key)
	if err != nil {
		t.Fatal(err)
	}

	if k, ok := target.RegisteredPath("a", "sdd"); !ok || k != key {
		t.Fatal("the register must add the returning path")
	}

	// A path that goes down after the map was opened leaves the check
	// undecided, never lost.
	target.DownPaths = map[string]bool{"a/sdd": true}

	err = mp.Register(key, key)
	if !errors.Is(err, ErrTransient) || errors.Is(err, ErrConflict) {
		t.Fatalf("want a transient check, got %v", err)
	}

	target.DownPaths = nil

	// Every path re-logged in: the key is held nowhere.
	target.ReloginPath("a", "sdc")
	target.ReloginPath("a", "sdd")

	err = mp.Register(key, key)
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("want a conflict, got %v", err)
	}
}

// D52: a preempt removes the key from every path, and a command that
// needs the node's registration goes on to a path that holds it.
func TestAMultipathMapIsFencedOnEveryPath(t *testing.T) {
	t.Parallel()

	target := NewFakeTarget()
	target.Multipath = map[string][]string{"a": {"sdc", "sdd"}, "b": {"sde", "sdf"}}
	ka, kb := Key("a", 1), Key("b", 1)
	a, b := openMP(t, target, "a"), openMP(t, target, "b")

	for _, step := range []error{a.Register(0, ka), b.Register(0, kb)} {
		if step != nil {
			t.Fatal(step)
		}
	}

	// The first path of a is a new nexus: the reservation is taken
	// through the second.
	target.ReloginPath("a", "sdc")

	err := a.Reserve(ka)
	if err != nil || !target.Reserved() {
		t.Fatalf("the reservation must be taken through a registered path: %v", err)
	}

	err = a.PreemptAbort(ka, kb)
	if err != nil {
		t.Fatal(err)
	}

	for _, path := range []string{"sde", "sdf"} {
		if _, ok := target.RegisteredPath("b", path); ok {
			t.Fatalf("the preempt must remove the key from path %s", path)
		}
	}

	err = b.Register(kb, kb)
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("a fenced map holds the key on no path, got %v", err)
	}

	// Unregistering skips the paths that do not hold the key.
	err = a.Register(ka, 0)
	if err != nil {
		t.Fatal(err)
	}

	if _, ok := target.RegisteredPath("a", "sdd"); ok {
		t.Fatal("the unregister must remove the key")
	}
}

func TestAMapWithNoLivePathIsTransient(t *testing.T) {
	t.Parallel()

	target := NewFakeTarget()
	target.Multipath = map[string][]string{"a": {"sdc"}}
	target.DownPaths = map[string]bool{"a/sdc": true}

	_, err := target.Opener("a").Open("/dev/mapper/mpatha")
	if !errors.Is(err, ErrTransient) {
		t.Fatalf("want ErrTransient, got %v", err)
	}
}
