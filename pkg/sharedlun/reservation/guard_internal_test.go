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
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

// stuckWait is the guard's wait in these tests. It applies to the paths
// that answer too, so it is long enough for a healthy command of the fake
// under -race on a loaded machine; a stuck command would hold forever
// without the guard, so any bound proves it is left behind.
const stuckWait = time.Second

// stuckMap is node-b on a map over sdc and sdd, registered on both, with
// sdd stuck: its commands do not return until release.
func stuckMap(t *testing.T) (*FakeTarget, Multipath, func()) {
	t.Helper()

	target := NewFakeTarget()
	target.Guard.Wait = stuckWait
	target.Multipath = map[string][]string{"node-a": {"sda"}, "node-b": {"sdc", "sdd"}}

	a, err := target.Opener("node-a").Open("")
	if err != nil {
		t.Fatal(err)
	}

	ka, kb := Key("node-a", 1), Key("node-b", 1)

	dev, err := target.Opener("node-b").Open("")
	if err != nil {
		t.Fatal(err)
	}

	for _, step := range []error{a.Register(0, ka), a.Reserve(ka), dev.Register(0, kb)} {
		if step != nil {
			t.Fatal(step)
		}
	}

	release := target.StickPath("node-b", "sdd")
	t.Cleanup(release)

	mp, ok := dev.(Multipath)
	if !ok {
		t.Fatal("want a multipath device")
	}

	return target, mp, release
}

// HeldOnEveryPath, unlike the check of a map, fails on a stuck path: the
// path may be a live nexus holding another key.
func TestHeldOnEveryPathFailsOnAStuckPath(t *testing.T) {
	t.Parallel()

	_, mp, release := stuckMap(t)
	kb := Key("node-b", 1)

	if err := mp.Register(kb, kb); err != nil {
		t.Fatalf("the check leaves the stuck path out: %v", err)
	}

	if err := HeldOnEveryPath(mp, kb); !errors.Is(err, ErrPathStuck) {
		t.Fatalf("want ErrPathStuck, got %v", err)
	}

	release()

	deadline := time.Now().Add(5 * time.Second)
	for HeldOnEveryPath(mp, kb) != nil {
		if time.Now().After(deadline) {
			t.Fatal("every path holds the key once the stuck one answers")
		}

		time.Sleep(10 * time.Millisecond)
	}

	if LivePaths(mp) != 2 {
		t.Fatalf("live paths %d", LivePaths(mp))
	}
}

// closer counts its closes.
type closer struct{ closed *atomic.Int32 }

func (c closer) Close() error {
	c.closed.Add(1)

	return nil
}

// E15(d) on the stand: open(2) of a device whose session is in recovery
// can hold a space's pass past its bound. The open holds its caller for
// the guard's wait only, the path gets no command and no second open
// while it is in flight, and a device opened after the caller gave up is
// closed.
func TestAHangingOpenIsLeftBehind(t *testing.T) {
	t.Parallel()

	guard := &PathGuard{Wait: 100 * time.Millisecond}
	release := make(chan struct{})

	var closed atomic.Int32

	start := time.Now()

	_, err := guardOpen(guard, "/dev/sdb", func() (closer, error) {
		<-release

		return closer{&closed}, nil
	})
	if !errors.Is(err, ErrPathStuck) || time.Since(start) > 5*time.Second {
		t.Fatalf("want ErrPathStuck after the wait, got %v after %v", err, time.Since(start))
	}

	_, err = guardOpen(guard, "/dev/sdb", func() (closer, error) { return closer{&closed}, nil })
	if !errors.Is(err, ErrPathStuck) {
		t.Fatalf("a second open while the first is in flight: %v", err)
	}

	err = guard.run("/dev/sdb", func() error { return nil })
	if !errors.Is(err, ErrPathStuck) {
		t.Fatalf("a command while the open is in flight: %v", err)
	}

	close(release)

	deadline := time.Now().Add(5 * time.Second)
	for closed.Load() != 1 || guard.Stuck("/dev/sdb") {
		if time.Now().After(deadline) {
			t.Fatalf("the late device is not closed: %d closes, stuck %v", closed.Load(), guard.Stuck("/dev/sdb"))
		}

		time.Sleep(10 * time.Millisecond)
	}

	dev, err := guardOpen(guard, "/dev/sdb", func() (closer, error) { return closer{&closed}, nil })
	if err != nil || dev.closed == nil || closed.Load() != 1 {
		t.Fatalf("an open once the path answers: %v, %d closes", err, closed.Load())
	}
}

// Stand finding (E15 d, e): a path whose iSCSI session is in recovery
// holds its command in the queue, where the command's own timeout does
// not run. The command is left behind after the guard's wait, the path
// is left out of the check like a path that is not live, and gets no
// second command while the first is in flight.
func TestAStuckPathIsLeftOut(t *testing.T) {
	t.Parallel()

	target, mp, release := stuckMap(t)
	kb := Key("node-b", 1)
	sent := target.Sent("node-b/sdd register")

	start := time.Now()

	err := mp.Register(kb, kb)
	if err != nil {
		t.Fatalf("want the check decided by the path that answered, got %v", err)
	}

	if took := time.Since(start); took > 3*stuckWait {
		t.Fatalf("the check waited %v for a stuck path", took)
	}

	if !target.Guard.Stuck("node-b/sdd") {
		t.Fatal("the stuck command must be in flight")
	}

	// The next checks do not send a second command to the path.
	for range 3 {
		err = mp.Register(kb, kb)
		if err != nil {
			t.Fatal(err)
		}
	}

	if n := target.Sent("node-b/sdd register") - sent; n != 1 {
		t.Fatalf("want one command sent to the stuck path, got %d", n)
	}

	// Reads move on to the path that answers.
	keys, err := mp.ReadKeys()
	if err != nil || !slices.Contains(keys, kb) {
		t.Fatalf("want the keys read through another path, got %v %v", keys, err)
	}

	release()

	deadline := time.Now().Add(time.Second)
	for target.Guard.Stuck("node-b/sdd") && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	err = mp.Register(kb, kb)
	if err != nil || target.Sent("node-b/sdd register")-sent != 2 {
		t.Fatalf("want the path back in the check once its command returned, got %v", err)
	}
}

// With every path stuck the check is undecided, never a lost key, and a
// reservation or a clear does not move on past a stuck path, where it
// may still run later.
func TestEveryPathStuckDecidesNothing(t *testing.T) {
	t.Parallel()

	target, mp, _ := stuckMap(t)
	release := target.StickPath("node-b", "sdc")
	t.Cleanup(release)

	kb := Key("node-b", 1)

	err := mp.Register(kb, kb)
	if !errors.Is(err, ErrPathStuck) || errors.Is(err, ErrConflict) {
		t.Fatalf("want the check undecided, got %v", err)
	}

	err = mp.Register(0, Key("node-b", 2))
	if !errors.Is(err, ErrPathStuck) {
		t.Fatalf("want a register on no path that answered to fail, got %v", err)
	}

	_, mp2, _ := stuckMap(t)

	// sdd is stuck, sdc comes first and answers.
	err = mp2.Reserve(kb)
	if errors.Is(err, ErrPathStuck) {
		t.Fatalf("a reservation through the path that answers must not wait for a stuck one: %v", err)
	}

	// An unregister leaves the stuck path out, as a path that is not live.
	err = mp2.Register(kb, 0)
	if err != nil {
		t.Fatalf("want the unregister decided by the path that answered, got %v", err)
	}
}

// A reservation or a clear whose first path is stuck is not sent through
// another path: the stuck one may still run. Reads and a preempt move on.
func TestReserveAndClearDoNotMoveOnPastAStuckPath(t *testing.T) {
	t.Parallel()

	target, mp, sdd := stuckMap(t)
	sdd()

	release := target.StickPath("node-b", "sdc")
	t.Cleanup(release)

	kb := Key("node-b", 1)

	keys, err := mp.ReadKeys()
	if err != nil || !slices.Contains(keys, kb) {
		t.Fatalf("want the keys read through the next path, got %v %v", keys, err)
	}

	err = mp.PreemptAbort(kb, Key("node-a", 1))
	if err != nil || target.Sent("node-b/sdd preempt-abort") != 1 {
		t.Fatalf("want the preempt sent through the next path, got %v", err)
	}

	for name, cmd := range map[string]func() error{
		"reserve": func() error { return mp.Reserve(kb) },
		"clear":   func() error { return mp.Clear(kb) },
	} {
		err := cmd()
		if !errors.Is(err, ErrPathStuck) || target.Sent("node-b/sdd "+name) != 0 {
			t.Fatalf("%s: want it refused at the stuck path, got %v", name, err)
		}
	}
}

type closeCounter struct {
	Device

	closed atomic.Int32
}

func (c *closeCounter) Close() error {
	c.closed.Add(1)

	return nil
}

// A device stays open under a command in flight and is closed once the
// command returned.
func TestAStuckPathIsClosedOnceItsCommandReturned(t *testing.T) {
	t.Parallel()

	target := NewFakeTarget()
	target.Multipath = map[string][]string{"node-b": {"sdd"}}
	release := target.StickPath("node-b", "sdd")

	guard := &PathGuard{Wait: stuckWait}
	dev := &closeCounter{Device: &fakeDevice{t: target, node: "node-b", path: "sdd"}}

	mp, err := NewMultipath([]Path{{Name: "node-b/sdd", Device: dev}}, 0, guard)
	if err != nil {
		t.Fatal(err)
	}

	_, err = mp.ReadKeys()
	if !errors.Is(err, ErrPathStuck) {
		t.Fatalf("want the read stuck, got %v", err)
	}

	_ = mp.Close()

	if dev.closed.Load() != 0 {
		t.Fatal("a device must stay open under a command in flight")
	}

	release()

	deadline := time.Now().Add(time.Second)
	for dev.closed.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	if dev.closed.Load() != 1 {
		t.Fatal("the device must be closed once its command returned")
	}
}

// A device that is not a multipath map runs under the guard too, keyed by
// the node its name resolves to: a command that hangs is left behind after
// the wait, and a second name of the same device sends nothing while it
// hangs.
func TestASingleDeviceIsGuardedByItsNode(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	node := filepath.Join(dir, "sdb")
	link := filepath.Join(dir, "by-id")

	err := os.WriteFile(node, nil, 0o600)
	if err != nil {
		t.Fatal(err)
	}

	err = os.Symlink(node, link)
	if err != nil {
		t.Fatal(err)
	}

	target := NewFakeTarget()
	guard := &PathGuard{Wait: 100 * time.Millisecond}
	release := target.StickPath("n1", "")

	t.Cleanup(release)

	first := guardSingle(&fakeDevice{t: target, node: "n1"}, link, guard)

	_, err = first.ReadKeys()
	if !errors.Is(err, ErrPathStuck) {
		t.Fatalf("want ErrPathStuck after the wait, got %v", err)
	}

	second := guardSingle(&fakeDevice{t: target, node: "n1"}, node, guard)

	_, err = second.ReadKeys()
	if !errors.Is(err, ErrPathStuck) || target.Sent("n1 ") != 1 {
		t.Fatalf("want the second name refused at once with one command sent, got %v, %d", err, target.Sent("n1 "))
	}
}
