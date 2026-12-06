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

package supervisor_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/owner"
	"github.com/cozystack/blockstor/pkg/qsd/permit"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

var errCrashed = errors.New("the peer crashed")

// pod is one blockstor-qsd pod of the node in the handover tests: its
// supervisor, and the locks its process holds, which a crash releases
// as the end of the process does.
type pod struct {
	sup  *supervisor.Supervisor
	w    *world
	stop context.CancelFunc

	// mu makes a crash atomic against the pod's starts and locks: what
	// the process has not done when it dies it never does.
	mu      sync.Mutex
	locks   []io.Closer
	handles []supervisor.Handle
	crashed bool
}

func (p *pod) TryLock(name string) (io.Closer, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.crashed {
		return nil, errCrashed
	}

	lock, err := supervisor.OwnerDir(owner.In(p.sup.Store.Root)).TryLock(name)
	if err != nil {
		return nil, fmt.Errorf("fake pod: %w", err)
	}

	p.locks = append(p.locks, lock)

	return lock, nil
}

// The pod's daemons are its children: they die with it.

func (p *pod) Attach(ctx context.Context, spec *daemon.Spec) (supervisor.Handle, string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.crashed {
		return nil, "", errCrashed
	}

	h, disk, err := p.w.Attach(ctx, spec)
	if err == nil {
		p.handles = append(p.handles, h)
	}

	return h, disk, err
}

func (p *pod) Detach(ctx context.Context, h supervisor.Handle) error { return p.w.Detach(ctx, h) }

func (p *pod) Quit(ctx context.Context, h supervisor.Handle) error { return p.w.Quit(ctx, h) }

func (p *pod) Kill(h supervisor.Handle) { p.w.Kill(h) }

// crash ends the pod: its daemons die with the container, then the
// kernel releases its locks.
func (p *pod) crash() {
	p.mu.Lock()
	p.crashed = true
	locks, handles := p.locks, p.handles
	p.locks, p.handles = nil, nil
	p.mu.Unlock()

	for _, h := range handles {
		unwrapHandle(h).die()
	}

	for _, lock := range locks {
		_ = lock.Close()
	}

	p.stop()
}

func (p *pod) dead() bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.crashed
}

// peersFunc is Peers as a function.
type peersFunc func(ctx context.Context, name string) error

func (f peersFunc) HandOver(ctx context.Context, name string) error { return f(ctx, name) }

// boot starts a pod of generation gen on the rig's node.
func (r *rig) bootPod(gen int64, retired bool, peers supervisor.Peers) *pod {
	r.t.Helper()

	ctx, stop := context.WithCancel(context.Background())
	p := &pod{stop: stop, w: r.w}
	p.sup = &supervisor.Supervisor{
		Store: supervisor.Store{Root: r.root}, Permits: r.perm,
		Daemons: p, Host: r.w, DM: r.w,
		Layout: daemon.Layout{Root: "/run/blockstor/qsd"},
		Retry:  5 * time.Millisecond, Poll: time.Hour, FastPoll: time.Hour,
		Owners: p, Peers: peers, Generation: gen, Retired: retired,
		HandoverWait: r.handoverWait,
	}

	r.t.Cleanup(func() {
		stop()
		p.sup.Shutdown(context.Background())
	})

	if err := p.sup.Start(ctx); err != nil {
		r.t.Fatal(err)
	}

	return p
}

// handTo is the Peers of a newer pod: it asks old.
func handTo(old *pod, gen int64) peersFunc {
	return func(ctx context.Context, name string) error {
		if old.dead() {
			return errCrashed
		}

		return old.sup.HandOut(ctx, name, gen)
	}
}

// newHandoverRig is a node with an old pod, generation 1, serving the
// rig's volume and other.
func newHandoverRig(t *testing.T) (*rig, *pod, supervisor.VolumeSpec) {
	t.Helper()

	r := &rig{t: t, w: newWorld(), root: t.TempDir()}
	r.perm = permit.In(r.root)
	r.w.lvBytes[image] = 4 * gib
	r.spec = supervisor.VolumeSpec{
		Spec:   daemon.Spec{Name: name, Image: image, Size: vsize},
		DMName: dmName,
		Policy: supervisor.DefaultPolicy(101*gib, extent),
	}

	other := r.spec
	other.Name, other.DMName = "bsq-other", "bs-other"

	r.grant()

	if err := r.perm.Grant(other.Name); err != nil {
		t.Fatal(err)
	}

	old := r.bootPod(1, false, nil)

	for _, spec := range []*supervisor.VolumeSpec{&r.spec, &other} {
		if _, err := old.sup.Put(context.Background(), spec); err != nil {
			t.Fatal(err)
		}
	}

	return r, old, other
}

// gateCloser opens a gate once.
type gateCloser struct {
	gate chan struct{}
	once *sync.Once
}

func (g gateCloser) open() { g.once.Do(func() { close(g.gate) }) }

func (r *rig) holdQuits() gateCloser {
	gate := make(chan struct{})

	r.w.mu.Lock()
	r.w.quitGate = gate
	r.w.mu.Unlock()

	// A failed test leaves no quit waiting for the cleanup.
	var once sync.Once

	r.t.Cleanup(func() { once.Do(func() { close(gate) }) })

	return gateCloser{gate: gate, once: &once}
}

func (r *rig) quits() int {
	r.w.mu.Lock()
	defer r.w.mu.Unlock()

	return len(r.w.quit)
}

func (r *rig) doubleOpen() []string {
	r.w.mu.Lock()
	defer r.w.mu.Unlock()

	return r.w.doubleOpen
}

func running(p *pod, volume string) bool {
	for _, st := range p.sup.Statuses(context.Background()) {
		if st.Name == volume {
			return st.Running
		}
	}

	return false
}

// 5.6: a newer pod takes the volumes over one at a time; each pauses
// only for its own handover, the devices stay, and the old pod is left
// with nothing and takes nothing new.
func TestHandOverOneVolumeAtATime(t *testing.T) {
	r, old, other := newHandoverRig(t)
	gate := r.holdQuits()

	next := r.bootPod(2, false, handTo(old, 2))

	eventually(t, "the first handover", func() bool { return r.quits() == 1 })
	never(t, "a second quit during the first handover", func() bool { return r.quits() > 1 })

	if next.sup.Ready() {
		t.Fatal("the new pod is ready while the old one still serves its volumes")
	}

	gate.open()
	eventually(t, "both volumes on the new pod", func() bool {
		return next.sup.Ready() && running(next, name) && running(next, other.Name)
	})

	if got := old.sup.Statuses(context.Background()); len(got) != 0 {
		t.Fatalf("the old pod still has %+v", got)
	}

	if got := r.doubleOpen(); len(got) != 0 {
		t.Fatalf("an image was open twice: %v", got)
	}

	// Quit before attach, and nothing the consumer holds was torn down.
	calls := strings.Join(r.w.callLog(), "|")
	if strings.Contains(calls, "dm remove") || strings.Contains(calls, "detach") ||
		strings.Count(calls, "dm create") != 2 {
		t.Fatalf("calls = %s", calls)
	}

	extra := r.spec
	extra.Name, extra.DMName = "bsq-new", "bs-new"

	if _, err := old.sup.Put(context.Background(), &extra); !errors.Is(err, supervisor.ErrRetired) {
		t.Fatalf("a new volume on the retired pod: %v", err)
	}
}

// 5.6: the old pod dies in the middle of a handover. Its locks go with
// it and the new pod revives the volume on the device that stayed.
func TestHandOverSurvivesACrashOfTheOldPod(t *testing.T) {
	r, old, other := newHandoverRig(t)
	gate := r.holdQuits()

	next := r.bootPod(2, false, handTo(old, 2))

	eventually(t, "a handover under way", func() bool { return r.quits() == 1 })

	old.crash()
	gate.open()

	eventually(t, "both volumes revived on the new pod", func() bool {
		return next.sup.Ready() && running(next, name) && running(next, other.Name)
	})

	if got := r.doubleOpen(); len(got) != 0 {
		t.Fatalf("an image was open twice: %v", got)
	}

	if calls := strings.Join(r.w.callLog(), "|"); strings.Contains(calls, "dm remove") {
		t.Fatalf("calls = %s", calls)
	}
}

// 5.6: the new pod dies after the old one gave a volume up and before it
// took it. The volume waits without a daemon, its requests in the
// device, until the new pod's restart revives it.
func TestHandOverSurvivesACrashOfTheNewPod(t *testing.T) {
	r, old, other := newHandoverRig(t)

	// The pod is known to its own Peers once it is booted.
	self := make(chan *pod, 1)

	first := r.bootPod(2, false, peersFunc(func(ctx context.Context, volume string) error {
		p := <-self
		self <- p

		err := old.sup.HandOut(ctx, volume, 2)
		if err != nil {
			return fmt.Errorf("hand out: %w", err)
		}

		p.crash()

		return errCrashed
	}))
	self <- first

	eventually(t, "the first volume handed out", func() bool { return first.dead() })

	// Nobody serves the volume, and nothing of the consumer's is gone.
	never(t, "a daemon on the handed-out volume", func() bool { return running(old, name) && running(old, other.Name) })

	restarted := r.bootPod(2, false, handTo(old, 2))

	eventually(t, "both volumes on the restarted pod", func() bool {
		return restarted.sup.Ready() && running(restarted, name) && running(restarted, other.Name)
	})

	if got := r.doubleOpen(); len(got) != 0 {
		t.Fatalf("an image was open twice: %v", got)
	}

	if calls := strings.Join(r.w.callLog(), "|"); strings.Contains(calls, "dm remove") {
		t.Fatalf("calls = %s", calls)
	}
}

// 5.6: the new pod gives up waiting for a slow quit and asks again. The
// old pod keeps the ownership until its daemon is gone, so the image is
// never open in two daemons.
func TestHandOverWaitsForTheQuit(t *testing.T) {
	r, old, _ := newHandoverRig(t)
	gate := r.holdQuits()

	impatient := peersFunc(func(ctx context.Context, volume string) error {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
		defer cancel()

		return old.sup.HandOut(ctx, volume, 2)
	})

	next := r.bootPod(2, false, impatient)

	eventually(t, "a handover under way", func() bool { return r.quits() >= 1 })
	never(t, "a daemon started during the quit", func() bool { return len(r.doubleOpen()) > 0 || running(next, name) })

	gate.open()
	eventually(t, "the volume on the new pod", func() bool { return next.sup.Ready() && running(next, name) })

	if got := r.doubleOpen(); len(got) != 0 {
		t.Fatalf("an image was open twice: %v", got)
	}
}

// 5.6: volumes go only to a newer pod, and an old pod that restarts
// while a newer one runs serves nothing and takes nothing.
func TestHandOverOnlyToANewerPod(t *testing.T) {
	r, old, _ := newHandoverRig(t)

	for _, gen := range []int64{0, 1} {
		if err := old.sup.HandOut(context.Background(), name, gen); !errors.Is(err, supervisor.ErrNotNewer) {
			t.Fatalf("generation %d: %v", gen, err)
		}
	}

	if !running(old, name) || len(r.w.quit) != 0 {
		t.Fatal("a refused handover touched the volume")
	}

	retired := r.bootPod(1, true, handTo(old, 1))
	never(t, "a retired pod serving", func() bool { return len(retired.sup.Statuses(context.Background())) > 0 })

	if _, err := retired.sup.Put(context.Background(), &r.spec); !errors.Is(err, supervisor.ErrRetired) {
		t.Fatalf("a volume on the retired pod: %v", err)
	}

	if got := r.doubleOpen(); len(got) != 0 {
		t.Fatalf("an image was open twice: %v", got)
	}
}

// 5.6: the old pod stops a volume after the new one loaded its record
// and before the handover. The new pod reads the record again when it
// takes the volume and does not bring a stopped volume back.
func TestHandOverRereadsTheRecord(t *testing.T) {
	r, old, other := newHandoverRig(t)

	next := r.bootPod(2, false, peersFunc(func(ctx context.Context, volume string) error {
		if volume == name {
			err := old.sup.Stop(ctx, volume)
			if err != nil {
				return fmt.Errorf("stop: %w", err)
			}
		}

		return old.sup.HandOut(ctx, volume, 2)
	}))

	eventually(t, "the other volume on the new pod", func() bool { return next.sup.Ready() && running(next, other.Name) })
	never(t, "the stopped volume served again", func() bool { return running(next, name) })

	// The stop removes the device behind a drain daemon (X8).
	images := slices.DeleteFunc(r.w.attachedKinds(), func(k daemon.Kind) bool { return k == daemon.KindDrain })
	if got := len(images); got != 3 {
		t.Fatalf("%d image daemons started, want the two of the old pod and one", got)
	}
}
