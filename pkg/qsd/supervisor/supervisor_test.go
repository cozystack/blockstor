// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

var (
	errStart  = errors.New("start failed")
	errSource = errors.New("source down")
)

type fakeHandle struct {
	name   string
	exited chan struct{}
}

func (h *fakeHandle) Exited() <-chan struct{} { return h.exited }

func (h *fakeHandle) die() { close(h.exited) }

type fakeDriver struct {
	mu       sync.Mutex
	attached []daemon.Spec
	detached []string
	killed   []string
	handles  map[string]*fakeHandle
	failOn   string
}

func (d *fakeDriver) Attach(_ context.Context, spec *daemon.Spec) (supervisor.Handle, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if spec.Name == d.failOn {
		return nil, errStart
	}

	d.attached = append(d.attached, *spec)
	h := &fakeHandle{name: spec.Name, exited: make(chan struct{})}

	if d.handles == nil {
		d.handles = map[string]*fakeHandle{}
	}

	d.handles[spec.Name] = h

	return h, nil
}

func (d *fakeDriver) Detach(_ context.Context, h supervisor.Handle) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.detached = append(d.detached, h.(*fakeHandle).name)

	return nil
}

func (d *fakeDriver) Kill(h supervisor.Handle) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.killed = append(d.killed, h.(*fakeHandle).name)

	return nil
}

type fakeSource struct {
	mu    sync.Mutex
	specs []daemon.Spec
	err   error
}

func (s *fakeSource) Desired(context.Context) ([]daemon.Spec, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.specs), s.err
}

func (s *fakeSource) set(specs ...daemon.Spec) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.specs = specs
}

func spec(name, image string) daemon.Spec { return daemon.Spec{Name: name, Image: image} }

func TestReconcile(t *testing.T) {
	src := &fakeSource{}
	drv := &fakeDriver{}
	sup := &supervisor.Supervisor{Source: src, Driver: drv}
	ctx := context.Background()

	src.set(spec("a", "/dev/x/a"), spec("b", "/dev/x/b"))

	if err := sup.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}

	// Steady state: nothing to do.
	if err := sup.Reconcile(ctx); err != nil || len(drv.attached) != 2 {
		t.Fatalf("attached = %v, err = %v", drv.attached, err)
	}

	// a dies; its spec changed meanwhile (a live graph change). The
	// restart uses the newest spec.
	drv.handles["a"].die()
	src.set(spec("a", "/dev/x/a2"), spec("b", "/dev/x/b"))

	if err := sup.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}

	if last := drv.attached[len(drv.attached)-1]; last.Name != "a" || last.Image != "/dev/x/a2" {
		t.Fatalf("restart with %+v", last)
	}

	// b is no longer desired.
	src.set(spec("a", "/dev/x/a2"))

	if err := sup.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}

	if !slices.Equal(drv.detached, []string{"b"}) {
		t.Fatalf("detached = %v", drv.detached)
	}

	statuses := sup.Statuses()
	if len(statuses) != 1 || statuses[0].Name != "a" || !statuses[0].Running || statuses[0].Restarts != 1 {
		t.Fatalf("statuses = %+v", statuses)
	}

	drv.handles["a"].die()

	if st := sup.Statuses(); st[0].Running {
		t.Fatal("dead daemon reported running")
	}
}

func TestReconcileErrors(t *testing.T) {
	src := &fakeSource{err: errSource}
	drv := &fakeDriver{failOn: "bad"}
	sup := &supervisor.Supervisor{Source: src, Driver: drv}
	ctx := context.Background()

	if err := sup.Reconcile(ctx); !errors.Is(err, errSource) {
		t.Fatalf("err = %v", err)
	}

	src.err = nil
	src.set(spec("bad", "/x"), spec("good", "/y"))

	// One failing volume does not stop the others.
	if err := sup.Reconcile(ctx); !errors.Is(err, errStart) {
		t.Fatalf("err = %v", err)
	}

	if len(drv.attached) != 1 || drv.attached[0].Name != "good" {
		t.Fatalf("attached = %v", drv.attached)
	}
}

func TestRun(t *testing.T) {
	src := &fakeSource{}
	drv := &fakeDriver{}
	sup := &supervisor.Supervisor{Source: src, Driver: drv}

	src.set(spec("a", "/x"))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	var (
		mu   sync.Mutex
		errs []error
	)

	go func() {
		sup.Run(ctx, time.Millisecond, func(err error) {
			mu.Lock()
			errs = append(errs, err)
			mu.Unlock()
		})
		close(done)
	}()

	deadline := time.After(5 * time.Second)

	for {
		drv.mu.Lock()
		n := len(drv.attached)
		drv.mu.Unlock()

		if n > 0 {
			break
		}

		select {
		case <-deadline:
			t.Fatal("Run did not start the daemon")
		case <-time.After(time.Millisecond):
		}
	}

	cancel()
	<-done

	mu.Lock()
	defer mu.Unlock()

	if len(errs) != 0 {
		t.Fatalf("errors = %v", errs)
	}
}

func TestManagerDriverRejectsForeignHandle(t *testing.T) {
	drv := supervisor.ManagerDriver{Manager: &daemon.Manager{}}

	if err := drv.Detach(context.Background(), &fakeHandle{}); !errors.Is(err, supervisor.ErrForeignHandle) {
		t.Fatalf("err = %v", err)
	}
}

// D23: a killed daemon is not detached, and not started again once it
// left the desired set.
func TestKill(t *testing.T) {
	t.Parallel()

	src := &fakeSource{}
	src.set(spec("a", "/dev/vg/a"))

	drv := &fakeDriver{}
	sup := &supervisor.Supervisor{Source: src, Driver: drv}

	if err := sup.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}

	src.set()

	if err := sup.Kill("a"); err != nil {
		t.Fatal(err)
	}

	if err := sup.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}

	drv.mu.Lock()
	defer drv.mu.Unlock()

	if !slices.Equal(drv.killed, []string{"a"}) || len(drv.detached) != 0 || len(drv.attached) != 1 {
		t.Fatalf("killed %v detached %v attached %d", drv.killed, drv.detached, len(drv.attached))
	}
}
