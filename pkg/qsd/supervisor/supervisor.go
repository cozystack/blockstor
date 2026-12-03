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

// Package supervisor is the skeleton of the loop the blockstor-qsd
// DaemonSet runs on every node (docs/shared-lun.md, 7.1): it converges
// the running storage daemons to a desired set, restarts a daemon that
// died with the spec it was started from, and turns a writer's writes
// into growth requests (6.3) and suspend decisions (6.4).
package supervisor

import (
	"context"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
)

// ErrForeignHandle is returned by ManagerDriver for a handle it did not
// create.
var ErrForeignHandle = errors.New("qsd: handle is not a daemon")

// Source says which volumes should have a daemon on this node. The
// satellite feeds it; it is an interface so that the wiring (a unix
// socket, a file, a CRD watch) is decided later.
type Source interface {
	Desired(ctx context.Context) ([]daemon.Spec, error)
}

// Handle is a running daemon.
type Handle interface {
	Exited() <-chan struct{}
}

// Driver starts and stops daemons; daemon.Manager is wrapped by
// ManagerDriver.
type Driver interface {
	Attach(ctx context.Context, spec *daemon.Spec) (Handle, error)
	Detach(ctx context.Context, handle Handle) error
	// Kill ends a daemon with SIGKILL and leaves its device on the vDPA
	// bus, as a crash would (D23).
	Kill(handle Handle) error
}

// ManagerDriver adapts daemon.Manager to Driver.
type ManagerDriver struct {
	Manager *daemon.Manager
}

// Attach starts the daemon and exposes its disk; on a device still on
// the vDPA bus it is the reattach of 7.4.
func (d ManagerDriver) Attach(ctx context.Context, spec *daemon.Spec) (Handle, error) {
	started, _, err := d.Manager.Attach(ctx, spec)
	if err != nil {
		return nil, errors.WithStack(err)
	}

	return started, nil
}

// Detach tears the daemon down in order.
func (d ManagerDriver) Detach(ctx context.Context, handle Handle) error {
	running, ok := handle.(*daemon.Daemon)
	if !ok {
		return errors.Wrapf(ErrForeignHandle, "%T", handle)
	}

	return errors.WithStack(d.Manager.Detach(ctx, running))
}

// Kill implements Driver.
func (d ManagerDriver) Kill(handle Handle) error {
	running, ok := handle.(*daemon.Daemon)
	if !ok {
		return errors.Wrapf(ErrForeignHandle, "%T", handle)
	}

	d.Manager.Kill(running)

	return nil
}

type entry struct {
	spec     daemon.Spec
	handle   Handle
	restarts int
}

// Supervisor converges the daemons of one node.
type Supervisor struct {
	Source Source
	Driver Driver

	mu      sync.Mutex
	running map[string]*entry
}

// Status is what the supervisor knows about one volume.
type Status struct {
	Name     string
	Running  bool
	Restarts int
}

// Reconcile makes one pass: start what is desired and not running,
// restart what died, stop what is no longer desired. The spec of a
// running daemon is updated in place, not applied: the satellite
// changes a live graph over QMP and records the result in the spec, so
// that the next restart reproduces it. Errors of single volumes do not
// stop the pass; they are returned together.
func (s *Supervisor) Reconcile(ctx context.Context) error {
	specs, err := s.Source.Desired(ctx)
	if err != nil {
		return errors.Wrap(err, "qsd: desired daemons")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.running == nil {
		s.running = map[string]*entry{}
	}

	var errs []error

	desired := make(map[string]bool, len(specs))

	for i := range specs {
		desired[specs[i].Name] = true

		err := s.ensure(ctx, &specs[i])
		if err != nil {
			errs = append(errs, err)
		}
	}

	for name, ent := range s.running {
		if desired[name] {
			continue
		}

		err := s.Driver.Detach(ctx, ent.handle)
		if err != nil {
			errs = append(errs, errors.Wrapf(err, "qsd: stop %s", name))

			continue
		}

		delete(s.running, name)
	}

	return errors.Join(errs...)
}

// Kill ends the daemon of name at once and forgets it, without the
// orderly teardown of Detach: a node that was overruled must stop
// writing now, and a graceful close would flush through a writer that
// is no longer allowed to write (D23). The caller removes name from the
// desired set first, or the next pass starts it again.
func (s *Supervisor) Kill(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	ent := s.running[name]
	if ent == nil {
		return nil
	}

	err := s.Driver.Kill(ent.handle)
	if err != nil {
		return errors.Wrapf(err, "qsd: kill %s", name)
	}

	delete(s.running, name)

	return nil
}

// Handle returns the handle of the running daemon of name.
func (s *Supervisor) Handle(name string) (Handle, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	ent := s.running[name]
	if ent == nil {
		return nil, false
	}

	return ent.handle, true
}

// Statuses lists the volumes the supervisor runs.
func (s *Supervisor) Statuses() []Status {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]Status, 0, len(s.running))

	for name, ent := range s.running {
		running := true

		select {
		case <-ent.handle.Exited():
			running = false
		default:
		}

		out = append(out, Status{Name: name, Running: running, Restarts: ent.restarts})
	}

	return out
}

// Run reconciles every interval until ctx ends. A failed pass is
// reported to onError and retried at the next tick; a daemon that died
// is therefore restarted within one interval.
func (s *Supervisor) Run(ctx context.Context, interval time.Duration, onError func(error)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		err := s.Reconcile(ctx)
		if err != nil && onError != nil {
			onError(err)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Supervisor) ensure(ctx context.Context, spec *daemon.Spec) error {
	ent := s.running[spec.Name]
	if ent != nil {
		ent.spec = *spec

		select {
		case <-ent.handle.Exited():
		default:
			return nil
		}
	}

	handle, err := s.Driver.Attach(ctx, spec)
	if err != nil {
		return errors.Wrapf(err, "qsd: start %s", spec.Name)
	}

	if ent == nil {
		s.running[spec.Name] = &entry{spec: *spec, handle: handle}
	} else {
		ent.handle = handle
		ent.restarts++
	}

	return nil
}
