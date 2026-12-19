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

package supervisor

import (
	"context"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/dm"
)

// DefaultDMTimeout bounds one device-mapper call. A suspend waits for
// the requests below the device, which a running daemon completes
// within it (7.4); one that no daemon answers is never completed.
const DefaultDMTimeout = time.Minute

// ErrDMStuck: an earlier device-mapper call on the device has not
// returned. The device takes no other call that changes it until that
// one does: the kernel would queue it behind the first.
var ErrDMStuck = errors.New("qsd: a device-mapper call on the device does not return")

// dmCall is a device-mapper call that did not return in time.
type dmCall struct {
	op    string
	since time.Time
}

// stuckCalls are the device-mapper calls that did not return in time,
// by device.
type stuckCalls struct {
	mu    sync.Mutex
	calls map[string]dmCall
}

func (c *stuckCalls) get(name string) (dmCall, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	call, ok := c.calls[name]

	return call, ok
}

func (c *stuckCalls) set(name string, call dmCall) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.calls == nil {
		c.calls = map[string]dmCall{}
	}

	c.calls[name] = call
}

func (c *stuckCalls) clear(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	delete(c.calls, name)
}

func (s *Supervisor) dmTimeout() time.Duration {
	if s.DMTimeout > 0 {
		return s.DMTimeout
	}

	return DefaultDMTimeout
}

// boundedDM is the Supervisor's Mapper with a bound on every call (Q5):
// a call that has not returned after DMTimeout is cancelled, which kills
// dmsetup and interrupts a suspend that waits for requests. One that
// still has not returned after another DMTimeout is left behind: the
// caller gets ErrDMStuck, Status shows the call, and the device takes no
// other changing call until it returns. The actor of the volume, and
// every other volume, go on.
//
// A changing call made while a daemon serves the disk is given up at
// once when that daemon exits: the requests it waits for are answered
// only by the next daemon, and the actor that starts it must not wait
// behind the call (Q5).
type boundedDM struct {
	s *Supervisor
	// exited is the end of the daemon that serves the disk; nil when
	// none does.
	exited <-chan struct{}
}

func (s *Supervisor) dm() boundedDM { return boundedDM{s: s, exited: nil} }

// servedBy is dm with its changing calls given up when handle exits.
func (s *Supervisor) servedBy(handle Handle) boundedDM {
	b := s.dm()
	if handle != nil {
		b.exited = handle.Exited()
	}

	return b
}

// dm is the Mapper of the volume's device, served by its daemon.
func (v *volume) dm() boundedDM { return v.sup.servedBy(v.handle) }

// Create is the Mapper's Create under the bound.
func (b boundedDM) Create(ctx context.Context, name, table string) error {
	return b.change(ctx, name, "create", func(ctx context.Context) error { return b.s.DM.Create(ctx, name, table) })
}

// SetUUID is the Mapper's SetUUID under the bound.
func (b boundedDM) SetUUID(ctx context.Context, name, uuid string) error {
	return b.change(ctx, name, "set uuid", func(ctx context.Context) error { return b.s.DM.SetUUID(ctx, name, uuid) })
}

// Remove is the Mapper's Remove under the bound.
func (b boundedDM) Remove(ctx context.Context, name string) error {
	return b.change(ctx, name, "remove", func(ctx context.Context) error { return b.s.DM.Remove(ctx, name) })
}

// Reload is the Mapper's Reload under the bound.
func (b boundedDM) Reload(ctx context.Context, name, table string) error {
	return b.change(ctx, name, "reload", func(ctx context.Context) error { return b.s.DM.Reload(ctx, name, table) })
}

// Suspend is the Mapper's Suspend under the bound.
func (b boundedDM) Suspend(ctx context.Context, name string) error {
	return b.change(ctx, name, "suspend", func(ctx context.Context) error { return b.s.DM.Suspend(ctx, name) })
}

// Resume is the Mapper's Resume under the bound.
func (b boundedDM) Resume(ctx context.Context, name string) error {
	return b.change(ctx, name, "resume", func(ctx context.Context) error { return b.s.DM.Resume(ctx, name) })
}

// ReplaceWithError is the Mapper's ReplaceWithError under the bound.
func (b boundedDM) ReplaceWithError(ctx context.Context, name string) error {
	return b.change(ctx, name, "error swap", func(ctx context.Context) error {
		return b.s.DM.ReplaceWithError(ctx, name)
	})
}

// Info is the Mapper's Info under the bound. A read is not held back
// by a stuck call: the kernel answers it beside a suspend that waits.
func (b boundedDM) Info(ctx context.Context, name string) (dm.Info, error) {
	return bounded(ctx, b.s, name, "info", nil, b.s.DM.Info)
}

// Table is the Mapper's Table under the bound.
func (b boundedDM) Table(ctx context.Context, name string) (string, error) {
	return bounded(ctx, b.s, name, "table", nil, b.s.DM.Table)
}

func (b boundedDM) change(ctx context.Context, name, what string, call func(context.Context) error) error {
	if prev, ok := b.s.stuck.get(name); ok {
		return errors.Wrapf(ErrDMStuck, "%s: %s since %s; %s waits", name, prev.op,
			prev.since.UTC().Format(time.RFC3339), what)
	}

	// A daemon already gone when the call starts is no reason to give
	// it up: only a call that waits for no request runs without one.
	abort := b.exited

	select {
	case <-abort:
		abort = nil
	default:
	}

	_, err := bounded(ctx, b.s, name, what, abort, func(ctx context.Context, _ string) (struct{}, error) {
		return struct{}{}, call(ctx)
	})

	return err
}

type boundedResult[T any] struct {
	val T
	err error
}

// bounded runs call under DMTimeout, and gives up on it, recording it as
// stuck, when it does not return after its cancellation either, or at
// once when abort closes.
func bounded[T any](ctx context.Context, s *Supervisor, name, what string, abort <-chan struct{},
	call func(context.Context, string) (T, error),
) (T, error) {
	timeout := s.dmTimeout()
	cctx, cancel := context.WithTimeout(ctx, timeout)
	done := make(chan boundedResult[T], 1)
	start := s.clock().Now()

	go func() {
		val, err := call(cctx, name)
		done <- boundedResult[T]{val: val, err: err}
	}()

	aborted := false

	select {
	case res := <-done:
		cancel()

		return res.val, res.err
	case <-cctx.Done():
	case <-abort:
		aborted = true

		cancel()
	}

	if !aborted {
		grace := time.NewTimer(timeout)
		defer grace.Stop()

		select {
		case res := <-done:
			cancel()

			if res.err != nil && ctx.Err() == nil {
				res.err = errors.Wrapf(res.err, "dm: %s %s did not return within %s", what, name, timeout)
			}

			return res.val, res.err
		case <-grace.C:
		}
	}

	s.leaveStuck(name, what, start, func() {
		<-done
		cancel()
	})

	var zero T

	if aborted {
		return zero, errors.Wrapf(ErrDMStuck, "%s: %s since %s; the daemon behind it exited", name, what,
			start.UTC().Format(time.RFC3339))
	}

	return zero, errors.Wrapf(ErrDMStuck, "%s: %s since %s", name, what, start.UTC().Format(time.RFC3339))
}

// leaveStuck records the call what on the device name, under way since
// start, as stuck until wait returns.
func (s *Supervisor) leaveStuck(name, what string, start time.Time, wait func()) {
	s.stuck.set(name, dmCall{op: what, since: start})
	s.logChange("a device-mapper call does not return", "device", name, "op", what, "since", start)
	s.changed()

	go func() {
		wait()
		s.stuck.clear(name)
		s.logChange("a stuck device-mapper call returned", "device", name, "op", what)
		s.changed()
	}()
}
