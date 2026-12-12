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

package attacher

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/cozystack/blockstor/pkg/naming"
)

// Guards orders the orphan sweep of a space against this node's syncs of
// that space (D23): a sync holds its space's guard shared, a sweep
// alone, so no grant a sync maps falls between the sweep's read and its
// kill. A space's guard leaves the other spaces alone. A sweep that finds
// syncs running stops new ones of its space and waits, for a bounded
// time, for the running ones to leave: the syncs of a busy space cannot
// starve it, and a sync that hangs on its LUN costs that space's other
// syncs at most the bound, once: until the syncs a sweep gave up on
// leave, the next sweeps take the guard only when it is free, without
// holding new syncs back (review r4 M1). The zero value is ready; nil
// orders nothing.
type Guards struct {
	mu     sync.Mutex
	spaces map[string]*spaceGuard
}

// spaceGuard is one space's guard: a readers-writer lock whose writer,
// once it waits, goes before new readers.
type spaceGuard struct {
	mu      sync.Mutex
	readers int
	// writer: a sweep holds the guard.
	writer bool
	// wanted: a sweep waits for the readers to leave; new readers wait
	// behind it.
	wanted bool
	// in are the readers in, by the number each came in with; next is
	// the number of the next.
	in   map[uint64]struct{}
	next uint64
	// gaveUpOn is the number of the newest reader in when a sweep last
	// gave up: the readers up to it are those it gave up on.
	gaveUpOn uint64
	// changed is closed, and replaced, on each change of the above.
	changed chan struct{}
}

// signal wakes whoever waits on a change; under mu.
func (s *spaceGuard) signal() {
	close(s.changed)
	s.changed = make(chan struct{})
}

// giveUp ends a sweep's wait and lets the waiting syncs in; the readers
// in are those the sweep gave up on.
func (s *spaceGuard) giveUp() {
	s.mu.Lock()
	s.wanted = false
	s.gaveUpOn = s.next
	s.signal()
	s.mu.Unlock()
}

// stuck reports whether a reader a sweep gave up on is still in; under
// mu.
func (s *spaceGuard) stuck() bool {
	for n := range s.in {
		if n <= s.gaveUpOn {
			return true
		}
	}

	return false
}

// enter lets a reader in and returns its number; under mu.
func (s *spaceGuard) enter() uint64 {
	if s.in == nil {
		s.in = map[uint64]struct{}{}
	}

	s.next++
	s.in[s.next] = struct{}{}
	s.readers++

	return s.next
}

// leave lets the reader n out; under mu.
func (s *spaceGuard) leave(n uint64) {
	delete(s.in, n)
	s.readers--
	s.signal()
}

// of is the guard of the space, nil for nil guards.
func (g *Guards) of(spaceID string) *spaceGuard {
	if g == nil {
		return nil
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	if g.spaces == nil {
		g.spaces = map[string]*spaceGuard{}
	}

	key := naming.Key(spaceID)

	guard, ok := g.spaces[key]
	if !ok {
		guard = &spaceGuard{changed: make(chan struct{})}
		g.spaces[key] = guard
	}

	return guard
}

// share holds the space's guard for a sync and returns its release. It
// waits while a sweep holds the guard or waits for it, until ctx ends.
func (g *Guards) share(ctx context.Context, spaceID string) (func(), error) {
	guard := g.of(spaceID)
	if guard == nil {
		return func() {}, nil
	}

	for {
		guard.mu.Lock()

		if !guard.writer && !guard.wanted {
			n := guard.enter()
			guard.mu.Unlock()

			return func() {
				guard.mu.Lock()
				guard.leave(n)
				guard.mu.Unlock()
			}, nil
		}

		changed := guard.changed
		guard.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, ctx.Err() //nolint:wrapcheck // the context's own error
		case <-changed:
		}
	}
}

// take holds the space's guard alone for a sweep and returns its
// release. While syncs of the space run, it stops new ones and waits up
// to wait for the running ones to leave; false if they did not, if
// another sweep has the guard, or if ctx ended. While a sync an earlier
// sweep gave up on is still in, it does not wait: false at once.
func (g *Guards) take(ctx context.Context, spaceID string, wait time.Duration) (func(), bool) {
	guard := g.of(spaceID)
	if guard == nil {
		return func() {}, true
	}

	timer := time.NewTimer(wait)
	defer timer.Stop()

	guard.mu.Lock()

	if guard.writer || guard.wanted || guard.stuck() {
		guard.mu.Unlock()

		return nil, false
	}

	guard.wanted = true

	for guard.readers > 0 {
		changed := guard.changed
		guard.mu.Unlock()

		select {
		case <-changed:
		case <-timer.C:
			guard.giveUp()

			return nil, false
		case <-ctx.Done():
			guard.giveUp()

			return nil, false
		}

		guard.mu.Lock()
	}

	guard.wanted = false
	guard.writer = true
	guard.mu.Unlock()

	return func() {
		guard.mu.Lock()
		guard.writer = false
		guard.signal()
		guard.mu.Unlock()
	}, true
}

// passTimeout bounds a pass of a sync or of a sweep: SyncTimeout, or
// DefaultSyncTimeout when unset.
func (a *Attacher) passTimeout() time.Duration {
	if a.SyncTimeout > 0 {
		return a.SyncTimeout
	}

	return DefaultSyncTimeout
}

// pass bounds a sync's pass by SyncTimeout and holds the space's guard
// for it; the release gives both back.
func (a *Attacher) pass(ctx context.Context, spaceID string) (context.Context, func(), error) {
	ctx, cancel := context.WithTimeout(ctx, a.passTimeout())

	unshare, err := a.Guards.share(ctx, spaceID)
	if err != nil {
		cancel()

		return nil, nil, fmt.Errorf("wait for the sweep of %s: %w", spaceID, err)
	}

	return ctx, func() {
		unshare()
		cancel()
	}, nil
}
