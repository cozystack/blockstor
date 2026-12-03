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
)

// changes is a counter of what the satellite reacts to: a volume's kind,
// whether a daemon runs, and whether requests wait on a standby device
// (docs/shared-lun-qcow2.md 9.3). A waiter is woken on every change, so
// a takeover does not wait for a poll.
type changes struct {
	mu   sync.Mutex
	seq  uint64
	wake chan struct{}
}

func (c *changes) bump() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.seq++

	if c.wake != nil {
		close(c.wake)
		c.wake = nil
	}
}

// current returns the counter and a channel closed at its next change.
func (c *changes) current() (uint64, <-chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.wake == nil {
		c.wake = make(chan struct{})
	}

	return c.seq, c.wake
}

// Changes returns the change counter once it differs from since, or
// when ctx ends, whichever is first. A caller passes back what it got,
// so no change between two calls is missed; 0 returns at once after a
// restart of the supervisor, whose counter starts at 1.
func (s *Supervisor) Changes(ctx context.Context, since uint64) uint64 {
	for {
		seq, wake := s.feed.current()
		if seq != since {
			return seq
		}

		select {
		case <-ctx.Done():
			return seq
		case <-wake:
		}
	}
}

// changed tells the waiters that something they look at changed.
func (s *Supervisor) changed() { s.feed.bump() }
