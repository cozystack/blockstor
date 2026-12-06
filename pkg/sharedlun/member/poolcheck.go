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
	"context"
	"sync"
	"time"
)

// bounded runs a call per key on its own and waits for it a bounded
// time: while a call of a key has not returned, no second one is started,
// and a caller joins it and waits for what is left of the bound since it
// started. The call outlives a caller that gave up on it. The zero value
// is ready to use.
type bounded[T any] struct {
	mu       sync.Mutex
	inflight map[string]*boundedCall[T]
}

type boundedCall[T any] struct {
	started time.Time
	value   T
	done    chan struct{}
}

// run runs call for key, or joins the call still running, and answers its
// value, or false once wait since the call started is over.
func (b *bounded[T]) run(ctx context.Context, key string, wait time.Duration, call func(context.Context) T) (T, bool) {
	b.mu.Lock()

	if b.inflight == nil {
		b.inflight = map[string]*boundedCall[T]{}
	}

	running, busy := b.inflight[key]
	if !busy {
		running = &boundedCall[T]{started: time.Now(), done: make(chan struct{})}
		b.inflight[key] = running

		go func() {
			running.value = call(context.WithoutCancel(ctx))

			b.mu.Lock()
			delete(b.inflight, key)
			b.mu.Unlock()
			close(running.done)
		}()
	}

	b.mu.Unlock()

	timer := time.NewTimer(max(0, wait-time.Since(running.started)))
	defer timer.Stop()

	select {
	case <-running.done:
		return running.value, true
	case <-timer.C:
	case <-ctx.Done():
	}

	var none T

	return none, false
}

// CheckPoolWait is how long the satellite's pool pass waits for the check
// of a node's pool of a space (CheckPool) before it moves on.
const CheckPoolWait = 10 * time.Second

// ReasonNoAnswer is the reason of a pool check that did not return within
// its wait: an LVM command or a device read of the space hangs, so the
// pool's state is unknown.
const ReasonNoAnswer = "NoAnswer"

// PoolChecks bounds the checks of a node's pools of shared spaces: a
// check runs on its own, the pool pass waits for it CheckPoolWait at
// most, and while it has not returned no second check of the space is
// started. A command of a space that hangs, a `vgs` on a LUN that stopped
// answering or behind the LVM lock of a hung command of the space's pass,
// then holds no other work of the pool pass: the answer to a probe of
// the pool among it. The zero value is ready to use.
type PoolChecks struct {
	checks bounded[PoolState]
}

// Check runs check for spaceID, or joins the one still running, and
// answers its state, or ReasonNoAnswer once wait (zero is CheckPoolWait)
// since the check started is over.
func (p *PoolChecks) Check(ctx context.Context, spaceID string, wait time.Duration,
	check func(context.Context) PoolState,
) PoolState {
	if wait <= 0 {
		wait = CheckPoolWait
	}

	state, ok := p.checks.run(ctx, spaceID, wait, check)
	if ok {
		return state
	}

	return PoolState{Reason: ReasonNoAnswer, Message: "the check of the node's volume group of shared space " + spaceID +
		" has not returned within " + wait.String() + " (an LVM command or a device read of the space hangs); " +
		"the pool's last state is kept"}
}
