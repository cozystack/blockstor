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
	mu       sync.Mutex
	inflight map[string]*poolCheck
}

type poolCheck struct {
	started time.Time
	state   PoolState
	done    chan struct{}
}

// Check runs check for spaceID, or joins the one still running, and
// answers its state, or ReasonNoAnswer once wait (zero is CheckPoolWait)
// since the check started is over.
func (p *PoolChecks) Check(ctx context.Context, spaceID string, wait time.Duration,
	check func(context.Context) PoolState,
) PoolState {
	p.mu.Lock()

	if p.inflight == nil {
		p.inflight = map[string]*poolCheck{}
	}

	call, busy := p.inflight[spaceID]
	if !busy {
		call = &poolCheck{started: time.Now(), state: PoolState{}, done: make(chan struct{})}
		p.inflight[spaceID] = call

		// The check outlives a pass that gave up on it.
		go func() {
			call.state = check(context.WithoutCancel(ctx))

			p.mu.Lock()
			delete(p.inflight, spaceID)
			p.mu.Unlock()
			close(call.done)
		}()
	}

	p.mu.Unlock()

	if wait <= 0 {
		wait = CheckPoolWait
	}

	timer := time.NewTimer(max(0, wait-time.Since(call.started)))
	defer timer.Stop()

	select {
	case <-call.done:
		return call.state
	case <-timer.C:
	case <-ctx.Done():
	}

	return PoolState{Reason: ReasonNoAnswer, Message: "the check of the node's volume group of shared space " + spaceID +
		" has not returned within " + wait.String() + " (an LVM command or a device read of the space hangs); " +
		"the pool's last state is kept"}
}
