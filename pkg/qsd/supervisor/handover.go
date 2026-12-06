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
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
)

// DefaultHandoverWait bounds one handover an older pod is asked for: its
// quit drains and closes the image, or a kill ends the daemon, well
// within it (5.6).
const DefaultHandoverWait = 3 * time.Minute

// ErrHandoverStuck: the older pod has not handed the volume over within
// the bound. The volume stays its: no daemon opens the image here until
// the ownership is free, which deleting the older pod does.
var ErrHandoverStuck = errors.New("qsd: the older pod does not hand the volume over")

// StuckHandover is a volume an older pod has not handed over in time.
type StuckHandover struct {
	Name  string    `json:"name"`
	Since time.Time `json:"since"`
}

// handover is one handover asked of the older pods, which may outlive
// the volume's call that started it.
type handover struct {
	// done is closed with err set once the peers answered.
	done chan struct{}
	err  error
	// late is closed when the handover exceeded the bound; since is
	// when it took the turn.
	late  chan struct{}
	since time.Time
}

// handovers are the handovers under way. One at a time holds the turn,
// so that each volume pauses alone (5.6); one that exceeds the bound
// gives the turn up and goes on, so that a stuck volume of the older
// pod holds back no other.
type handovers struct {
	once  sync.Once
	turn  chan struct{}
	mu    sync.Mutex
	calls map[string]*handover
}

// pull asks the peers to hand name over and waits for the answer, at
// most until the handover exceeded the bound; false when this supervisor
// asks none. A call that finds one under way joins it.
func (s *Supervisor) pull(ctx context.Context, name string) (bool, error) {
	s.mu.Lock()
	may, life := s.Peers != nil && !s.retired, s.ctx
	s.mu.Unlock()

	if !may {
		return false, nil
	}

	if life == nil {
		life = context.Background()
	}

	call := s.handing.start(life, name, s) //nolint:contextcheck // the handover outlives the call; it ends with the supervisor

	select {
	case <-call.done:
		s.handing.forget(name, call)

		return true, errors.Wrapf(call.err, "qsd: hand %s over", name)
	case <-call.late:
		return true, errors.WithStack(errors.Mark(errors.Wrapf(ErrHandoverStuck, "%s: asked at %s", name,
			call.since.UTC().Format(time.RFC3339)), ErrHeldByPeer))
	case <-ctx.Done():
		return true, errors.WithStack(ctx.Err())
	}
}

// start returns the handover of name under way, or starts one.
func (h *handovers) start(life context.Context, name string, s *Supervisor) *handover {
	h.once.Do(func() { h.turn = make(chan struct{}, 1) })

	h.mu.Lock()
	defer h.mu.Unlock()

	if call, ok := h.calls[name]; ok {
		return call
	}

	if h.calls == nil {
		h.calls = map[string]*handover{}
	}

	call := &handover{done: make(chan struct{}), late: make(chan struct{})}
	h.calls[name] = call

	go h.run(life, name, s, call)

	return call
}

// run takes the turn, asks the peers, and gives the turn up when they
// answer or when the bound passes, whichever is first.
func (h *handovers) run(life context.Context, name string, s *Supervisor, call *handover) {
	select {
	case h.turn <- struct{}{}:
	case <-life.Done():
		call.err = errors.WithStack(life.Err())
		close(call.done)

		return
	}

	release := sync.OnceFunc(func() { <-h.turn })

	h.mu.Lock()
	call.since = s.clock().Now()
	h.mu.Unlock()

	timer := time.AfterFunc(s.handoverWait(), func() {
		release()
		close(call.late)
		s.logf("a handover does not return", "volume", name, "after", s.handoverWait())
		s.feed.bump()
	})

	call.err = s.Peers.HandOver(life, name)

	timer.Stop()
	release()
	close(call.done)
}

// forget drops a handover that answered.
func (h *handovers) forget(name string, call *handover) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.calls[name] == call {
		delete(h.calls, name)
	}
}

// stuck lists the handovers past the bound that have not answered.
func (h *handovers) stuck() []StuckHandover {
	h.mu.Lock()
	defer h.mu.Unlock()

	var out []StuckHandover

	for name, call := range h.calls {
		select {
		case <-call.done:
			continue
		default:
		}

		select {
		case <-call.late:
			out = append(out, StuckHandover{Name: name, Since: call.since})
		default:
		}
	}

	slices.SortFunc(out, func(a, b StuckHandover) int { return strings.Compare(a.Name, b.Name) })

	return out
}

func (s *Supervisor) handoverWait() time.Duration {
	if s.HandoverWait > 0 {
		return s.HandoverWait
	}

	return DefaultHandoverWait
}
