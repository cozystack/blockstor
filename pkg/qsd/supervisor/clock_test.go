// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"sync"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

// tick is the step of a fakeClock: the rig's ArmPoll and HolderPoll.
const tick = 2 * time.Millisecond

// stuck bounds the wall time a ticker's loop may take for one tick.
const stuck = 10 * time.Second

// fakeClock is a supervisor.Clock that moves only when a test steps it.
// A step delivers a tick to every ticker that is due and returns once
// each of those loops handled it and waits again, so what a test reads
// after a step is what the loops made of it, however slow the machine.
type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	tickers []*fakeTicker
}

type fakeTicker struct {
	clock  *fakeClock
	period time.Duration
	next   time.Time
	ch     chan time.Time
	stop   chan struct{}
	// calls counts the reads of C, one per wait of the loop; received
	// the ticks it took. A loop that took a tick waits again once calls
	// exceeds received.
	calls, received int
	stopped         bool
}

// clocks are the fake clocks of the running tests, by test, for the
// waits of eventually, never and waitChange to step.
var clocks sync.Map //nolint:gochecknoglobals // eventually and never take no rig

func newFakeClock(t *testing.T) *fakeClock {
	t.Helper()

	c := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	clocks.Store(t, c)
	t.Cleanup(func() { clocks.Delete(t) })

	return c
}

// step moves the clock of t by one tick, if t has one.
func step(t *testing.T) {
	t.Helper()

	if c, ok := clocks.Load(t); ok {
		c.(*fakeClock).advance(t, tick)
	}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.now
}

func (c *fakeClock) NewTicker(d time.Duration) supervisor.Ticker {
	c.mu.Lock()
	defer c.mu.Unlock()

	tk := &fakeTicker{clock: c, period: d, next: c.now.Add(d), ch: make(chan time.Time), stop: make(chan struct{})}
	c.tickers = append(c.tickers, tk)

	return tk
}

func (tk *fakeTicker) C() <-chan time.Time {
	tk.clock.mu.Lock()
	defer tk.clock.mu.Unlock()

	tk.calls++

	return tk.ch
}

func (tk *fakeTicker) Stop() {
	tk.clock.mu.Lock()
	defer tk.clock.mu.Unlock()

	if !tk.stopped {
		tk.stopped = true
		close(tk.stop)
	}
}

// advance moves the clock by d in ticks and delivers what is due.
func (c *fakeClock) advance(t *testing.T, d time.Duration) {
	t.Helper()

	for moved := time.Duration(0); moved < d; moved += tick {
		c.mu.Lock()
		c.now = c.now.Add(min(tick, d-moved))
		now := c.now

		var due []*fakeTicker

		live := c.tickers[:0]

		for _, tk := range c.tickers {
			if tk.stopped {
				continue
			}

			live = append(live, tk)

			if now.Before(tk.next) {
				continue
			}

			due = append(due, tk)

			for !now.Before(tk.next) {
				tk.next = tk.next.Add(tk.period)
			}
		}

		c.tickers = live
		c.mu.Unlock()

		for _, tk := range due {
			tk.deliver(t, now)
		}
	}
}

// deliver hands the loop of tk a tick and waits until it waits again or
// stopped.
func (tk *fakeTicker) deliver(t *testing.T, now time.Time) {
	t.Helper()

	deadline := time.After(stuck)

	select {
	case tk.ch <- now:
	case <-tk.stop:
		return
	case <-deadline:
		t.Fatalf("a ticker's loop took no tick at %s within %s", now, stuck)
	}

	tk.clock.mu.Lock()
	tk.received++
	tk.clock.mu.Unlock()

	for {
		tk.clock.mu.Lock()
		done := tk.stopped || tk.calls > tk.received
		tk.clock.mu.Unlock()

		if done {
			return
		}

		select {
		case <-deadline:
			t.Fatalf("a ticker's loop did not finish its tick at %s within %s", now, stuck)
		case <-time.After(50 * time.Microsecond):
		}
	}
}
