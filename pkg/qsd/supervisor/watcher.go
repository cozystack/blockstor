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
	"encoding/json"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/qmp"
)

// The polls that stand behind the write-threshold events (Q12): every
// DefaultPoll at rest, every FastPoll while a growth request is open or
// the device is suspended, so that a grown LV is noticed quickly.
const (
	DefaultPoll = 2 * time.Second
	FastPoll    = 250 * time.Millisecond
)

// DefaultQMPTimeout bounds one QMP call of an observation: a daemon that
// does not answer within it, a frozen one, fails the observation instead
// of holding it.
const DefaultQMPTimeout = 5 * time.Second

// Monitor is the part of a daemon's QMP connection the watcher uses.
type Monitor interface {
	QueryNodeStats(ctx context.Context) ([]qmp.BlockStats, error)
	SetWriteThreshold(ctx context.Context, node string, threshold int64) error
}

// WatchState is what the watcher must not lose with its daemon (5.4):
// wr_highest_offset restarts at zero in a new process, and a device
// suspended for growth must stay suspended. The supervisor keeps it in
// a file of the state directory.
type WatchState struct {
	// Image is the top the state is of (S21); empty in a state written
	// before tops changed under a running volume.
	Image string `json:"image,omitempty"`
	// Highest is the highest written offset ever seen on the LV.
	Highest int64 `json:"highest"`
	// Requested is the largest LV size asked for.
	Requested int64 `json:"requested"`
	// Suspended is the growth reason of the consumer's device.
	Suspended bool `json:"suspended"`
	// Last is the point of the previous growth request, or of the
	// attach before the first: where the write rate is measured from.
	Last Sample `json:"last"`
	// LVSize is the LV size last seen.
	LVSize int64 `json:"lvSize"`
}

// Watcher turns a daemon's writes into growth requests and suspends for
// one qcow2 volume, on the node that has its image open (7.1). Both
// marks are write thresholds, so that a suspend follows the write that
// crossed the second mark and not the next poll.
type Watcher struct {
	Policy  Policy
	Monitor Monitor
	// Node is the protocol node of the top the watcher watches; empty
	// means daemon.NodeProtocol, the top's node in a daemon that has
	// not switched (docs/shared-lun-snapshots.md 5.2).
	Node string
	// LVSize returns the current size of the LV, from the device
	// (BLKGETSIZE64), without an LVM call.
	LVSize func() (int64, error)
	// Suspend holds (true) or releases (false) the growth reason of the
	// consumer's device. It must not wait for another volume.
	Suspend func(ctx context.Context, hold bool) error
	// Save persists the state; it is called after every change.
	Save func(WatchState) error
	// Now is the clock; nil means time.Now.
	Now func() time.Time
	// Poll and FastPoll override DefaultPoll and FastPoll.
	Poll, FastPoll time.Duration
	// QMPTimeout overrides DefaultQMPTimeout.
	QMPTimeout time.Duration

	mu    sync.Mutex
	state WatchState
	// armed is the threshold set in the daemon; 0 is none. QEMU
	// disarms a threshold when it fires.
	armed   int64
	lastErr error
	// busySince is when the observation under way began; zero while
	// none is (QN6).
	busySince time.Time
	// silentSince is when the first of the observations in a row whose
	// QMP call did not return within QMPTimeout began; zero once the
	// daemon answered.
	silentSince time.Time
	// killedAt is when the supervisor killed the daemon for not
	// answering; zero while it has not.
	killedAt time.Time
}

// Seed sets the state the watcher starts from: what the supervisor
// recorded, and allocated, the allocation the satellite last reported,
// which is all that is left after a reboot (7.4).
func (w *Watcher) Seed(seed *WatchState, allocated int64) {
	w.mu.Lock()
	defer w.mu.Unlock()

	state := *seed

	state.Highest = max(state.Highest, allocated)
	if state.Last.At.IsZero() {
		state.Last = Sample{Highest: state.Highest, At: w.now()}
	}

	w.state = state
}

// State returns a copy of the current state.
func (w *Watcher) State() WatchState {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.state
}

// Stalled reports whether an observation of Run has been under way for
// longer than after: something it waits for does not return, and
// nothing would suspend the device when the LV runs short (QN6). A
// watcher waiting for its next poll is not stalled.
func (w *Watcher) Stalled(after time.Duration) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	return !w.busySince.IsZero() && w.now().Sub(w.busySince) > after
}

// Unanswered reports whether the daemon has not answered the watcher
// for longer than after: its QMP calls have timed out since then, or an
// observation has been under way since then. A daemon in that state,
// one that is frozen, serves nothing and is killed (QN6).
func (w *Watcher) Unanswered(after time.Duration) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	now := w.now()

	return !w.silentSince.IsZero() && now.Sub(w.silentSince) > after ||
		!w.busySince.IsZero() && now.Sub(w.busySince) > after
}

// Err is the error of the last observation, nil when it succeeded.
func (w *Watcher) Err() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.lastErr
}

// Run observes on every write-threshold event and on the poll until ctx
// ends or events closes, which is when the daemon's QMP connection
// ends. A failed observation does not end it: the next poll retries.
func (w *Watcher) Run(ctx context.Context, events <-chan qmp.Event) error {
	timer := time.NewTimer(0)
	defer timer.Stop()

	for {
		var seen int64

		select {
		case <-ctx.Done():
			return errors.WithStack(ctx.Err())
		case ev, ok := <-events:
			if !ok {
				return nil
			}

			seen = thresholdHighest(ev, w.node())
			if seen < 0 {
				continue
			}

			w.mu.Lock()
			w.armed = 0
			w.mu.Unlock()
		case <-timer.C:
		}

		w.mu.Lock()
		w.busySince = w.now()
		w.mu.Unlock()

		err := w.Observe(ctx, seen)

		w.mu.Lock()
		w.lastErr, w.busySince = err, time.Time{}
		w.mu.Unlock()

		timer.Reset(w.interval(err))
	}
}

// Observe takes one look: the highest written offset (at least seen,
// from an event) and the LV's size; it asks for growth, suspends or
// releases, and arms the mark that comes next.
func (w *Watcher) Observe(ctx context.Context, seen int64) error {
	start := w.now()

	qctx, cancel := context.WithTimeout(ctx, orDefault(w.QMPTimeout, DefaultQMPTimeout))
	defer cancel()

	stats, err := w.Monitor.QueryNodeStats(qctx)
	w.answered(ctx, start, err)

	if err != nil {
		return errors.Wrap(err, "qsd: poll the highest written offset")
	}

	size, err := w.LVSize()
	if err != nil {
		return errors.Wrap(err, "qsd: the size of the LV")
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	before := w.state
	now := Sample{Highest: max(w.state.Highest, seen), At: w.now()}

	for i := range stats {
		if stats[i].NodeName == w.node() {
			now.Highest = max(now.Highest, stats[i].Stats.WrHighestOffset)
		}
	}

	w.state.Highest, w.state.LVSize = now.Highest, size

	if want, ok := w.Policy.Request(w.state.Last, now, size); ok && want > w.state.Requested {
		w.state.Requested, w.state.Last = want, now
	}

	hold := w.Policy.ShouldSuspend(now.Highest, size)
	if hold != w.state.Suspended {
		err = w.Suspend(ctx, hold)
		if err != nil {
			return w.save(&before, errors.Wrap(err, "qsd: suspend for growth"))
		}

		w.state.Suspended = hold

		// The rate is of writes: the time the device was held does not
		// count, or every request after a pause would take the minimum
		// step (X3). It is measured again from the release.
		if !hold {
			w.state.Last = now
		}
	}

	return w.save(&before, w.arm(qctx, now.Highest, size))
}

// answered records whether the daemon answered a QMP call of the
// observation that began at start: a call that ran out of QMPTimeout,
// while the watcher itself was not being stopped, is one it did not.
func (w *Watcher) answered(ctx context.Context, start time.Time, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	switch {
	case err == nil:
		w.silentSince = time.Time{}
	case errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil && w.silentSince.IsZero():
		w.silentSince = start
	}
}

// markKilled records that the daemon was killed for not answering and
// reports whether this is the first time.
func (w *Watcher) markKilled() bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	if !w.killedAt.IsZero() {
		return false
	}

	w.killedAt = w.now()

	return true
}

// stuckAfterKill reports whether an observation is still under way
// longer than after since the daemon was killed: what holds it is not
// the daemon, and nothing below the supervisor ends it.
func (w *Watcher) stuckAfterKill(after time.Duration) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	return !w.killedAt.IsZero() && !w.busySince.IsZero() && w.now().Sub(w.killedAt) > after
}

// interval is the time to the next poll.
func (w *Watcher) interval(err error) time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Suspended at the cap, nothing is on its way: no fast poll.
	waiting := w.state.Suspended && !w.Policy.AtFinalMark(w.state.Highest, w.state.LVSize)

	if err == nil && !waiting && w.state.Requested <= w.state.LVSize {
		return orDefault(w.Poll, DefaultPoll)
	}

	return orDefault(w.FastPoll, FastPoll)
}

// arm sets the threshold of the next mark, or clears it when there is
// none; called with mu held.
func (w *Watcher) arm(ctx context.Context, highest, size int64) error {
	threshold, ok := w.Policy.Marks(highest, size)
	if !ok {
		threshold = 0
	}

	if threshold == w.armed {
		return nil
	}

	err := w.Monitor.SetWriteThreshold(ctx, w.node(), threshold)
	if err != nil {
		// Its deadline is QMPTimeout's: the watcher's own end cancels.
		if errors.Is(err, context.DeadlineExceeded) && w.silentSince.IsZero() {
			w.silentSince = w.now()
		}

		return errors.Wrap(err, "qsd: arm the write threshold")
	}

	w.armed = threshold

	return nil
}

// save persists the state when it changed; called with mu held. The
// error of the observation, if any, wins.
func (w *Watcher) save(before *WatchState, err error) error {
	if w.state != *before && w.Save != nil {
		saveErr := w.Save(w.state)
		if err == nil && saveErr != nil {
			err = errors.Wrap(saveErr, "qsd: record the watch state")
		}
	}

	return err
}

func (w *Watcher) now() time.Time {
	if w.Now != nil {
		return w.Now()
	}

	return time.Now()
}

func orDefault(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}

	return def
}

// node is the protocol node the watcher watches.
func (w *Watcher) node() string {
	if w.Node != "" {
		return w.Node
	}

	return daemon.NodeProtocol
}

func thresholdHighest(ev qmp.Event, node string) int64 {
	if ev.Name != qmp.EventBlockWriteThreshold {
		return -1
	}

	var data qmp.WriteThresholdEvent
	if json.Unmarshal(ev.Data, &data) != nil || data.NodeName != node {
		return -1
	}

	return data.HighestOffset()
}
