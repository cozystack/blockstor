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
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/qmp"
)

// DefaultPoll is the poll of the highest written offset that stands
// behind the write-threshold event, as in vdsm (6.3).
const DefaultPoll = 2 * time.Second

// Monitor is the part of a daemon's QMP connection the watcher uses.
type Monitor interface {
	QueryNodeStats(ctx context.Context) ([]qmp.BlockStats, error)
	SetWriteThreshold(ctx context.Context, node string, threshold int64) error
}

// Watcher turns a daemon's writes into growth requests and suspend
// decisions for one thin volume. It runs on the writer's node only.
type Watcher struct {
	Policy  Policy
	Monitor Monitor
	// LVSize returns the current size of the LV.
	LVSize func() int64
	// RequestGrowth receives the physical size to ask the coordinator
	// for (requestedPhysicalSizeKib, in bytes here). It is called again
	// only with a larger size.
	RequestGrowth func(size int64)
	// SetSuspended receives the growth suspend reason's state changes
	// (dm.ReasonGrowth); it is called on every change, starting with
	// the first observation.
	SetSuspended func(suspended bool)
	// Poll is the interval of the offset poll; zero means DefaultPoll.
	Poll time.Duration

	requested int64
	suspended *bool
}

// Arm sets the write threshold for the current LV size. The satellite
// calls it after the attach and after every refresh that grew the LV:
// the event fires once and disarms itself.
func (w *Watcher) Arm(ctx context.Context) error {
	threshold, ok := w.Policy.Threshold(w.LVSize())

	err := w.Monitor.SetWriteThreshold(ctx, daemon.NodeProtocol, threshold)
	if err != nil {
		return errors.Wrapf(err, "qsd: arm the write threshold (needed %v)", ok)
	}

	return nil
}

// Run watches until ctx ends or events closes, which is when the
// daemon's QMP connection ends.
func (w *Watcher) Run(ctx context.Context, events <-chan qmp.Event) error {
	poll := w.Poll
	if poll <= 0 {
		poll = DefaultPoll
	}

	ticker := time.NewTicker(poll)
	defer ticker.Stop()

	for {
		var eventHighest int64

		select {
		case <-ctx.Done():
			return errors.WithStack(ctx.Err())
		case ev, ok := <-events:
			if !ok {
				return nil
			}

			eventHighest = thresholdHighest(ev)
			if eventHighest < 0 {
				continue
			}
		case <-ticker.C:
		}

		err := w.Observe(ctx, eventHighest)
		if err != nil {
			return err
		}
	}
}

// Observe polls the highest written offset of the protocol node, takes
// the larger of it and seen (an event's offset, or zero), and acts on
// it. The poll matters even after an event: the event reports the first
// write past the threshold, and writes go on while the request travels.
func (w *Watcher) Observe(ctx context.Context, seen int64) error {
	stats, err := w.Monitor.QueryNodeStats(ctx)
	if err != nil {
		return errors.Wrap(err, "qsd: poll the highest written offset")
	}

	highest := seen

	for i := range stats {
		if stats[i].NodeName == daemon.NodeProtocol {
			highest = max(highest, stats[i].Stats.WrHighestOffset)
		}
	}

	size := w.LVSize()

	if want, ok := w.Policy.Request(highest, size); ok && want > w.requested {
		w.requested = want
		w.RequestGrowth(want)
	}

	suspend := w.Policy.ShouldSuspend(highest, size)
	if w.suspended == nil || *w.suspended != suspend {
		w.suspended = &suspend
		w.SetSuspended(suspend)
	}

	return nil
}

// thresholdHighest returns the highest offset of a write-threshold
// event on the protocol node, or -1 for any other event.
func thresholdHighest(ev qmp.Event) int64 {
	if ev.Name != qmp.EventBlockWriteThreshold {
		return -1
	}

	var data qmp.WriteThresholdEvent
	if json.Unmarshal(ev.Data, &data) != nil || data.NodeName != daemon.NodeProtocol {
		return -1
	}

	return data.HighestOffset()
}
