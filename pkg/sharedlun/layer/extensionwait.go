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

package layer

import (
	"sync"
	"time"

	"github.com/cozystack/blockstor/pkg/naming"
)

// ExtensionHoldMax caps the hold of a commit whose base keeps missing
// its extension: each timeout in a row doubles the hold from
// ExtensionHoldFor up to it.
const ExtensionHoldMax = 2 * time.Hour

// ExtensionWaits remembers since when each commit has waited for its
// base's extension (8.2, before the job), so that the wait is bounded
// by ExtensionWait, and how many of the volume's commits of that layer
// timed out in a row, so that the hold after each grows. It is the
// merge controller's memory: a restart starts the wait again, which
// delays the bound and never lifts it, and the holds again from
// ExtensionHoldFor. The zero value is ready.
type ExtensionWaits struct {
	mu       sync.Mutex
	since    map[Merge]time.Time
	timeouts map[timeoutKey]extensionTimeouts
}

// extensionTimeouts counts the timeouts in a row of a volume's commits
// of one layer, and when the last one was.
type extensionTimeouts struct {
	count int
	last  time.Time
}

// Expired notes where a step left m at now and reports whether m has
// waited for its base's extension for ExtensionWait. A merge that left
// the wait is forgotten, and so is one whose wait began more than twice
// the bound ago: it expired long before, so no merge still waits from
// then. A merge past the wait, started, clears its layer's timeouts.
func (w *ExtensionWaits) Expired(m *Merge, step MergeStep, now time.Time) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.forget(now)

	if step == MergeStarted || step == MergeRunning || step == MergeRecorded {
		delete(w.timeouts, timeoutKeyOf(m))
	}

	if step != MergeWaitingForExtension {
		delete(w.since, *m)

		return false
	}

	if w.since == nil {
		w.since = map[Merge]time.Time{}
	}

	since, ok := w.since[*m]
	if !ok {
		w.since[*m] = now

		return false
	}

	return now.Sub(since) >= ExtensionWait
}

// HoldFor returns how long a timeout of m's wait holds m off:
// ExtensionHoldFor, doubled for each earlier timeout in a row of the
// volume's commits of that layer, up to ExtensionHoldMax (review r3
// MINOR 2), and which timeout in a row it is. It counts nothing:
// TimedOut does, once the hold is written (review r4 MINOR 8).
func (w *ExtensionWaits) HoldFor(m *Merge) (time.Duration, int) {
	w.mu.Lock()
	defer w.mu.Unlock()

	count := w.timeouts[timeoutKeyOf(m)].count + 1

	hold := ExtensionHoldFor
	for range count - 1 {
		if hold >= ExtensionHoldMax/2 {
			return ExtensionHoldMax, count
		}

		hold *= 2
	}

	return hold, count
}

// TimedOut counts a timeout of m's wait, held off at now.
func (w *ExtensionWaits) TimedOut(m *Merge, now time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.timeouts == nil {
		w.timeouts = map[timeoutKey]extensionTimeouts{}
	}

	key := timeoutKeyOf(m)
	got := w.timeouts[key]
	got.count++
	got.last = now
	w.timeouts[key] = got
}

// forget drops the waits that began more than twice the bound ago and
// the timeouts no retry followed for longer than a wait and the longest
// hold, twice.
func (w *ExtensionWaits) forget(now time.Time) {
	for key, since := range w.since {
		if now.Sub(since) > 2*ExtensionWait {
			delete(w.since, key)
		}
	}

	for key, got := range w.timeouts {
		if now.Sub(got.last) > 2*(ExtensionWait+ExtensionHoldMax) {
			delete(w.timeouts, key)
		}
	}
}

// timeoutKey is the volume and the layer whose commits' timeouts are
// counted together, as keys.
type timeoutKey struct {
	volume, layer string
}

func timeoutKeyOf(m *Merge) timeoutKey {
	return timeoutKey{volume: naming.Key(m.Volume), layer: naming.Key(m.Layer)}
}
