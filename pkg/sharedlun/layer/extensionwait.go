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
)

// ExtensionWaits remembers since when each commit has waited for its
// base's extension (8.2, before the job), so that the wait is bounded
// by ExtensionWait. It is the merge controller's memory: a restart
// starts the wait again, which delays the bound and never lifts it. The
// zero value is ready.
type ExtensionWaits struct {
	mu    sync.Mutex
	since map[Merge]time.Time
}

// Expired notes where a step left m at now and reports whether m has
// waited for its base's extension for ExtensionWait. A merge that left
// the wait, and one not seen for twice the bound, is forgotten.
func (w *ExtensionWaits) Expired(m *Merge, step MergeStep, now time.Time) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	for key, since := range w.since {
		if now.Sub(since) > 2*ExtensionWait {
			delete(w.since, key)
		}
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
