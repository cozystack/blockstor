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

package controllers

import "sync"

// failureEvents remembers the reason of the last failure reported for each
// replica, so a refusal (applyRefusals) is reported once when the replica
// starts meeting it rather than on every retry. A refusal is answered the
// same way until someone acts: a tenant key Secret that was deleted stays
// deleted, and the replica is retried for as long as the volume exists,
// every 30 seconds once the back-off reaches tenantKeyMaxRequeue (other
// refusals back off further, to applyFailureMaxRequeue). The recorder cannot fold the repeats into one Event
// series: each pass names another resourceVersion of the Resource, so
// each Event is a new object.
//
// A failure of another kind, a refusal under another reason, or an apply
// that goes through starts over, so the next refusal is reported again.
type failureEvents struct {
	mu   sync.Mutex
	last map[string]string
}

// report records that name's apply failed under reason and says whether
// to emit its Event.
func (f *failureEvents) report(name, reason string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	previous, seen := f.last[name]
	if f.last == nil {
		f.last = map[string]string{}
	}

	f.last[name] = reason

	return !seen || previous != reason || !isRefusalReason(reason)
}

// forget drops what was recorded for name: its apply went through, or the
// replica is gone.
func (f *failureEvents) forget(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	delete(f.last, name)
}

// isRefusalReason reports whether reason is one of the applyRefusals.
func isRefusalReason(reason string) bool {
	for _, refusal := range applyRefusals() {
		if refusal.reason == reason {
			return true
		}
	}

	return false
}
