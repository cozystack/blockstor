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
	"fmt"
	"sync"
	"time"
)

// DefaultLogRepeat is how often a line that repeats unchanged is logged
// again, with the count of the times it was held back.
const DefaultLogRepeat = 5 * time.Minute

// maxRepeatKeys bounds the lines remembered; past it, those not logged
// within the window are forgotten.
const maxRepeatKeys = 256

// repeats holds back a background line that repeats unchanged: a poll
// that fails the same way every tick logged some 27 000 lines in 12
// minutes on the stand. A line is logged the first time, whenever its
// message or values change, and once per window while it repeats, with
// the count of the times it was held back.
type repeats struct {
	mu    sync.Mutex
	lines map[string]*repeated
}

type repeated struct {
	logged time.Time
	held   int
}

// admit reports whether the line of msg and args is logged now, and how
// many times it was held back since it last was.
func (r *repeats) admit(now time.Time, window time.Duration, msg string, args []any) (bool, int) {
	key := msg + "\x00" + fmt.Sprint(args...)

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.lines == nil {
		r.lines = map[string]*repeated{}
	}

	line, seen := r.lines[key]
	if seen && now.Sub(line.logged) < window {
		line.held++

		return false, 0
	}

	held := 0
	if seen {
		held = line.held
	}

	if !seen && len(r.lines) >= maxRepeatKeys {
		for k, l := range r.lines {
			if now.Sub(l.logged) >= window {
				delete(r.lines, k)
			}
		}
	}

	r.lines[key] = &repeated{logged: now}

	return true, held
}
