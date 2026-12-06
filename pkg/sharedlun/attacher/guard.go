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

package attacher

import (
	"sync"

	"github.com/cozystack/blockstor/pkg/naming"
)

// Guards orders the orphan sweep of a space against this node's syncs of
// that space (D23): a sync holds its space's guard shared, a sweep
// alone, so no grant a sync maps falls between the sweep's read and its
// kill. A space's guard leaves the other spaces alone, and a sweep only
// tries it: a sync that hangs on its LUN delays that space's sweeps and
// never stops a sync. The zero value is ready; nil orders nothing.
type Guards struct {
	mu     sync.Mutex
	spaces map[string]*sync.RWMutex
}

// of is the guard of the space, nil for nil guards.
func (g *Guards) of(spaceID string) *sync.RWMutex {
	if g == nil {
		return nil
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	if g.spaces == nil {
		g.spaces = map[string]*sync.RWMutex{}
	}

	key := naming.Key(spaceID)

	guard, ok := g.spaces[key]
	if !ok {
		guard = &sync.RWMutex{}
		g.spaces[key] = guard
	}

	return guard
}

// share holds the space's guard for a sync and returns its release.
func (g *Guards) share(spaceID string) func() {
	guard := g.of(spaceID)
	if guard == nil {
		return func() {}
	}

	guard.RLock()

	return guard.RUnlock
}

// try holds the space's guard alone for a sweep and returns its release,
// or false while a sync of the space runs.
func (g *Guards) try(spaceID string) (func(), bool) {
	guard := g.of(spaceID)
	if guard == nil {
		return func() {}, true
	}

	if !guard.TryLock() {
		return nil, false
	}

	return guard.Unlock, true
}
