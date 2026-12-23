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

package store

import (
	"context"
	"sync"

	"github.com/cozystack/blockstor/pkg/naming"
)

// SharedRestoreState is what the shared restore controller reported on a
// definition whose volume definitions are restored from a shared
// snapshot, its condition SharedVolumesRestored
// (docs/shared-lun-snapshots.md S47). Status is empty while it reported
// nothing; ObservedGeneration is the generation of the definition it
// reported on, Generation the definition's own.
type SharedRestoreState struct {
	Generation         int64
	ObservedGeneration int64
	Status             string
	Reason             string
	Message            string
}

// Current reports whether the state is the controller's report on the
// definition as it is now.
func (s SharedRestoreState) Current() bool {
	return s.Status != "" && s.ObservedGeneration >= s.Generation
}

// SharedRestoreStore reads what the shared restore controller reported.
type SharedRestoreStore interface {
	// GetDirect reads it from the API server, past any cache: a door
	// waits for a report on the generation it wrote.
	GetDirect(ctx context.Context, definition string) (SharedRestoreState, error)
}

// inMemorySharedRestores holds the reports a test writes in place of
// the controller.
type inMemorySharedRestores struct {
	mu sync.Mutex
	m  map[string]SharedRestoreState
}

// GetDirect implements SharedRestoreStore.
func (s *inMemorySharedRestores) GetDirect(_ context.Context, definition string) (SharedRestoreState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.m[naming.Key(definition)], nil
}

// SharedRestores implements SharedStore.
func (s *InMemory) SharedRestores() SharedRestoreStore { return s.sharedRestores }

// SetSharedRestore records state as the controller's report on
// definition, for a test that stands in for the controller.
func (s *InMemory) SetSharedRestore(definition string, state SharedRestoreState) {
	s.sharedRestores.mu.Lock()
	defer s.sharedRestores.mu.Unlock()

	s.sharedRestores.m[naming.Key(definition)] = state
}
