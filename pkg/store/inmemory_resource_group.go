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
	"sort"
	"sync"

	"github.com/cockroachdb/errors"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
)

type inMemoryResourceGroups struct {
	mu sync.RWMutex
	m  map[string]apiv1.ResourceGroup
}

func (s *inMemoryResourceGroups) List(_ context.Context) ([]apiv1.ResourceGroup, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]apiv1.ResourceGroup, 0, len(s.m))
	for k := range s.m {
		out = append(out, s.m[k])
	}

	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })

	return out, nil
}

func (s *inMemoryResourceGroups) Get(_ context.Context, name string) (apiv1.ResourceGroup, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	rg, ok := s.m[naming.Key(name)]
	if !ok {
		return apiv1.ResourceGroup{}, errors.Wrapf(ErrNotFound, "resource group %q", name)
	}

	return rg, nil
}

func (s *inMemoryResourceGroups) GetUncached(ctx context.Context, name string) (apiv1.ResourceGroup, error) {
	return s.Get(ctx, name)
}

func (s *inMemoryResourceGroups) Create(_ context.Context, rg *apiv1.ResourceGroup) error {
	if rg == nil {
		return errors.New("nil ResourceGroup")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.m[naming.Key(rg.Name)]; exists {
		return errors.Wrapf(ErrAlreadyExists, "resource group %q", rg.Name)
	}

	s.m[naming.Key(rg.Name)] = *rg

	return nil
}

func (s *inMemoryResourceGroups) Update(_ context.Context, rg *apiv1.ResourceGroup) error {
	if rg == nil {
		return errors.New("nil ResourceGroup")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	prev, exists := s.m[naming.Key(rg.Name)]
	if !exists {
		return errors.Wrapf(ErrNotFound, "resource group %q", rg.Name)
	}

	next := *rg
	// Bug-021: nil wire annotations = "untouched"; empty = "clear".
	// Mirrors the k8s store's mergeUserAnnotationsInto contract.
	next.Annotations = carryAnnotationsOnNil(next.Annotations, prev.Annotations)
	s.m[naming.Key(rg.Name)] = next

	return nil
}

// PatchResourceGroup runs `mutate` atomically against the live entry
// under the write lock — the InMemory store has no resourceVersion
// surface so a single lock-held mutate doubles as the retry loop the
// k8s backend needs. Disjoint concurrent edits all converge.
func (s *inMemoryResourceGroups) PatchResourceGroup(_ context.Context, name string, mutate func(*apiv1.ResourceGroup) error) error {
	if mutate == nil {
		return errors.New("nil mutate")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	rg, ok := s.m[naming.Key(name)]
	if !ok {
		return errors.Wrapf(ErrNotFound, "resource group %q", name)
	}

	prevAnnotations := rg.Annotations

	// A struct copy is shallow: the maps and slices in it still address
	// the stored object, so a mutator that fails partway would leave its
	// edits behind. Hand it a real copy instead.
	working := cloneForPatch(rg)

	err := mutate(&working)
	if err != nil {
		return errors.Wrapf(err, "patch ResourceGroup %q", name)
	}

	// Bug-021: same annotation contract as Update — a closure that
	// nils the map means "untouched", not "clear".
	working.Annotations = carryAnnotationsOnNil(working.Annotations, prevAnnotations)
	s.m[naming.Key(name)] = working

	return nil
}

func (s *inMemoryResourceGroups) Delete(_ context.Context, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.m[naming.Key(name)]; !exists {
		return errors.Wrapf(ErrNotFound, "resource group %q", name)
	}

	delete(s.m, naming.Key(name))

	return nil
}
