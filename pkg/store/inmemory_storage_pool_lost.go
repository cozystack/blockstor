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
	"time"

	"github.com/cockroachdb/errors"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
)

var (
	_ PoolProbes      = (*inMemoryStoragePools)(nil)
	_ PoolLostAnswers = (*inMemoryStoragePools)(nil)
)

// PoolProber answers a probe request in the in-memory store, as a
// satellite would; nil leaves the request unanswered.
type PoolProber func(pool apiv1.StoragePool, token string) *apiv1.PoolProbe

// SetPoolProber installs the answer of the in-memory store's satellites
// to probe requests, for tests.
func (s *InMemory) SetPoolProber(prober PoolProber) {
	s.storagePools.mu.Lock()
	defer s.storagePools.mu.Unlock()

	s.storagePools.prober = prober
}

// RequestPoolProbe implements PoolProbes.
func (s *inMemoryStoragePools) RequestPoolProbe(_ context.Context, node, pool, token string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := spKey{naming.Key(node), naming.Key(pool)}

	existing, ok := s.m[key]
	if !ok {
		return errors.Wrapf(ErrNotFound, "storage pool %q on node %q", pool, node)
	}

	existing.ProbeRequested = token

	if s.prober != nil {
		existing.Probe = s.prober(existing, token)
	}

	s.m[key] = existing

	return nil
}

// stampLostRequest stamps a new lost request with the time the store took
// it, as the API server stamps the write of one.
func stampLostRequest(prev, next *apiv1.StoragePool) {
	req := next.LostRequest
	if req == nil {
		return
	}

	old := prev.LostRequest
	if old != nil && old.Requester == req.Requester && apiv1.SameSecond(old.At, req.At) {
		return
	}

	stamped := *req
	stamped.WrittenAt = time.Now()
	next.LostRequest = &stamped
}

// SetPoolLostAnswer implements PoolLostAnswers.
func (s *inMemoryStoragePools) SetPoolLostAnswer(_ context.Context, node, pool string, answer *apiv1.StorageLostAnswer) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := spKey{naming.Key(node), naming.Key(pool)}

	existing, ok := s.m[key]
	if !ok {
		return errors.Wrapf(ErrNotFound, "storage pool %q on node %q", pool, node)
	}

	recorded := *answer
	existing.LostAnswer = &recorded
	s.m[key] = existing

	return nil
}

// poolStateFaulty is the wire state of a pool that is missing or lost.
const poolStateFaulty = "Faulty"
