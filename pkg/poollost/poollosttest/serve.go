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

// Package poollosttest stands in for the controller's decision of the
// requests to declare a pool's storage lost, for tests that run a door
// against the in-memory store.
package poollosttest

import (
	"context"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/poollost"
)

// servePoll is how often Serve looks for pending requests.
const servePoll = 20 * time.Millisecond

// Serve answers every pending request with d, as the controller does,
// until the test ends.
func Serve(t *testing.T, d *poollost.Decider) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	t.Cleanup(func() {
		cancel()
		<-done
	})

	go func() {
		defer close(done)

		for ctx.Err() == nil {
			answerPending(ctx, t, d)

			select {
			case <-ctx.Done():
			case <-time.After(servePoll):
			}
		}
	}()
}

func answerPending(ctx context.Context, t *testing.T, d *poollost.Decider) {
	t.Helper()

	pools, err := d.Store.StoragePools().List(ctx)
	if err != nil {
		return
	}

	for i := range pools {
		if !poollost.Pending(&pools[i]) {
			continue
		}

		err = d.Answer(ctx, pools[i].NodeName, pools[i].StoragePoolName)
		if err != nil && ctx.Err() == nil {
			t.Logf("answer the lost request of %s/%s: %v", pools[i].NodeName, pools[i].StoragePoolName, err)
		}
	}
}
