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

package rest

import (
	"context"
	"time"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// DefaultSharedProbeWait is how long the binaries let an `sp create` of a
// shared pool wait for the probe of persistent reservations.
const DefaultSharedProbeWait = 10 * time.Second

// sharedProbePoll is how often the wait looks at the space.
const sharedProbePoll = 200 * time.Millisecond

// sharedProbeResult waits up to SharedProbeWait for the space's
// reservation level and answers it as `sp create` of a shared pool
// reports it (D48): the same warning `sp l` shows, or an Info that the
// probe has not finished. A space whose reservation is held and
// persistent adds nothing.
func (s *Server) sharedProbeResult(ctx context.Context, spaceID string) []apiv1.APICallRc {
	shared, ok := s.Store.(store.SharedStore)
	if !ok || s.SharedProbeWait <= 0 {
		return nil
	}

	ctx, cancel := context.WithTimeout(ctx, s.SharedProbeWait)
	defer cancel()

	ticker := time.NewTicker(sharedProbePoll)
	defer ticker.Stop()

	for {
		space, err := shared.SharedSpaces().Get(ctx, spaceID)
		if err == nil && space.Status.Reservations.State != "" {
			msg, cause := store.SpaceReservationWarning(&space)
			if msg == "" {
				return nil
			}

			return []apiv1.APICallRc{{RetCode: maskWarn, Message: msg, Cause: cause}}
		}

		select {
		case <-ctx.Done():
			return []apiv1.APICallRc{{
				RetCode: maskInfo,
				Message: "shared space " + spaceID + ": the probe of persistent reservations has not finished; " +
					"`linstor sp l` shows a warning once it found the LUN without working reservations",
			}}
		case <-ticker.C:
		}
	}
}
