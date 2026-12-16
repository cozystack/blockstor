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

package supervisor_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

func statusOf(p *pod, volume string) supervisor.Status {
	for _, st := range p.sup.Statuses(context.Background()) {
		if st.Name == volume {
			return st
		}
	}

	return supervisor.Status{Name: "<gone>"}
}

func stuckNames(p *pod) []string {
	stuck := p.sup.Visibility().StuckHandovers
	out := make([]string, 0, len(stuck))

	for _, h := range stuck {
		out = append(out, h.Name)
	}

	return out
}

// Q7 (stand, surge roll): the old pod's worker of one volume does not
// return, so its handover never answers. The new pod reports that
// volume once the bound passes, takes every other volume over, and
// waits for that one only: no daemon opens its image while the old pod
// may hold it. Deleting the old pod ends the wait.
func TestAStuckHandoverHoldsBackOnlyItsVolume(t *testing.T) {
	r, old, other := newHandoverRig(t)
	r.handoverWait = 50 * time.Millisecond

	released := make(chan struct{})
	gone := gateCloser{gate: released, once: new(sync.Once)}
	t.Cleanup(gone.open)

	// The stuck volume asks first and holds the turn the handovers take
	// one at a time.
	asked := make(chan struct{})
	ask := sync.OnceFunc(func() { close(asked) })

	next := r.bootPod(2, false, peersFunc(func(ctx context.Context, volume string) error {
		if volume == name {
			ask()

			// The old pod's worker of this volume is stuck: the call
			// returns only when the old pod is gone.
			select {
			case <-released:
				return errCrashed
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		select {
		case <-asked:
		case <-ctx.Done():
			return ctx.Err()
		}

		return handTo(old, 2)(ctx, volume)
	}))

	eventually(t, "the other volume on the new pod", func() bool { return running(next, other.Name) })
	eventually(t, "the stuck handover reported", func() bool {
		got := stuckNames(next)

		return len(got) == 1 && got[0] == name && statusOf(next, name).Blocked == "HandoverStuck"
	})

	never(t, "the stuck volume served by the new pod, or the pod ready", func() bool {
		return running(next, name) || next.sup.Ready()
	})

	if !running(old, name) {
		t.Fatal("the old pod lost the volume it did not hand over")
	}

	// The operator deletes the old pod: its daemons and locks go.
	old.crash()
	gone.open()

	eventually(t, "the volume taken over once the old pod is gone", func() bool {
		return running(next, name) && next.sup.Ready() && len(stuckNames(next)) == 0
	})

	if got := r.doubleOpen(); len(got) != 0 {
		t.Fatalf("an image was open twice: %v", got)
	}
}
