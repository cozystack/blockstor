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

package member

import (
	"strings"
	"testing"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
)

// Stand finding (E15 d, e): a path whose iSCSI session is in recovery
// held the whole pass for its recovery_tmo, and the pass reported the
// map's longer bound only after it, so a fence settled for the shorter
// one. The bound is reported before any command, a stuck path holds the
// pass for the guard's wait only, is left out of the check, and gets no
// second command while the first is in flight.
func TestAStuckPathDoesNotHoldThePass(t *testing.T) {
	t.Parallel()

	w := newMultipathWorld(t)
	w.target.Guard.Wait = time.Second // the healthy paths get it too, also under load
	w.target.PathBound = map[string]time.Duration{node: 215 * time.Second}

	release := w.target.StickPath(node, "sdd")
	t.Cleanup(release)

	before := w.target.Sent(node + "/sdd ")

	for pass := range 3 {
		start := time.Now()

		err := w.register(t)
		if err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}

		if took := time.Since(start); took > 3*time.Second {
			t.Fatalf("pass %d took %v on a stuck path", pass, took)
		}

		e := w.entry(t)
		if e.PathCommandBoundSeconds != 215 || e.State != crdv1alpha1.SharedSpaceNodeRegistered || e.CheckFailing != "" {
			t.Fatalf("pass %d: want the bound reported and the node registered, got %+v", pass, e)
		}
	}

	if n := w.target.Sent(node+"/sdd ") - before; n != 1 {
		t.Fatalf("want one command sent to the stuck path over three passes, got %d", n)
	}

	if !w.active(t, lvName) {
		t.Fatal("a stuck path must not kill a mapping")
	}
}

// The lead's finding after scenario S: a reservation read on a device
// that is not a multipath map and does not return held the space's pass
// for as long as it hung. It is run under the guard as a path's command
// is: the pass returns after the guard's wait, the device gets no second
// command meanwhile, nothing is killed, and the entry says why: a
// registered node keeps its registration and reports checkFailing after
// CheckFailingAfter passes, an unregistered one RegisterFailing.
func TestAHangingDeviceDoesNotHoldThePass(t *testing.T) {
	t.Parallel()

	for name, registered := range map[string]bool{"registered": true, "registering": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w := newRegWorld(t, 1, nil)
			w.runner.Swept.Mark("san-a")
			w.target.Guard.Wait = 200 * time.Millisecond

			if registered {
				err := w.register(t)
				if err != nil || w.entry(t).State != crdv1alpha1.SharedSpaceNodeRegistered {
					t.Fatalf("register: %v %+v", err, w.entry(t))
				}
			}

			release := w.target.StickPath(node, "")
			t.Cleanup(release)

			before := w.target.Sent(node + " ")
			now := time.Now()
			w.runner.now = func() time.Time { return now }

			for pass := range CheckFailingAfter {
				start := time.Now()

				_ = w.register(t)

				if took := time.Since(start); took > 3*time.Second {
					t.Fatalf("pass %d took %v on a hanging device", pass, took)
				}

				now = now.Add(time.Hour) // past any register backoff
			}

			if n := w.target.Sent(node+" ") - before; n != 1 {
				t.Fatalf("want one command sent while the device hangs, got %d", n)
			}

			e := w.entry(t)

			switch {
			case registered && (e.State != crdv1alpha1.SharedSpaceNodeRegistered ||
				!strings.Contains(e.CheckFailing, "has not returned")):
				t.Fatalf("want the registration kept and checkFailing, got %+v", e)
			case !registered && (e.State != crdv1alpha1.SharedSpaceNodeUnregistered ||
				!strings.HasPrefix(e.Reason, ReasonRegisterFailing) || !strings.Contains(e.Reason, "has not returned")):
				t.Fatalf("want RegisterFailing, got %+v", e)
			}
		})
	}
}

// The bound is reported before the pass's first command: it is in the
// entry while the pass still waits on a stuck path; with every path
// stuck, the check reaches no decision and keeps the registration.
func TestTheBoundIsReportedBeforeAnyCommand(t *testing.T) {
	t.Parallel()

	w := newMultipathWorld(t)
	w.target.Guard.Wait = 2 * time.Second
	w.target.PathBound = map[string]time.Duration{node: 215 * time.Second}

	for _, path := range []string{"sdc", "sdd"} {
		t.Cleanup(w.target.StickPath(node, path))
	}

	done := make(chan error, 1)
	start := time.Now()

	go func() { done <- w.runner.register(t.Context(), "san-a") }()

	// The pass waits on a stuck path for the guard's 2 s at least; the
	// bound must be in the entry well before.
	for w.entry(t).PathCommandBoundSeconds != 215 {
		if time.Since(start) > time.Second {
			t.Fatal("the bound was not reported before the pass's commands")
		}

		time.Sleep(5 * time.Millisecond)
	}

	err := <-done
	if err == nil {
		t.Fatal("with every path stuck the check must reach no decision")
	}

	if e := w.entry(t); e.PathCommandBoundSeconds != 215 || e.State != crdv1alpha1.SharedSpaceNodeRegistered {
		t.Fatalf("want the bound reported and the registration kept, got %+v", e)
	}

	if !w.active(t, lvName) {
		t.Fatal("an undecided check must not kill a mapping")
	}
}
