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
	"net/http"
	"slices"
	"testing"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// answerAsN1 plays n1's satellite once the door asks: when the epoch goes
// above from, n1 reports Active under it with inUse.
func answerAsN1(ctx context.Context, st *store.InMemory, from int64, inUse bool) {
	for range 200 {
		vol, err := st.SharedVolumes().Get(ctx, thickVolume)
		res, resErr := st.Resources().Get(ctx, "pvc-t", "n1")

		if err == nil && resErr == nil && vol.Spec.Attach.Epoch > from {
			open := inUse
			res.State.InUse = &open
			res.Shared = []apiv1.SharedAttachment{{
				VolumeNumber: 0, ObservedEpoch: vol.Spec.Attach.Epoch, State: string(crdv1alpha1.ResourceSharedStateActive),
			}}
			_ = st.Resources().Update(ctx, &res)

			return
		}

		time.Sleep(5 * time.Millisecond)
	}
}

// D59: a qcow2 volume active on n1, idle by n1's last report, which may
// predate the consumer that opened the device since. A make-available on
// n2 asks n1 for a report made after the call (the epoch one higher) and
// moves the volume only on that report, idle. An idle report older than
// the call, one never made, or a fresh one in use moves nothing: without
// auto_manage_dual_primary the call is FAIL_IN_USE, with it n2 is
// attached beside n1, which stays the writer. A last report in use asks
// nothing: it cannot turn into a move.
func TestAQcow2MoveNeedsAReportMadeAfterTheCall(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		answer, inUse bool
		lastInUse     bool
		body          string
		code          int
		nodes         []string
	}{
		"fresh idle":        {answer: true, code: http.StatusOK, nodes: []string{"n2"}},
		"fresh idle, RWX":   {answer: true, body: `{"auto_manage_dual_primary":true}`, code: http.StatusOK, nodes: []string{"n2"}},
		"stale idle":        {code: http.StatusConflict, nodes: []string{"n1"}},
		"stale idle, RWX":   {body: `{"auto_manage_dual_primary":true}`, code: http.StatusOK, nodes: []string{"n1", "n2"}},
		"fresh in use":      {answer: true, inUse: true, code: http.StatusConflict, nodes: []string{"n1"}},
		"fresh in use, RWX": {answer: true, inUse: true, body: `{"auto_manage_dual_primary":true}`, code: http.StatusOK, nodes: []string{"n1", "n2"}},
		"last in use":       {lastInUse: true, code: http.StatusConflict, nodes: []string{"n1"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			st := seedSharedVolume(t, crdv1alpha1.SharedVolumeFormatQcow2)
			base := startSharedServer(t, st)

			code, out := makeAvailable(t, base, "n1", "")
			if code != http.StatusOK {
				t.Fatalf("n1: %d %s", code, out)
			}

			first := attachOf(t, st).Epoch
			// n1's last report: Active under the current epoch, made
			// before the call.
			reportAs(t, st, "n1", crdv1alpha1.ResourceSharedStateActive, first, tc.lastInUse)

			if tc.answer {
				go answerAsN1(t.Context(), st, first, tc.inUse)
			}

			code, out = makeAvailable(t, base, "n2", tc.body)
			if code != tc.code {
				t.Fatalf("n2: %d %s", code, out)
			}

			cur := attachOf(t, st)
			if !slices.Equal(cur.Nodes, tc.nodes) {
				t.Fatalf("attach %+v, want nodes %v", cur, tc.nodes)
			}

			// The ask is the epoch one higher; a write of the gate
			// adds one more.
			want := first
			if !tc.lastInUse {
				want++
			}

			if !slices.Equal(tc.nodes, []string{"n1"}) {
				want++
			}

			if cur.Epoch != want {
				t.Fatalf("epoch %d, want %d: %+v", cur.Epoch, want, cur)
			}

			moved := slices.Equal(tc.nodes, []string{"n2"})
			released := slices.ContainsFunc(cur.Releasing, func(r crdv1alpha1.SharedVolumeRelease) bool { return r.Node == "n1" })

			if moved != released || (moved && cur.WriterNode != "n2") || (!moved && cur.WriterNode != "n1") {
				t.Fatalf("writer and releasing %+v", cur)
			}
		})
	}
}

// D20, D59: a raw volume is never moved, so nobody is asked for a report:
// n2 is added beside the idle n1 in one write.
func TestARawAttachBesideAnIdleNodeAsksNothing(t *testing.T) {
	t.Parallel()

	st := seedThickDefinition(t)
	base := startSharedServer(t, st)

	makeAvailable(t, base, "n1", "")
	reportAs(t, st, "n1", crdv1alpha1.ResourceSharedStateActive, 1, false)

	start := time.Now()

	code, out := makeAvailable(t, base, "n2", "")
	if code != http.StatusOK {
		t.Fatalf("n2: %d %s", code, out)
	}

	if cur := attachOf(t, st); cur.Epoch != 2 || !slices.Equal(cur.Nodes, []string{"n1", "n2"}) {
		t.Fatalf("attach %+v", cur)
	}

	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("the call took %v", took)
	}
}
