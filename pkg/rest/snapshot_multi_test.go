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
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// TestSnapshotCreateMultiFansOut pins the upstream LINSTOR
// `linstor snapshot create-multiple` contract: one POST against
// /v1/actions/snapshot/multi takes per-RD snapshots and returns one
// ApiCallRc per entry. The CLI uses this for consistency-group-
// style operator flows; the per-RD POST loop replaces the previous
// 501 stub.
func TestSnapshotCreateMultiFansOut(t *testing.T) {
	st := store.NewInMemory()
	ctx := context.Background()

	// Two RDs, one diskful replica each — the multi-create batch
	// will fan out one snapshot per RD.
	for _, rd := range []string{"pvc-a", "pvc-b"} {
		if err := st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: rd}); err != nil {
			t.Fatalf("seed rd %s: %v", rd, err)
		}

		if err := st.Resources().Create(ctx, &apiv1.Resource{Name: rd, NodeName: "n1"}); err != nil {
			t.Fatalf("seed resource %s: %v", rd, err)
		}
	}

	base, stop := startServerWithStore(t, st)
	defer stop()

	body := []byte(`{"snapshots":[
		{"resource_name":"pvc-a","name":"snap-a"},
		{"resource_name":"pvc-b","name":"snap-b"}
	]}`)

	resp := httpPost(t, base+"/v1/actions/snapshot/multi", body)
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusCreated {
		t.Errorf("status: got %d, want 201", resp.StatusCode)
	}

	if got := resp.Header.Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Errorf("Content-Type: got %q, want application/json prefix", got)
	}

	var rcs []apiv1.APICallRc

	err := json.NewDecoder(resp.Body).Decode(&rcs)
	if err != nil {
		t.Fatalf("decode body: %v", err)
	}

	if len(rcs) != 2 {
		t.Fatalf("ApiCallRc count: got %d, want 2", len(rcs))
	}

	for i, rc := range rcs {
		if rc.RetCode&maskInfo == 0 {
			t.Errorf("rc[%d] not info-marked: %#v", i, rc)
		}
	}

	// Per-RD store side-effect: both snapshots ended up in the
	// store. Pin both since the handler must hit both entries.
	//
	// Bug 046 / Bug-353: every entry of one batch must carry the SAME
	// non-empty GroupID + GroupSize == batch length so the controller-
	// side suspend barrier knows when the group is fully assembled and
	// opens suspend on every sibling in one pass.
	var groupID string

	for _, rd := range []string{"pvc-a", "pvc-b"} {
		snaps, sErr := st.Snapshots().ListByDefinition(ctx, rd)
		if sErr != nil {
			t.Fatalf("list snapshots %s: %v", rd, sErr)
		}

		if len(snaps) != 1 {
			t.Errorf("snapshots for %s: got %d, want 1", rd, len(snaps))

			continue
		}

		got := snaps[0]
		if got.GroupID == "" {
			t.Errorf("snapshot %s: empty GroupID, want shared batch handle", rd)
		}

		if got.GroupSize != 2 {
			t.Errorf("snapshot %s: GroupSize=%d, want 2 (batch length)", rd, got.GroupSize)
		}

		if groupID == "" {
			groupID = got.GroupID
		} else if got.GroupID != groupID {
			t.Errorf("snapshot %s: GroupID=%q, want shared %q across the batch",
				rd, got.GroupID, groupID)
		}
	}
}

// TestSnapshotCreateMultiPartialFailure pins the best-effort semantic:
// an invalid entry returns an error rc in its slot but doesn't abort
// the valid sibling, where LINSTOR rolls the whole batch back (known
// delta 139); the status is LINSTOR's for the error rc.
func TestSnapshotCreateMultiPartialFailure(t *testing.T) {
	st := store.NewInMemory()
	ctx := context.Background()

	err := st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-ok"})
	if err != nil {
		t.Fatalf("seed rd: %v", err)
	}

	err = st.Resources().Create(ctx, &apiv1.Resource{Name: "pvc-ok", NodeName: "n1"})
	if err != nil {
		t.Fatalf("seed resource: %v", err)
	}

	base, stop := startServerWithStore(t, st)
	defer stop()

	// Entry 1 has empty name (invalid); entry 2 is good.
	body := []byte(`{"snapshots":[
		{"resource_name":"pvc-ok","name":""},
		{"resource_name":"pvc-ok","name":"snap-ok"}
	]}`)

	resp := httpPost(t, base+"/v1/actions/snapshot/multi", body)
	defer func() { _ = resp.Body.Close() }()

	// LINSTOR answers a batch with an error entry by the status of that
	// error, not 201: golinstor reads only the status.
	if resp.StatusCode != http.StatusInternalServerError {
		t.Errorf("status %d, want 500", resp.StatusCode)
	}

	var rcs []apiv1.APICallRc

	err = json.NewDecoder(resp.Body).Decode(&rcs)
	if err != nil {
		t.Fatalf("decode body: %v", err)
	}

	if len(rcs) != 2 {
		t.Fatalf("ApiCallRc count: got %d, want 2", len(rcs))
	}

	if rcs[0].RetCode&apiCallRcError == 0 {
		t.Errorf("rc[0] should be error-marked; got %#v", rcs[0])
	}

	if rcs[1].RetCode&maskInfo == 0 {
		t.Errorf("rc[1] should be info-marked; got %#v", rcs[1])
	}
}

// rcErrorStatus maps the first error rc as LINSTOR's
// ApiCallRcRestUtils.toResponse does.
func TestRcErrorStatusFollowsLinstor(t *testing.T) {
	t.Parallel()

	info := apiv1.APICallRc{RetCode: maskInfo}

	for name, tc := range map[string]struct {
		rcs  []apiv1.APICallRc
		want int
	}{
		"no error":  {rcs: []apiv1.APICallRc{info}, want: http.StatusCreated},
		"not found": {rcs: []apiv1.APICallRc{info, {RetCode: apiCallRcError | 301}}, want: http.StatusNotFound},
		"denied":    {rcs: []apiv1.APICallRc{{RetCode: apiCallRcError | 414}}, want: http.StatusForbidden},
		"in use":    {rcs: []apiv1.APICallRc{{RetCode: apiCallRcError | apiCallRcFailInUse}}, want: http.StatusInternalServerError},
		"first error wins": {
			rcs:  []apiv1.APICallRc{{RetCode: apiCallRcError | 218}, {RetCode: apiCallRcError | 301}},
			want: http.StatusInternalServerError,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if got := rcErrorStatus(tc.rcs, http.StatusCreated); got != tc.want {
				t.Fatalf("status %d, want %d", got, tc.want)
			}
		})
	}
}
