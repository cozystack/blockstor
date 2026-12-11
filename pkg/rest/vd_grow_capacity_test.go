// SPDX-License-Identifier: Apache-2.0

package rest

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

const (
	capacityTestRD      = "pvc-grow-capacity"
	capacityTestInitial = 4096
	capacityTestTarget  = 8192
)

func TestVDGrowCapacityConflictsBeforeMutation(t *testing.T) {
	st := newVDGrowCapacityStore(t)
	seedVDGrowCapacityReplica(t, st, "n1", "roomy", 16384, 16384, false)
	// The free ratio allows this grow; the total ratio caps the final size.
	seedVDGrowCapacityReplica(t, st, "n2", "limited", 4096, 6144, false)
	base, stop := startServerWithStore(t, st)
	defer stop()

	resp := httpPut(t, base+"/v1/resource-definitions/"+capacityTestRD+"/volume-definitions/0",
		[]byte(`{"size_kib":8192,"override_props":{"Aux/request":"grow"}}`))
	defer func() { _ = resp.Body.Close() }()

	var entries []apiv1.APICallRc
	if err := json.NewDecoder(resp.Body).Decode(&entries); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	if resp.StatusCode != http.StatusConflict || len(entries) != 1 {
		t.Fatalf("grow: got status %d, entries %+v; want one conflict", resp.StatusCode, entries)
	}

	for _, want := range []string{"limited", "n2", "6144", propMaxTotalCapacityOversubscriptionRatio} {
		if !strings.Contains(entries[0].Message, want) {
			t.Errorf("response %q does not mention %q", entries[0].Message, want)
		}
	}

	vd, err := st.VolumeDefinitions().Get(t.Context(), capacityTestRD, 0)
	if err != nil || vd.SizeKib != capacityTestInitial || vd.Props["Aux/request"] != "" {
		t.Fatalf("definition after rejected grow: %+v, err %v", vd, err)
	}

	replicas, err := st.Resources().ListByDefinition(t.Context(), capacityTestRD)
	if err != nil {
		t.Fatalf("read replicas after rejected grow: %v", err)
	}

	for i := range replicas {
		if len(replicas[i].Annotations) != 0 {
			t.Errorf("replica %s was changed by the rejected request: %v", replicas[i].NodeName, replicas[i].Annotations)
		}
	}
}

func TestVDGrowCapacityChecksAdditionalSpace(t *testing.T) {
	for _, tc := range []struct {
		name       string
		freeKib    int64
		wantStatus int
	}{
		{name: "exact headroom", freeKib: 2048, wantStatus: http.StatusOK},
		{name: "full pool", freeKib: 0, wantStatus: http.StatusConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := newVDGrowCapacityStore(t)
			seedVDGrowCapacityReplica(t, st, "n1", "data", tc.freeKib, 8192, false)
			seedVDGrowCapacityReplica(t, st, "n2", "ignored", 0, 2048, true)
			seedVDGrowCapacityReplica(t, st, "n3", "unknown", 0, 0, false)
			seedVDGrowCapacityReplica(t, st, "n4", "missing", 0, -1, false)
			base, stop := startServerWithStore(t, st)
			defer stop()

			body, err := json.Marshal(apiv1.VolumeDefinition{SizeKib: capacityTestTarget})
			if err != nil {
				t.Fatalf("marshal grow request: %v", err)
			}

			resp := httpPut(t, base+"/v1/resource-definitions/"+capacityTestRD+"/volume-definitions/0", body)
			defer func() { _ = resp.Body.Close() }()

			if resp.StatusCode != tc.wantStatus {
				t.Errorf("grow: status %d, want %d", resp.StatusCode, tc.wantStatus)
			}
		})
	}
}

func newVDGrowCapacityStore(t *testing.T) store.Store {
	t.Helper()
	st := store.NewInMemory()
	if err := st.ResourceDefinitions().Create(t.Context(), &apiv1.ResourceDefinition{Name: capacityTestRD}); err != nil {
		t.Fatalf("seed resource definition: %v", err)
	}

	if err := st.VolumeDefinitions().Create(t.Context(), capacityTestRD,
		&apiv1.VolumeDefinition{VolumeNumber: 0, SizeKib: capacityTestInitial}); err != nil {
		t.Fatalf("seed volume definition: %v", err)
	}

	return st
}

func seedVDGrowCapacityReplica(t *testing.T, st store.Store, node, pool string, freeKib, totalKib int64, diskless bool) {
	t.Helper()

	replica := &apiv1.Resource{
		Name: capacityTestRD, NodeName: node,
		Volumes: []apiv1.Volume{{VolumeNumber: 0, StoragePool: pool, UsableKib: capacityTestInitial}},
	}
	if diskless {
		replica.Flags = []string{apiv1.ResourceFlagDiskless}
	}

	if err := st.Resources().Create(t.Context(), replica); err != nil {
		t.Fatalf("seed replica %s: %v", node, err)
	}

	if totalKib < 0 {
		return
	}

	if err := st.StoragePools().Create(t.Context(), &apiv1.StoragePool{
		NodeName: node, StoragePoolName: pool, ProviderKind: apiv1.StoragePoolKindLVMThin,
		FreeCapacity: freeKib, TotalCapacity: totalKib,
		Props: map[string]string{
			propMaxFreeCapacityOversubscriptionRatio:  "2",
			propMaxTotalCapacityOversubscriptionRatio: "1",
		},
	}); err != nil {
		t.Fatalf("seed pool %s on %s: %v", pool, node, err)
	}
}
