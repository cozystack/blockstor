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
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// docs/shared-lun-snapshots.md, the lost space: a snapshot of a lost
// space is on no node; its restores and a clone of its definition are
// refused with the StorageLost reason and write nothing; its delete,
// with or without a node list, completes.
func TestSharedSnapshotOfALostSpace(t *testing.T) {
	st := seedQcow2Definition(t, nil)
	seedTakenSnapshot(t, st, false)

	err := st.SharedSpaces().MarkLost(t.Context(), "san-a", &crdv1alpha1.StorageLost{
		At: metav1.NewTime(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)), Pool: "n1/san",
	})
	if err != nil {
		t.Fatal(err)
	}

	err = st.ResourceDefinitions().Create(t.Context(), &apiv1.ResourceDefinition{Name: "pvc-r", LayerStack: []string{apiv1.LayerKindStorage}})
	if err != nil {
		t.Fatal(err)
	}

	base, stop := startServerWithStore(t, st)
	defer stop()

	code, body := getCall(t, base+"/v1/resource-definitions/pvc-q/snapshots/s1")

	var shown apiv1.Snapshot
	if code != http.StatusOK || json.Unmarshal([]byte(body), &shown) != nil || len(shown.Nodes) != 0 || len(shown.Snapshots) != 0 {
		t.Fatalf("the snapshot of a lost space: %d %s", code, body)
	}

	refused := func(what string, code int, body string) {
		t.Helper()

		if code != http.StatusConflict || !strings.Contains(body, "StorageLost") || !strings.Contains(body, "san-a") {
			t.Fatalf("%s: %d %s", what, code, body)
		}
	}

	code, body = sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/snapshot-restore-volume-definition/s1", `{"to_resource":"pvc-r"}`)
	refused("volume-definition restore", code, body)

	code, body = sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/snapshot-restore-resource/s1", `{"to_resource":"pvc-r","nodes":["n1"]}`)
	refused("resource restore", code, body)

	code, body = sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/clone", `{"name":"pvc-c"}`)
	refused("clone", code, body)

	if _, err := st.SharedVolumes().Get(t.Context(), store.SharedVolumeName("pvc-r", 0)); err == nil {
		t.Fatal("a refused restore wrote a volume")
	}

	if _, err := st.ResourceDefinitions().Get(t.Context(), "pvc-c"); err == nil {
		t.Fatal("a refused clone made its definition")
	}

	resp := httpDelete(t, base+"/v1/resource-definitions/pvc-q/snapshots/s1?nodes=n1")
	code, body = resp.StatusCode, readBody(t, resp)

	_ = resp.Body.Close()

	if code != http.StatusOK {
		t.Fatalf("delete with a node list: %d %s", code, body)
	}

	if _, err := st.Snapshots().Get(t.Context(), "pvc-q", "s1"); err == nil {
		t.Fatal("the snapshot is still there")
	}
}
