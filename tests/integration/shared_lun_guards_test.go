//go:build integration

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

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/tests/integration/harness"
)

const sharedGuardTimeout = 20 * time.Second

func sharedRequest(t *testing.T, method, url, body string) (int, string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), sharedGuardTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewBufferString(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}

	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}

	return resp.StatusCode, string(raw)
}

// The shared-pool refusals of docs/shared-lun.md 10.3 against the
// Kubernetes-backed store: a pool of a shared kind reads as LVM_THIN on
// the wire, and toggle-disk, a make-available on a node outside the
// space and a diskless replica are refused on a definition in it. A
// snapshot of it is a shared snapshot (docs/shared-lun-snapshots.md
// S32): labelled with its space, with no nodes and no suspend.
func TestSharedPoolGuardsK8sStore(t *testing.T) {
	stack := harness.StartStack(t)
	harness.SeedThreeNodeCluster(t, stack)

	ctx := t.Context()
	cli := stack.Env.Client

	for _, node := range []string{harness.NodeWorker1, harness.NodeWorker2} {
		err := cli.Create(ctx, &blockstoriov1alpha1.StoragePool{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "san." + node,
				Labels: map[string]string{"blockstor.org/node-name": node},
			},
			Spec: blockstoriov1alpha1.StoragePoolSpec{
				NodeName:      node,
				PoolName:      "san",
				ProviderKind:  "SHARED_LVM_QCOW2",
				SharedSpaceID: "san-a",
			},
		})
		if err != nil {
			t.Fatalf("create shared pool on %s: %v", node, err)
		}
	}

	err := cli.Create(ctx, &blockstoriov1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-shared"},
		Spec:       blockstoriov1alpha1.ResourceDefinitionSpec{LayerStack: []string{"STORAGE"}},
	})
	if err != nil {
		t.Fatalf("create definition: %v", err)
	}

	for _, node := range []string{harness.NodeWorker1, harness.NodeWorker2} {
		err = cli.Create(ctx, &blockstoriov1alpha1.Resource{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-shared." + node},
			Spec: blockstoriov1alpha1.ResourceSpec{
				ResourceDefinitionName: "pvc-shared",
				NodeName:               node,
				StoragePool:            "san",
				Props:                  map[string]string{"StorPoolName": "san"},
			},
		})
		if err != nil {
			t.Fatalf("create replica on %s: %v", node, err)
		}
	}

	base := stack.RestURL
	w1 := harness.NodeWorker1

	code, body := sharedRequest(t, http.MethodGet, base+"/v1/nodes/"+w1+"/storage-pools/san", "")

	var wire map[string]any
	if code != http.StatusOK || json.Unmarshal([]byte(body), &wire) != nil ||
		wire["provider_kind"] != "LVM_THIN" || wire["shared_space"] != "san-a" || wire["free_space_mgr_name"] != "san-a" {
		t.Fatalf("shared pool on the wire: %d %s", code, body)
	}

	refusals := []struct {
		method, path, body, want string
	}{
		{http.MethodPut, "/v1/resource-definitions/pvc-shared/resources/" + w1 + "/toggle-disk/diskless", "", "toggle-disk is refused"},
		{
			http.MethodPost, "/v1/resource-definitions/pvc-shared/resources/" + harness.NodeWorker3 + "/make-available", "{}",
			"has no SHARED_LVM_QCOW2 pool of shared space san-a",
		},
		{
			http.MethodPost, "/v1/resource-definitions/pvc-shared/resources",
			`{"resource":{"node_name":"` + harness.NodeWorker3 + `","flags":["DISKLESS"]}}`, "no diskless replicas",
		},
	}

	for _, refusal := range refusals {
		code, body = sharedRequest(t, refusal.method, base+refusal.path, refusal.body)
		if code != http.StatusBadRequest || !strings.Contains(body, refusal.want) {
			t.Errorf("%s %s: %d %s; want 400 naming %q", refusal.method, refusal.path, code, body, refusal.want)
		}
	}

	var replicas blockstoriov1alpha1.ResourceList

	err = cli.List(ctx, &replicas)
	if err != nil {
		t.Fatalf("list replicas: %v", err)
	}

	for i := range replicas.Items {
		spec := &replicas.Items[i].Spec
		if spec.ResourceDefinitionName != "pvc-shared" {
			continue
		}

		if spec.NodeName == harness.NodeWorker3 || len(spec.Flags) != 0 {
			t.Errorf("a refusal changed the replicas: %s on %s flags %v", spec.ResourceDefinitionName, spec.NodeName, spec.Flags)
		}
	}

	_, body = sharedRequest(t, http.MethodPost, base+"/v1/resource-definitions/pvc-shared/snapshots", `{"name":"s1"}`)

	var snaps blockstoriov1alpha1.SnapshotList

	err = cli.List(ctx, &snaps)
	if err != nil {
		t.Fatalf("list snapshots: %v", err)
	}

	if len(snaps.Items) != 1 || snaps.Items[0].Labels[blockstoriov1alpha1.SnapshotLabelSharedSpace] != "san-a" ||
		snaps.Items[0].Spec.SuspendIO || len(snaps.Items[0].Spec.Nodes) != 0 {
		t.Fatalf("shared snapshot: %s; stored %+v", body, snaps.Items)
	}
}
