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
	"io"
	"net/http"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
)

// docs/shared-lun.md 9.6: /metrics carries the level of each space's
// reservation and which nodes are fenced on it.
func TestSharedSpaceMetrics(t *testing.T) {
	st := seedThickDefinition(t)
	space := &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "san-a"}}
	space.Status.Reservations = crdv1alpha1.SharedSpaceReservations{
		State: crdv1alpha1.SharedSpaceReservationsEnabled, PersistThroughPowerLoss: true,
		Nodes: []crdv1alpha1.SharedSpaceNodeReservation{
			{Node: "n1", State: crdv1alpha1.SharedSpaceNodeRegistered, KeyEpoch: 1, ConflictsUnwatched: "permission denied"},
			{Node: "n2", State: crdv1alpha1.SharedSpaceNodeFenced, KeyEpoch: 1, Preempted: true},
			{Node: "n3", State: crdv1alpha1.SharedSpaceNodeRegistered, KeyEpoch: 1, CheckFailing: "path failed"},
			{Node: "n4", State: crdv1alpha1.SharedSpaceNodeRegistered, KeyEpoch: 1, CheckFailing: "path failed", CheckStuck: true},
			{Node: "n5", State: crdv1alpha1.SharedSpaceNodeFenced, KeyEpoch: 1, Settling: true},
		},
	}
	must(t, st.SharedSpaces().Create(t.Context(), space))

	// Two servers in one process: the collectors must not collide.
	_ = startSharedServer(t, st)
	base := startSharedServer(t, st)

	resp := httpGet(t, base+"/metrics")
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics: %d %v", resp.StatusCode, err)
	}

	for _, want := range []string{
		`blockstor_shared_space_reservations{space="san-a",state="Enabled"} 1`,
		`blockstor_shared_space_reservations{space="san-a",state="Unsupported"} 0`,
		`blockstor_shared_space_node_fenced{node="n1",space="san-a"} 0`,
		`blockstor_shared_space_node_fenced{node="n2",space="san-a"} 1`,
		`blockstor_shared_space_node_conflicts_unwatched{node="n1",space="san-a"} 1`,
		`blockstor_shared_space_node_conflicts_unwatched{node="n2",space="san-a"} 0`,
		`blockstor_shared_space_node_check_failing{node="n1",space="san-a"} 0`,
		`blockstor_shared_space_node_check_failing{node="n3",space="san-a"} 1`,
		`blockstor_shared_space_node_check_failing{node="n4",space="san-a"} 2`,
		`blockstor_shared_space_node_fence_settling{node="n2",space="san-a"} 0`,
		`blockstor_shared_space_node_fence_settling{node="n5",space="san-a"} 1`,
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("missing %s", want)
		}
	}
}

// docs/shared-lun.md D61: while a space is removed, /metrics says which
// members have not reported their part done.
func TestSharedSpaceTeardownMetric(t *testing.T) {
	st := seedThickDefinition(t)
	since := metav1.Now()
	space := &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "san-a"}}
	space.Spec.Members = []crdv1alpha1.SharedSpaceMember{{Node: "n1", KeyEpoch: 1}, {Node: "n2", KeyEpoch: 1}}
	space.Status.Teardown = crdv1alpha1.SharedSpaceTeardown{
		Since: &since, Nodes: []crdv1alpha1.SharedSpaceTeardownNode{{Node: "n1", Done: true}},
	}
	must(t, st.SharedSpaces().Create(t.Context(), space))

	base := startSharedServer(t, st)

	resp := httpGet(t, base+"/metrics")
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics: %d %v", resp.StatusCode, err)
	}

	for _, want := range []string{
		`blockstor_shared_space_teardown_waiting{node="n1",space="san-a"} 0`,
		`blockstor_shared_space_teardown_waiting{node="n2",space="san-a"} 1`,
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("missing %s", want)
		}
	}
}
