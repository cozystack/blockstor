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
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
)

// The REST door answers a shared snapshot by what the controller decided
// (docs/shared-lun-snapshots.md S47). These tests run without a
// controller manager, over the in-memory store, so a loop stands in for
// the shared snapshot controller: it makes the controller's checks and
// its cut with the same functions (take.Admit, take.CutOf) and records
// the outcome as the controller's condition reads through the store, a
// refusal with its kind or a take that succeeded. The take itself is
// the controller's tests' business.

// simulatedTakeWait is the answer point's bound in these tests.
const simulatedTakeWait = 10 * time.Second

// startServerWithTakes is startServerWithStore with the answer point on
// and the stand-ins for the shared snapshot and restore controllers
// running.
func startServerWithTakes(t *testing.T, st *store.InMemory) (string, func()) {
	t.Helper()

	return startServerSimulating(t, st, true)
}

// startServerWithRestores is startServerWithTakes with only the restore
// controller's stand-in: the test takes its snapshots itself.
func startServerWithRestores(t *testing.T, st *store.InMemory) (string, func()) {
	t.Helper()

	return startServerSimulating(t, st, false)
}

func startServerSimulating(t *testing.T, st *store.InMemory, takes bool) (string, func()) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)

		refused := map[string]time.Time{}

		for ctx.Err() == nil {
			if takes {
				simulateSharedTakes(ctx, st)
			}

			simulateSharedRestores(ctx, st, refused)

			select {
			case <-ctx.Done():
			case <-time.After(10 * time.Millisecond):
			}
		}
	}()

	base, stop := startServerCustom(t, &Server{
		Addr: pickFreeAddr(t), Store: st, Client: newFakeRESTClient(t), Namespace: testRESTNamespace,
		SnapshotTakeWait: simulatedTakeWait,
	})

	return base, func() {
		stop()
		cancel()
		<-done
	}
}

// simulateSharedTakes runs one pass over the shared snapshots that have
// no outcome yet.
func simulateSharedTakes(ctx context.Context, st *store.InMemory) {
	snaps, err := st.Snapshots().List(ctx)
	if err != nil {
		return
	}

	for i := range snaps {
		snap := &snaps[i]
		if snap.SharedSpaceID == "" || len(snap.Flags) > 0 {
			continue
		}

		members, size := batchOf(snaps, snap)
		if len(members) < size {
			continue
		}

		simulateTake(ctx, st, snap, members)
	}
}

// batchOf returns the snapshots of snap's group and its size; snap alone
// when it is in none.
func batchOf(snaps []apiv1.Snapshot, snap *apiv1.Snapshot) ([]apiv1.Snapshot, int) {
	id, size, ok := strings.Cut(snap.Annotations[crdv1alpha1.SnapshotAnnotationSharedBatch], ":")
	if !ok {
		return []apiv1.Snapshot{*snap}, 1
	}

	count, _ := strconv.Atoi(size)

	return slices.DeleteFunc(slices.Clone(snaps), func(other apiv1.Snapshot) bool {
		theirs, _, _ := strings.Cut(other.Annotations[crdv1alpha1.SnapshotAnnotationSharedBatch], ":")

		return theirs != id
	}), count
}

// simulateTake decides snap's take: a refusal of any member fails the
// group, the refused member with its kind; else the group's cut, and
// every member is SUCCESSFUL.
func simulateTake(ctx context.Context, st *store.InMemory, snap *apiv1.Snapshot, members []apiv1.Snapshot) {
	var rds []string

	for i := range members {
		vns := make([]int32, 0, len(members[i].VolumeDefinitions))
		for _, vd := range members[i].VolumeDefinitions {
			vns = append(vns, vd.VolumeNumber)
		}

		err := take.Admit(ctx, st, members[i].ResourceName, vns)
		if err != nil {
			failGroup(ctx, st, members, &members[i], err)

			return
		}

		rds = append(rds, members[i].ResourceName)
	}

	_, err := take.CutOf(ctx, st, rds, time.Now(), nil)
	if err != nil {
		failGroup(ctx, st, members, snap, err)

		return
	}

	for i := range members {
		members[i].Flags = append(members[i].Flags, apiv1.SnapshotFlagSuccessful)
		_ = st.Snapshots().Update(ctx, &members[i])
	}
}

// failGroup fails every member, refused with err's kind, the others
// aborted with it.
func failGroup(ctx context.Context, st *store.InMemory, members []apiv1.Snapshot, refused *apiv1.Snapshot, err error) {
	refusal, ok := take.RefusalOf(err)
	if !ok {
		return
	}

	for i := range members {
		members[i].Flags = append(members[i].Flags, snapshotFlagFailed)

		if members[i].Name == refused.Name && members[i].ResourceName == refused.ResourceName {
			members[i].AbortReason, members[i].AbortCode = refusal.Error(), refusal.Reason
		} else {
			members[i].AbortReason = "the snapshot of the same request failed"
		}

		_ = st.Snapshots().Update(ctx, &members[i])
	}
}

// simulateSharedRestores stands in for the shared restore controller:
// every definition with volume definitions declared restored from a
// shared snapshot is restored with take.RestoreVolumes, and its report
// recorded as the controller's condition reads through the store. A
// refused one is tried again after the controller's back-off, kept in
// refused.
func simulateSharedRestores(ctx context.Context, st *store.InMemory, refused map[string]time.Time) {
	rds, err := st.ResourceDefinitions().List(ctx)
	if err != nil {
		return
	}

	for i := range rds {
		rd := &rds[i]

		vds, err := st.VolumeDefinitions().List(ctx, rd.Name)
		if err != nil {
			continue
		}

		var declared []take.Declared

		for j := range vds {
			if decl, ok := take.DeclaredFrom(vds[j].VolumeNumber, vds[j].SizeKib, vds[j].Props); ok {
				declared = append(declared, decl)
			}
		}

		if len(declared) == 0 || time.Since(refused[rd.Name]) < 10*time.Second {
			continue
		}

		owner := &metav1.OwnerReference{
			APIVersion: crdv1alpha1.GroupVersion.String(), Kind: "ResourceDefinition", Name: rd.Name, UID: types.UID(rd.UUID),
		}

		waiting, err := take.RestoreVolumes(ctx, st, st, rd.Name, owner, declared, nil)

		state := store.SharedRestoreState{Status: "True", Reason: crdv1alpha1.SharedRestoreReasonRestored}

		switch {
		case err != nil:
			state = store.SharedRestoreState{Status: "False", Reason: crdv1alpha1.SharedRestoreReasonRefused, Message: err.Error()}
			refused[rd.Name] = time.Now()
		case waiting != "":
			state = store.SharedRestoreState{Status: "False", Reason: crdv1alpha1.SharedRestoreReasonWaiting, Message: waiting}
		}

		st.SetSharedRestore(rd.Name, state)
	}
}

// TestTheSimulatedTakeRefuses keeps the stand-in honest: a refusal it
// records reads back as the controller's does through the store.
func TestTheSimulatedTakeRefuses(t *testing.T) {
	st := seedQcow2Definition(t, func(v *crdv1alpha1.SharedVolume) bool {
		v.Spec.Attach.Nodes = []string{"n1", "n2"}

		return true
	})

	err := st.Snapshots().Create(t.Context(), &apiv1.Snapshot{
		Name: "s1", ResourceName: "pvc-q", SharedSpaceID: "san-a",
		VolumeDefinitions: []apiv1.SnapshotVolumeDef{{VolumeNumber: 0}},
	})
	if err != nil {
		t.Fatal(err)
	}

	simulateSharedTakes(t.Context(), st)

	got, err := st.Snapshots().Get(t.Context(), "pvc-q", "s1")
	if err != nil || got.AbortCode != crdv1alpha1.SnapshotReasonInUse || !slices.Contains(got.Flags, snapshotFlagFailed) {
		t.Fatalf("simulated refusal: %+v, %v", got, err)
	}
}
