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
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// takeEnding is how the stand-in controller ends the take of one snapshot.
type takeEnding int

const (
	endSuccessful takeEnding = iota
	// endRefused records the refusal over a non-UpToDate replica and then
	// deletes the snapshot, as the controller does.
	endRefused
	// endDeleted deletes the snapshot with no record, which is what a wait
	// sees of a refusal the controller followed up between two polls.
	endDeleted
	// endFailed records a failure and keeps the snapshot.
	endFailed
)

// playController ends the take of each snapshot of rdName that shows up, the
// first with the first ending and so on; the last ending repeats.
func playController(t *testing.T, st store.Store, rdName string, endings ...takeEnding) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	t.Cleanup(func() {
		cancel()
		<-done
	})

	go func() {
		defer close(done)

		for ; ctx.Err() == nil; time.Sleep(10 * time.Millisecond) {
			snaps, err := st.Snapshots().ListByDefinition(ctx, rdName)
			if err != nil {
				continue
			}

			for i := range snaps {
				if len(snaps[i].Flags) > 0 {
					continue
				}

				endTake(ctx, st, &snaps[i], endings[0])

				if len(endings) > 1 {
					endings = endings[1:]
				}
			}
		}
	}()
}

func endTake(ctx context.Context, st store.Store, snap *apiv1.Snapshot, ending takeEnding) {
	switch ending {
	case endDeleted:
		_ = st.Snapshots().Delete(ctx, snap.ResourceName, snap.Name)

		return
	case endSuccessful:
		snap.Flags = []string{apiv1.SnapshotFlagSuccessful}
	case endRefused:
		snap.Flags = []string{blockstoriov1alpha1.SnapshotStatusFlagFailed}
		snap.AbortReason = "snapshot aborted: replica on node 'node-a" +
			blockstoriov1alpha1.SnapshotAbortNotUpToDateMark + "resume of I/O requested"
	case endFailed:
		snap.Flags = []string{blockstoriov1alpha1.SnapshotStatusFlagFailedDisconnect}
		snap.AbortReason = "snapshot aborted: suspend/take exceeded the deadline"
	}

	_ = st.Snapshots().Update(ctx, snap)

	if ending == endRefused {
		time.Sleep(takeDelay)

		_ = st.Snapshots().Delete(ctx, snap.ResourceName, snap.Name)
	}
}

func startCloneTakeServer(t *testing.T, st store.Store, wait time.Duration) string {
	t.Helper()

	seedDeployedCloneSource(t, st, "src")
	seedDefaultGroup(t, st)

	base, stop := startServerCustom(t, &Server{
		Addr:             pickFreeAddr(t),
		Store:            st,
		Client:           newFakeRESTClient(t),
		Namespace:        testRESTNamespace,
		SnapshotTakeWait: wait,
	})
	t.Cleanup(stop)

	return base
}

func mustNotExist(t *testing.T, st store.Store, rdName string) {
	t.Helper()

	_, err := st.ResourceDefinitions().Get(t.Context(), rdName)
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("definition %s after the refusal: err = %v, want not found", rdName, err)
	}

	replicas, err := st.Resources().ListByDefinition(t.Context(), rdName)
	if err != nil || len(replicas) != 0 {
		t.Errorf("replicas of %s after the refusal = %d (err %v), want none", rdName, len(replicas), err)
	}
}

// A clone whose internal snapshot is refused, over a source replica that is not
// UpToDate, used to answer 201 before the take ended. The clone then had
// nothing to restore from: every replica came up blank and Inconsistent, and
// the status poll told linstor-csi COMPLETE.
func TestRDCloneIsRefusedWhenItsSnapshotIsNotTaken(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		ending  takeEnding
		retCode int64
	}{
		"refused on a replica that is not UpToDate": {endRefused, apiCallRcFailSnapshotNotUpToDate},
		"deleted": {endDeleted, 0},
		"failed":  {endFailed, 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			st := store.NewInMemory()
			base := startCloneTakeServer(t, st, postDeadline)
			playController(t, st, "src", tc.ending, endSuccessful)

			resp := postClone(t, base, "src", map[string]any{"name": "dst", "use_zfs_clone": true})
			defer func() { _ = resp.Body.Close() }()

			if resp.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("clone over a take that did not succeed = %d, want 503", resp.StatusCode)
			}

			var refusal cloneStartedResponse
			if err := json.NewDecoder(resp.Body).Decode(&refusal); err != nil || refusal.Messages == nil {
				t.Fatalf("decode the refusal: %v", err)
			}

			if code := (*refusal.Messages)[0].RetCode; code != apiCallRcError|tc.retCode {
				t.Errorf("ret_code = %#x, want an error carrying %d", code, tc.retCode)
			}

			mustNotExist(t, st, "dst")

			// linstor-csi issues the clone again only on a 404 here.
			statusURL := base + "/v1/resource-definitions/src/clone/dst"
			if code, _ := cloneStatusOnce(t, statusURL); code != http.StatusNotFound {
				t.Errorf("clone status after the refusal = %d, want 404", code)
			}

			if code := cloneOnce(t, base, "src", "dst", nil); code != http.StatusCreated {
				t.Fatalf("retry with the source UpToDate = %d, want 201", code)
			}

			if code, status := cloneStatusOnce(t, statusURL); code != http.StatusOK || status != "COMPLETE" {
				t.Errorf("clone status after the retry = %d %q, want 200 COMPLETE", code, status)
			}
		})
	}
}

// A take still open when the wait ends is neither a success nor a failure: the
// snapshot is kept, and the retry goes on from it.
func TestRDCloneWaitsForAnOpenTakeAcrossRetries(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	base := startCloneTakeServer(t, st, 300*time.Millisecond)

	if code := cloneOnce(t, base, "src", "dst", nil); code != http.StatusServiceUnavailable {
		t.Fatalf("clone over an open take = %d, want 503", code)
	}

	mustNotExist(t, st, "dst")

	first, err := st.Snapshots().Get(t.Context(), "src", "clone-dst")
	if err != nil {
		t.Fatalf("the open snapshot was not kept: %v", err)
	}

	playController(t, st, "src", endSuccessful)

	deadline := time.Now().Add(postDeadline)
	for cloneOnce(t, base, "src", "dst", nil) != http.StatusCreated {
		if time.Now().After(deadline) {
			t.Fatal("the retry never finished the clone")
		}
	}

	second, err := st.Snapshots().Get(t.Context(), "src", "clone-dst")
	if err != nil || second.UUID != first.UUID {
		t.Errorf("the retry took another snapshot: %q, then %q (err %v)", first.UUID, second.UUID, err)
	}
}

// A failed snapshot under the clone's name that the clone path did not take is
// an operator's, and is not the clone's to delete.
func TestRDCloneKeepsAFailedSnapshotItDidNotTake(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	base := startCloneTakeServer(t, st, postDeadline)

	err := st.Snapshots().Create(t.Context(), &apiv1.Snapshot{
		Name: "clone-dst", ResourceName: "src", Nodes: []string{"node-a"},
		Flags:             []string{apiv1.SnapshotFlagFailedDisconnect},
		VolumeDefinitions: []apiv1.SnapshotVolumeDef{{VolumeNumber: 0, SizeKib: 64 * 1024}},
	})
	if err != nil {
		t.Fatalf("seed the snapshot: %v", err)
	}

	if code := cloneOnce(t, base, "src", "dst", nil); code != http.StatusConflict {
		t.Errorf("clone over somebody else's failed snapshot = %d, want 409", code)
	}

	mustNotExist(t, st, "dst")

	if _, err = st.Snapshots().Get(t.Context(), "src", "clone-dst"); err != nil {
		t.Errorf("the operator's snapshot: %v, want it kept", err)
	}
}

// The restore door reads the same kind of snapshot and came up just as blank.
func TestSnapshotRestoreNeedsATakenSnapshot(t *testing.T) {
	t.Parallel()

	for flag, want := range map[string]int{
		apiv1.SnapshotFlagSuccessful:       http.StatusCreated,
		apiv1.SnapshotFlagFailedDisconnect: http.StatusConflict,
		"":                                 http.StatusServiceUnavailable,
	} {
		t.Run("flag "+flag, func(t *testing.T) {
			t.Parallel()

			st := store.NewInMemory()
			base := startCloneTakeServer(t, st, 300*time.Millisecond)

			snap := &apiv1.Snapshot{
				Name: "snap", ResourceName: "src", Nodes: []string{"node-a"},
				VolumeDefinitions: []apiv1.SnapshotVolumeDef{{VolumeNumber: 0, SizeKib: 64 * 1024}},
			}
			if flag != "" {
				snap.Flags = []string{flag}
			}

			if err := st.Snapshots().Create(t.Context(), snap); err != nil {
				t.Fatalf("seed the snapshot: %v", err)
			}

			resp, err := http.Post(base+"/v1/resource-definitions/src/snapshot-restore-resource/snap", //nolint:noctx // test
				"application/json", strings.NewReader(`{"to_resource":"dst"}`))
			if err != nil {
				t.Fatalf("restore: %v", err)
			}
			defer func() { _ = resp.Body.Close() }()

			if resp.StatusCode != want {
				t.Fatalf("restore from a snapshot flagged %q = %d, want %d", flag, resp.StatusCode, want)
			}

			if want != http.StatusCreated {
				mustNotExist(t, st, "dst")
			}
		})
	}
}

func seedCloneSnapshot(t *testing.T, st store.Store, owner, flag string, age time.Duration) {
	t.Helper()

	err := st.Snapshots().Create(t.Context(), &apiv1.Snapshot{
		Name: "clone-dst", ResourceName: "src", Nodes: []string{"node-a"},
		Flags:             []string{flag},
		Props:             map[string]string{store.CloneSnapshotOwnerProp: owner},
		VolumeDefinitions: []apiv1.SnapshotVolumeDef{{VolumeNumber: 0, SizeKib: 64 * 1024}},
		Snapshots:         []apiv1.SnapshotPerNode{{NodeName: "node-a", CreateTimestamp: time.Now().Add(-age).UnixMilli()}},
	})
	if err != nil {
		t.Fatalf("seed the snapshot: %v", err)
	}
}

// A caller that gives up waiting leaves the snapshot, and it is taken all the
// same. The provisioner's retry has to go on from it; a clone issued under the
// same name long after used to come out with the source's old data.
func TestRDCloneRetakesASnapshotGivenUpLongAgo(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		age  time.Duration
		want int
	}{
		"the retry of a timed out request": {7 * time.Minute, http.StatusCreated},
		"a new clone the next day":         {24 * time.Hour, http.StatusServiceUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			st := store.NewInMemory()
			base := startCloneTakeServer(t, st, postDeadline)
			seedCloneSnapshot(t, st, "dst", apiv1.SnapshotFlagSuccessful, tc.age)

			if code := cloneOnce(t, base, "src", "dst", nil); code != tc.want {
				t.Fatalf("clone over a snapshot %s old = %d, want %d", tc.age, code, tc.want)
			}

			if tc.want == http.StatusCreated {
				return
			}

			mustNotExist(t, st, "dst")

			_, err := st.Snapshots().Get(t.Context(), "src", "clone-dst")
			if !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("the abandoned snapshot: err = %v, want not found", err)
			}

			playController(t, st, "src", endSuccessful)

			if code := cloneOnce(t, base, "src", "dst", nil); code != http.StatusCreated {
				t.Errorf("clone again = %d, want 201", code)
			}
		})
	}
}

// Ordering the snapshot suspends I/O on the source, and linstor-csi retries for
// as long as a resync lasts.
func TestRDCloneOrdersNoSnapshotOverAResync(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	base := startCloneTakeServer(t, st, postDeadline)
	setSourceDisk(t, st, "SyncTarget")

	if code := cloneOnce(t, base, "src", "dst", nil); code != http.StatusServiceUnavailable {
		t.Fatalf("clone over a SyncTarget replica = %d, want 503", code)
	}

	mustNotExist(t, st, "dst")

	snaps, err := st.Snapshots().ListByDefinition(t.Context(), "src")
	if err != nil || len(snaps) != 0 {
		t.Fatalf("snapshots of the source = %d (err %v), want none", len(snaps), err)
	}

	setSourceDisk(t, st, "UpToDate")
	playController(t, st, "src", endSuccessful)

	if code := cloneOnce(t, base, "src", "dst", nil); code != http.StatusCreated {
		t.Errorf("clone once the resync is over = %d, want 201", code)
	}
}

func setSourceDisk(t *testing.T, st store.Store, state string) {
	t.Helper()

	res, err := st.Resources().Get(t.Context(), "src", "node-a")
	if err != nil {
		t.Fatalf("read the source replica: %v", err)
	}

	res.Volumes = []apiv1.Volume{{VolumeNumber: 0, State: apiv1.VolumeState{DiskState: state}}}

	err = st.Resources().Update(t.Context(), &res)
	if err != nil {
		t.Fatalf("set the disk state: %v", err)
	}
}

// Deleting the snapshot is refused while a leftover of the clone is restored
// from it, so the refusal must not advise that.
func TestRDCloneOverAFailedSnapshotInUseNamesTheWayOut(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	base := startCloneTakeServer(t, st, postDeadline)
	seedCloneSnapshot(t, st, "dst", apiv1.SnapshotFlagFailedDisconnect, time.Minute)

	err := st.ResourceDefinitions().Create(t.Context(), &apiv1.ResourceDefinition{
		Name: "dst", Props: map[string]string{store.RestoreFromSnapshotProp: "src:clone-dst"},
	})
	if err != nil {
		t.Fatalf("seed the leftover: %v", err)
	}

	resp := postClone(t, base, "src", map[string]any{"name": "dst"})
	defer func() { _ = resp.Body.Close() }()

	var refusal cloneStartedResponse
	if err := json.NewDecoder(resp.Body).Decode(&refusal); err != nil || refusal.Messages == nil {
		t.Fatalf("decode the refusal: %v", err)
	}

	got := (*refusal.Messages)[0]
	if resp.StatusCode != http.StatusConflict || got.Correc != correcDeleteRestoredFirst ||
		!strings.Contains(got.Details, "dst was restored from") {
		t.Errorf("refusal = %d %+v, want 409 naming dst as what to delete", resp.StatusCode, got)
	}
}

// A volume an operator restored from an abandoned clone snapshot can be in use.
// The refusal keeps the snapshot and must not send anyone to delete the volume.
func TestRDCloneOverAnAbandonedSnapshotInUseAdvisesAnotherName(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	base := startCloneTakeServer(t, st, postDeadline)
	seedCloneSnapshot(t, st, "dst", apiv1.SnapshotFlagSuccessful, 24*time.Hour)

	err := st.ResourceDefinitions().Create(t.Context(), &apiv1.ResourceDefinition{
		Name: "other", Props: map[string]string{store.RestoreFromSnapshotProp: "src:clone-dst"},
	})
	if err != nil {
		t.Fatalf("seed the restored volume: %v", err)
	}

	resp := postClone(t, base, "src", map[string]any{"name": "dst"})
	defer func() { _ = resp.Body.Close() }()

	var refusal cloneStartedResponse
	if err := json.NewDecoder(resp.Body).Decode(&refusal); err != nil || refusal.Messages == nil {
		t.Fatalf("decode the refusal: %v", err)
	}

	got := (*refusal.Messages)[0]
	if resp.StatusCode != http.StatusConflict || !strings.Contains(got.Correc, "under a different name") ||
		strings.Contains(got.Correc, "delete") {
		t.Errorf("refusal = %d %+v, want 409 advising another name and no delete", resp.StatusCode, got)
	}

	if _, err := st.Snapshots().Get(t.Context(), "src", "clone-dst"); err != nil {
		t.Errorf("the snapshot in use: %v, want it kept", err)
	}
}

// Only a snapshot tagged as this clone's own is dropped for its age: one an
// operator made, or one tagged for another clone, is not the clone's to delete.
func TestRDCloneKeepsAnOldSnapshotItDidNotTake(t *testing.T) {
	t.Parallel()

	for _, owner := range []string{"", "another"} {
		t.Run("owner "+owner, func(t *testing.T) {
			t.Parallel()

			st := store.NewInMemory()
			base := startCloneTakeServer(t, st, postDeadline)
			seedCloneSnapshot(t, st, owner, apiv1.SnapshotFlagSuccessful, 24*time.Hour)

			if code := cloneOnce(t, base, "src", "dst", nil); code != http.StatusCreated {
				t.Errorf("clone = %d, want 201", code)
			}

			if _, err := st.Snapshots().Get(t.Context(), "src", "clone-dst"); err != nil {
				t.Errorf("the snapshot: %v, want it kept", err)
			}
		})
	}
}
