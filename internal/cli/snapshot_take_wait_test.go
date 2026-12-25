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

package cli_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// endCloneTake plays the controller for the first snapshot of pvc-x under
// name: it records flag, and deletes the snapshot when flag is empty.
func endCloneTake(t *testing.T, st store.Store, name, flag string) {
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
			snap, err := st.Snapshots().Get(ctx, "pvc-x", name)
			if err != nil {
				continue
			}

			if flag == "" {
				_ = st.Snapshots().Delete(ctx, "pvc-x", name)

				return
			}

			snap.Flags = []string{flag}
			_ = st.Snapshots().Update(ctx, &snap)

			return
		}
	}()
}

// The CLI clone wrote the target as soon as its snapshot was ordered, so a take
// that was refused left a clone with a blank volume on every node.
func TestResourceDefinitionCloneNeedsATakenSnapshot(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		flag string
		want int
	}{
		"taken":               {apiv1.SnapshotFlagSuccessful, 0},
		"failed":              {apiv1.SnapshotFlagFailedDisconnect, 10},
		"refused and deleted": {"", 10},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			app, _, errBuf := newApp(t, seedSnapshotSource)
			app.SnapshotTakeWait = 10 * time.Second

			backend := appStore(t, app)
			endCloneTake(t, backend, "clone-pvc-clone", tc.flag)

			if got := app.Run(t.Context(), []string{"rd", "clone", "pvc-x", "pvc-clone"}); got != tc.want {
				t.Fatalf("clone exit = %d, want %d (stderr: %s)", got, tc.want, errBuf.String())
			}

			if tc.want == 0 {
				return
			}

			const notTaken = "the snapshot was not taken"

			if !strings.Contains(errBuf.String(), notTaken) {
				t.Errorf("stderr = %q, want it to say %q", errBuf.String(), notTaken)
			}

			_, err := backend.ResourceDefinitions().Get(t.Context(), "pvc-clone")
			if !errors.Is(err, store.ErrNotFound) {
				t.Errorf("clone target after the refusal: err = %v, want not found", err)
			}

			// The way is clear for the next attempt.
			_, err = backend.Snapshots().Get(t.Context(), "pvc-x", "clone-pvc-clone")
			if !errors.Is(err, store.ErrNotFound) {
				t.Errorf("snapshot after the refusal: err = %v, want not found", err)
			}
		})
	}
}

func seedCLICloneSnapshot(t *testing.T, st store.Store, owner, flag string, age time.Duration) {
	t.Helper()

	err := st.Snapshots().Create(t.Context(), &apiv1.Snapshot{
		Name: "clone-pvc-clone", ResourceName: "pvc-x", Nodes: []string{"node-1", "node-2"},
		Flags:             []string{flag},
		Props:             map[string]string{store.CloneSnapshotOwnerProp: owner},
		VolumeDefinitions: []apiv1.SnapshotVolumeDef{{VolumeNumber: 0, SizeKib: 1 << 20}},
		Snapshots:         []apiv1.SnapshotPerNode{{NodeName: "node-1", CreateTimestamp: time.Now().Add(-age).UnixMilli()}},
	})
	if err != nil {
		t.Fatalf("seed the clone snapshot: %v", err)
	}
}

// What a clone does with the snapshot it finds under its name, and what it
// tells the operator to do about one it cannot use.
func TestResourceDefinitionCloneOverALeftoverSnapshot(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		owner, flag string
		age         time.Duration
		want        int
		says        string
		kept        bool
	}{
		"just taken":      {"pvc-clone", apiv1.SnapshotFlagSuccessful, time.Minute, 0, "", true},
		"given up":        {"pvc-clone", apiv1.SnapshotFlagSuccessful, 24 * time.Hour, 10, "clone again", false},
		"operator's, bad": {"", apiv1.SnapshotFlagFailedDisconnect, 0, 10, "delete the snapshot clone-pvc-clone", true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			app, _, errBuf := newApp(t, seedSnapshotSource)
			app.SnapshotTakeWait = 10 * time.Second

			backend := appStore(t, app)
			seedCLICloneSnapshot(t, backend, tc.owner, tc.flag, tc.age)

			if got := app.Run(t.Context(), []string{"rd", "clone", "pvc-x", "pvc-clone"}); got != tc.want {
				t.Fatalf("clone exit = %d, want %d (stderr: %s)", got, tc.want, errBuf.String())
			}

			if !strings.Contains(errBuf.String(), tc.says) {
				t.Errorf("stderr = %q, want it to say %q", errBuf.String(), tc.says)
			}

			_, err := backend.Snapshots().Get(t.Context(), "pvc-x", "clone-pvc-clone")
			if kept := err == nil; kept != tc.kept {
				t.Errorf("snapshot kept = %v (err %v), want %v", kept, err, tc.kept)
			}
		})
	}
}

// Ordering the snapshot suspends I/O on the source.
func TestResourceDefinitionCloneOrdersNoSnapshotOverAResync(t *testing.T) {
	t.Parallel()

	app, _, errBuf := newApp(t, seedSnapshotSource)
	backend := appStore(t, app)

	res, err := backend.Resources().Get(t.Context(), "pvc-x", "node-2")
	if err != nil {
		t.Fatalf("read the replica: %v", err)
	}

	res.Volumes = []apiv1.Volume{{State: apiv1.VolumeState{DiskState: "Inconsistent"}}}

	err = backend.Resources().Update(t.Context(), &res)
	if err != nil {
		t.Fatalf("set the disk state: %v", err)
	}

	if got := app.Run(t.Context(), []string{"rd", "clone", "pvc-x", "pvc-clone"}); got != 10 {
		t.Fatalf("clone exit = %d, want 10", got)
	}

	if !strings.Contains(errBuf.String(), "node-2 is Inconsistent") {
		t.Errorf("stderr = %q, want it to name the replica", errBuf.String())
	}

	_, err = backend.Snapshots().Get(t.Context(), "pvc-x", "clone-pvc-clone")
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("clone snapshot: err = %v, want none ordered", err)
	}
}

// A volume restored from an abandoned clone snapshot can be in use, so the
// refusal must not send the operator to delete it.
func TestResourceDefinitionCloneOverAnAbandonedSnapshotInUse(t *testing.T) {
	t.Parallel()

	app, _, errBuf := newApp(t, seedSnapshotSource)
	backend := appStore(t, app)
	seedCLICloneSnapshot(t, backend, "pvc-clone", apiv1.SnapshotFlagSuccessful, 24*time.Hour)

	err := backend.ResourceDefinitions().Create(t.Context(), &apiv1.ResourceDefinition{
		Name: "other", Props: map[string]string{store.RestoreFromSnapshotProp: "pvc-x:clone-pvc-clone"},
	})
	if err != nil {
		t.Fatalf("seed the restored volume: %v", err)
	}

	if got := app.Run(t.Context(), []string{"rd", "clone", "pvc-x", "pvc-clone"}); got != 10 {
		t.Fatalf("clone exit = %d, want 10", got)
	}

	if out := errBuf.String(); !strings.Contains(out, "clone under a different name") || strings.Contains(out, "delete") {
		t.Errorf("stderr = %q, want it to advise another name and no delete", out)
	}
}
