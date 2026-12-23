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
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"

	"github.com/cozystack/blockstor/internal/cli"
)

// restCall is one request a recordingREST took.
type restCall struct {
	method, path string
	body         map[string]any
}

// recordingREST answers every request with status and answer, and keeps
// what it was sent.
type recordingREST struct {
	status int
	answer string
	calls  []restCall
}

func (f *recordingREST) Do(_ context.Context, method, path string, body []byte) (int, []byte, error) {
	call := restCall{method: method, path: path}
	if body != nil {
		_ = json.Unmarshal(body, &call.body)
	}

	f.calls = append(f.calls, call)

	return f.status, []byte(f.answer), nil
}

func (f *recordingREST) Close() error { return nil }

// seedQcow2Definition adds the SHARED_LVM_QCOW2 pool "q" of space q-a on
// n1 and n2, the definition pvc-q with one volume and a replica on n1 in
// it, and the shared snapshot pvc-q/s0 of space q-a.
func seedQcow2Definition(ctx context.Context, backend store.Store) {
	for _, n := range []string{"n1", "n2"} {
		_ = backend.StoragePools().Create(ctx, &apiv1.StoragePool{
			StoragePoolName: "q", NodeName: n, ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2,
			SharedSpaceID: "q-a", FreeCapacity: 1 << 30, TotalCapacity: 1 << 30,
		})
	}

	_ = backend.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{
		Name: "pvc-q", LayerStack: []string{apiv1.LayerKindStorage},
	})
	_ = backend.VolumeDefinitions().Create(ctx, "pvc-q", &apiv1.VolumeDefinition{VolumeNumber: 0, SizeKib: 1 << 20})
	_ = backend.Resources().Create(ctx, &apiv1.Resource{
		Name: "pvc-q", NodeName: "n1", Props: map[string]string{apiv1.KeyStorPoolName: "q"},
	})
	_ = backend.Snapshots().Create(ctx, &apiv1.Snapshot{
		ResourceName: "pvc-q", Name: "s0", SharedSpaceID: "q-a",
		VolumeDefinitions: []apiv1.SnapshotVolumeDef{{VolumeNumber: 0, SizeKib: 1 << 20}},
		SharedLayers:      []apiv1.SnapshotSharedLayer{{VolumeNumber: 0, Layer: "layer-0"}},
	})
}

func newRESTApp(t *testing.T, fake *recordingREST) (*cli.App, store.Store, *bytes.Buffer, *bytes.Buffer) {
	t.Helper()

	app, out, errBuf := newApp(t, func(ctx context.Context, backend store.Store) {
		seedSharedCluster(ctx, backend)
		seedQcow2Definition(ctx, backend)
	})
	app.RESTFor = func(context.Context, cli.RESTTarget) (cli.RESTCaller, error) { return fake, nil }

	return app, appStore(t, app), out, errBuf
}

// snapshotKeys lists the snapshots in the store as rd/name.
func snapshotKeys(t *testing.T, backend store.Store) []string {
	t.Helper()

	snaps, err := backend.Snapshots().List(t.Context())
	if err != nil {
		t.Fatalf("list snapshots: %v", err)
	}

	keys := make([]string, 0, len(snaps))
	for i := range snaps {
		keys = append(keys, snaps[i].ResourceName+"/"+snaps[i].Name)
	}

	return keys
}

// controllerStandIn stands in for the shared snapshot and restore
// controllers over the in-memory store, so the native verbs, which write
// objects and wait for what the controllers report, can be run without a
// manager: a shared snapshot with no outcome is taken, or failed with
// refuse as its reason, and a definition whose volume definitions declare
// a restore is reported restored, or refused with refuseRestore.
type controllerStandIn struct {
	refuse        string
	abortCode     string
	refuseRestore string
}

func (c controllerStandIn) run(t *testing.T, backend store.Store) {
	t.Helper()

	mem, ok := backend.(*store.InMemory)
	if !ok {
		t.Fatalf("store %T", backend)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)

		for ctx.Err() == nil {
			c.pass(ctx, mem)

			select {
			case <-ctx.Done():
			case <-time.After(10 * time.Millisecond):
			}
		}
	}()

	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func (c controllerStandIn) pass(ctx context.Context, mem *store.InMemory) {
	snaps, _ := mem.Snapshots().List(ctx)

	for i := range snaps {
		snap := &snaps[i]
		if snap.SharedSpaceID == "" || len(snap.Flags) > 0 {
			continue
		}

		if c.refuse != "" {
			snap.Flags = append(snap.Flags, apiv1.SnapshotFlagFailedDeployment)
			snap.AbortReason, snap.AbortCode = c.refuse, crdv1alpha1.SnapshotReasonInUse
			if c.abortCode != "" {
				snap.AbortCode = c.abortCode
			}
		} else {
			snap.Flags = append(snap.Flags, apiv1.SnapshotFlagSuccessful)
		}

		_ = mem.Snapshots().Update(ctx, snap)
	}

	rds, _ := mem.ResourceDefinitions().List(ctx)

	for i := range rds {
		vds, _ := mem.VolumeDefinitions().List(ctx, rds[i].Name)
		if !slices.ContainsFunc(vds, func(vd apiv1.VolumeDefinition) bool {
			return vd.Props[store.RestoreFromSnapshotProp] != ""
		}) {
			continue
		}

		state := store.SharedRestoreState{Status: "True", Reason: crdv1alpha1.SharedRestoreReasonRestored}
		if c.refuseRestore != "" {
			state = store.SharedRestoreState{
				Status: "False", Reason: crdv1alpha1.SharedRestoreReasonRefused, Message: c.refuseRestore,
			}
		}

		mem.SetSharedRestore(rds[i].Name, state)
	}
}

// noRESTApp is newRESTApp with the controllers' stand-in running, and a
// REST door that fails the test if it is called.
func noRESTApp(t *testing.T, standIn controllerStandIn) (*cli.App, store.Store, *bytes.Buffer, *recordingREST) {
	t.Helper()

	fake := &recordingREST{status: http.StatusInternalServerError, answer: `[]`}
	app, backend, _, errBuf := newRESTApp(t, fake)
	standIn.run(t, backend)

	return app, backend, errBuf, fake
}

// The native verbs write a snapshot of a definition in a qcow2 shared
// pool as a Snapshot object, like any other, with the definition's shared
// space and no nodes; the controllers take it (S47). They make no REST
// call: the CRDs are the whole API.
func TestSharedQcow2SnapshotVerbsWriteObjects(t *testing.T) {
	t.Parallel()

	t.Run("snapshot create", func(t *testing.T) {
		t.Parallel()

		app, backend, errBuf, fake := noRESTApp(t, controllerStandIn{})

		if got := app.Run(t.Context(), []string{"snapshot", "create", "pvc-q", "s1"}); got != 0 {
			t.Fatalf("exit %d: %s", got, errBuf.String())
		}

		snap := sharedSnapshotIn(t, backend, "pvc-q", "s1", fake)
		if len(snap.VolumeDefinitions) != 1 || strings.Contains(errBuf.String(), "node list was ignored") {
			t.Fatalf("snapshot %+v, stderr %q", snap, errBuf.String())
		}
	})

	t.Run("snapshot create with nodes", func(t *testing.T) {
		t.Parallel()

		app, backend, errBuf, fake := noRESTApp(t, controllerStandIn{})

		if got := app.Run(t.Context(), []string{"snapshot", "create", "n1", "pvc-q", "s1"}); got != 0 {
			t.Fatalf("exit %d: %s", got, errBuf.String())
		}

		sharedSnapshotIn(t, backend, "pvc-q", "s1", fake)

		if !strings.Contains(errBuf.String(), "the node list was ignored") {
			t.Fatalf("no note on the ignored nodes: %q", errBuf.String())
		}
	})

	t.Run("snapshot create-multiple beside another pool", func(t *testing.T) {
		t.Parallel()

		app, backend, errBuf, fake := noRESTApp(t, controllerStandIn{})

		if got := app.Run(t.Context(), []string{"snapshot", "create-multiple", "pvc-q:s1", "pvc-l:s2"}); got != 0 {
			t.Fatalf("exit %d: %s", got, errBuf.String())
		}

		shared := sharedSnapshotIn(t, backend, "pvc-q", "s1", fake)
		if shared.Annotations[crdv1alpha1.SnapshotAnnotationSharedBatch] != "" {
			t.Fatalf("a lone shared entry recorded a batch: %v", shared.Annotations)
		}

		local, err := backend.Snapshots().Get(t.Context(), "pvc-l", "s2")
		if err != nil || local.GroupID == "" || local.GroupSize != 1 || local.SharedSpaceID != "" {
			t.Fatalf("local entry %+v: %v", local, err)
		}
	})

	t.Run("snapshot create-multiple of two shared definitions", func(t *testing.T) {
		t.Parallel()

		app, backend, errBuf, fake := noRESTApp(t, controllerStandIn{})
		seedSecondQcow2Definition(t, backend)

		if got := app.Run(t.Context(), []string{"snapshot", "create-multiple", "pvc-q:s1", "pvc-q2:s1"}); got != 0 {
			t.Fatalf("exit %d: %s", got, errBuf.String())
		}

		first := sharedSnapshotIn(t, backend, "pvc-q", "s1", fake)
		second := sharedSnapshotIn(t, backend, "pvc-q2", "s1", fake)

		batch := first.Annotations[crdv1alpha1.SnapshotAnnotationSharedBatch]
		if !strings.HasSuffix(batch, ":2") || second.Annotations[crdv1alpha1.SnapshotAnnotationSharedBatch] != batch {
			t.Fatalf("batch %q and %q", batch, second.Annotations[crdv1alpha1.SnapshotAnnotationSharedBatch])
		}
	})
}

// sharedSnapshotIn returns the snapshot rd/name, failing unless it is a
// shared snapshot of space q-a with no nodes and no group of the
// per-node path, written with no REST call.
func sharedSnapshotIn(t *testing.T, backend store.Store, rd, name string, fake *recordingREST) apiv1.Snapshot {
	t.Helper()

	snap, err := backend.Snapshots().Get(t.Context(), rd, name)
	if err != nil {
		t.Fatalf("snapshot %s/%s: %v", rd, name, err)
	}

	if snap.SharedSpaceID != "q-a" || len(snap.Nodes) != 0 || snap.GroupID != "" || snap.GroupSize != 0 {
		t.Fatalf("snapshot %s/%s %+v", rd, name, snap)
	}

	if len(fake.calls) != 0 {
		t.Fatalf("REST calls %+v", fake.calls)
	}

	return snap
}

// seedSecondQcow2Definition adds pvc-q2, a second definition in pool q.
func seedSecondQcow2Definition(t *testing.T, backend store.Store) {
	t.Helper()

	ctx := t.Context()

	err := backend.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{
		Name: "pvc-q2", LayerStack: []string{apiv1.LayerKindStorage},
	})
	if err == nil {
		err = backend.VolumeDefinitions().Create(ctx, "pvc-q2", &apiv1.VolumeDefinition{VolumeNumber: 0, SizeKib: 1 << 20})
	}

	if err == nil {
		err = backend.Resources().Create(ctx, &apiv1.Resource{
			Name: "pvc-q2", NodeName: "n2", Props: map[string]string{apiv1.KeyStorPoolName: "q"},
		})
	}

	if err != nil {
		t.Fatal(err)
	}
}

// A restore or clone from a shared snapshot declares the restore of its
// shared volumes on the volume definitions it writes (S47), waits for the
// controller to report them restored, and places the replicas in the
// snapshot's space, with no REST call.
func TestSharedQcow2RestoresDeclareTheirVolumes(t *testing.T) {
	t.Parallel()

	t.Run("snapshot resource restore", func(t *testing.T) {
		t.Parallel()

		app, backend, errBuf, fake := noRESTApp(t, controllerStandIn{})

		argv := []string{
			"snapshot", "resource", "restore", "-n", "n2",
			"--from-resource", "pvc-q", "--from-snapshot", "s0", "--to-resource", "pvc-r",
		}
		if got := app.Run(t.Context(), argv); got != 0 {
			t.Fatalf("exit %d: %s", got, errBuf.String())
		}

		restoredIn(t, backend, "pvc-r", "pvc-q:s0", []string{"n2"}, fake)
	})

	t.Run("snapshot volume-definition restore", func(t *testing.T) {
		t.Parallel()

		app, backend, errBuf, fake := noRESTApp(t, controllerStandIn{})

		if got := app.Run(t.Context(), []string{"resource-definition", "create", "pvc-r"}); got != 0 {
			t.Fatalf("rd create exit %d: %s", got, errBuf.String())
		}

		argv := []string{
			"snapshot", "volume-definition", "restore",
			"--from-resource", "pvc-q", "--from-snapshot", "s0", "--to-resource", "pvc-r",
		}
		if got := app.Run(t.Context(), argv); got != 0 {
			t.Fatalf("exit %d: %s", got, errBuf.String())
		}

		restoredIn(t, backend, "pvc-r", "pvc-q:s0", nil, fake)
	})

	t.Run("resource-definition clone", func(t *testing.T) {
		t.Parallel()

		app, backend, errBuf, fake := noRESTApp(t, controllerStandIn{})

		if got := app.Run(t.Context(), []string{"resource-definition", "clone", "pvc-q", "pvc-c"}); got != 0 {
			t.Fatalf("exit %d: %s", got, errBuf.String())
		}

		// Placed where the source is, and the internal snapshot deleted:
		// the clone's volumes reference the layer, which outlives it.
		restoredIn(t, backend, "pvc-c", "pvc-q:clone-pvc-c", []string{"n1"}, fake)

		if _, err := backend.Snapshots().Get(t.Context(), "pvc-q", "clone-pvc-c"); err == nil {
			t.Fatal("the internal snapshot of the clone was kept")
		}
	})
}

// restoredIn fails unless rd holds the volume of pvc-q declared restored
// from marker, and replicas on exactly nodes in pool q when nodes is not
// nil, written with no REST call.
func restoredIn(t *testing.T, backend store.Store, rd, marker string, nodes []string, fake *recordingREST) {
	t.Helper()

	vds, err := backend.VolumeDefinitions().List(t.Context(), rd)
	if err != nil || len(vds) != 1 || vds[0].Props[store.RestoreFromSnapshotProp] != marker {
		t.Fatalf("volumes of %s %+v: %v", rd, vds, err)
	}

	if nodes != nil {
		replicas, err := backend.Resources().ListByDefinition(t.Context(), rd)
		if err != nil || len(replicas) != len(nodes) {
			t.Fatalf("replicas of %s %+v: %v", rd, replicas, err)
		}

		for i := range replicas {
			if !slices.Contains(nodes, replicas[i].NodeName) || replicas[i].Props[apiv1.KeyStorPoolName] != "q" {
				t.Fatalf("replica %+v", replicas[i])
			}
		}
	}

	if len(fake.calls) != 0 {
		t.Fatalf("REST calls %+v", fake.calls)
	}
}

// A restore the controller refuses fails the command with its message and
// leaves no definition; a clone whose internal snapshot the controller
// refuses fails with the refusal and leaves neither the snapshot nor a
// definition.
func TestSharedQcow2RefusalsFailTheVerb(t *testing.T) {
	t.Parallel()

	t.Run("restore refused", func(t *testing.T) {
		t.Parallel()

		app, backend, errBuf, _ := noRESTApp(t, controllerStandIn{refuseRestore: "layer layer-0 is gone"})

		argv := []string{
			"snapshot", "resource", "restore",
			"--from-resource", "pvc-q", "--from-snapshot", "s0", "--to-resource", "pvc-r",
		}
		if got := app.Run(t.Context(), argv); got == 0 {
			t.Fatal("a refused restore succeeded")
		}

		if !strings.Contains(errBuf.String(), "layer layer-0 is gone") {
			t.Fatalf("stderr %q", errBuf.String())
		}

		if _, err := backend.ResourceDefinitions().Get(t.Context(), "pvc-r"); err == nil {
			t.Fatal("the refused restore left its definition")
		}
	})

	t.Run("clone refused", func(t *testing.T) {
		t.Parallel()

		app, backend, errBuf, _ := noRESTApp(t, controllerStandIn{refuse: "volume 0 of pvc-q is attached on two nodes"})

		if got := app.Run(t.Context(), []string{"resource-definition", "clone", "pvc-q", "pvc-c"}); got == 0 {
			t.Fatal("a refused clone succeeded")
		}

		if !strings.Contains(errBuf.String(), "attached on two nodes") {
			t.Fatalf("stderr %q", errBuf.String())
		}

		if _, err := backend.Snapshots().Get(t.Context(), "pvc-q", "clone-pvc-c"); err == nil {
			t.Fatal("the refused clone kept its snapshot")
		}

		if _, err := backend.ResourceDefinitions().Get(t.Context(), "pvc-c"); err == nil {
			t.Fatal("the refused clone left its definition")
		}
	})
}

// A restore or clone from a space declared lost is refused before
// anything is written, as the REST door refuses it.
func TestSharedQcow2RestoreFromALostSpaceIsRefused(t *testing.T) {
	t.Parallel()

	for name, argv := range map[string][]string{
		"restore": {
			"snapshot", "resource", "restore",
			"--from-resource", "pvc-q", "--from-snapshot", "s0", "--to-resource", "pvc-r",
		},
		"clone": {"resource-definition", "clone", "pvc-q", "pvc-r"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			app, backend, errBuf, fake := noRESTApp(t, controllerStandIn{})

			mem, _ := backend.(*store.InMemory)

			err := mem.SharedSpaces().Create(t.Context(), &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "q-a"}})
			if err != nil {
				t.Fatal(err)
			}

			err = mem.SharedSpaces().MarkLost(t.Context(), "q-a", &crdv1alpha1.StorageLost{
				At: metav1.NewTime(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)), Pool: "n1/q",
			})
			if err != nil {
				t.Fatal(err)
			}

			if got := app.Run(t.Context(), argv); got == 0 {
				t.Fatal("succeeded")
			}

			if !strings.Contains(errBuf.String(), "StorageLost: shared space q-a was declared lost") || len(fake.calls) != 0 {
				t.Fatalf("stderr %q, REST calls %+v", errBuf.String(), fake.calls)
			}

			if _, err := backend.ResourceDefinitions().Get(t.Context(), "pvc-r"); err == nil {
				t.Fatal("pvc-r was written")
			}
		})
	}
}

// `snapshot create` and `create-multiple` of a qcow2 shared definition
// end as the REST door answers them, once the take ends: a refusal fails
// the command with its message and leaves no snapshot of the request; a
// take that failed after it started fails it with its abort and keeps the
// snapshot, as REST keeps it.
func TestSharedQcow2SnapshotCreateWaitsForItsTake(t *testing.T) {
	t.Parallel()

	const reason = "volume 0 of pvc-q is attached on two nodes"

	t.Run("refused", func(t *testing.T) {
		t.Parallel()

		app, backend, errBuf, _ := noRESTApp(t, controllerStandIn{refuse: reason})

		if got := app.Run(t.Context(), []string{"snapshot", "create", "pvc-q", "s1"}); got == 0 {
			t.Fatal("a refused snapshot succeeded")
		}

		if !strings.Contains(errBuf.String(), "snapshot of resource definition 'pvc-q' refused: "+reason) {
			t.Fatalf("stderr %q", errBuf.String())
		}

		if _, err := backend.Snapshots().Get(t.Context(), "pvc-q", "s1"); err == nil {
			t.Fatal("the refused snapshot was kept")
		}
	})

	t.Run("failed", func(t *testing.T) {
		t.Parallel()

		app, backend, errBuf, _ := noRESTApp(t, controllerStandIn{refuse: "the take timed out", abortCode: crdv1alpha1.SnapshotReasonAborted})

		if got := app.Run(t.Context(), []string{"snapshot", "create", "pvc-q", "s1"}); got == 0 {
			t.Fatal("a failed snapshot succeeded")
		}

		if !strings.Contains(errBuf.String(), "snapshot pvc-q/s1 aborted (FAILED_DEPLOYMENT): the take timed out") {
			t.Fatalf("stderr %q", errBuf.String())
		}

		if _, err := backend.Snapshots().Get(t.Context(), "pvc-q", "s1"); err != nil {
			t.Fatalf("the failed snapshot was not kept: %v", err)
		}
	})

	t.Run("batch refused", func(t *testing.T) {
		t.Parallel()

		app, backend, errBuf, _ := noRESTApp(t, controllerStandIn{refuse: reason})

		if got := app.Run(t.Context(), []string{"snapshot", "create-multiple", "pvc-q:s1", "pvc-l:s2"}); got == 0 {
			t.Fatal("a refused batch succeeded")
		}

		if !strings.Contains(errBuf.String(), "pvc-q/s1: "+reason) {
			t.Fatalf("stderr %q", errBuf.String())
		}

		if keys := snapshotKeys(t, backend); len(keys) != 1 || keys[0] != "pvc-q/s0" {
			t.Fatalf("the refused batch left snapshots: %v", keys)
		}
	})
}

// A raw shared definition is still refused, and a local one still taken
// as before; neither reaches the REST door.
func TestNonQcow2SnapshotsStayOnTheNativeDoor(t *testing.T) {
	t.Parallel()

	t.Run("raw shared", func(t *testing.T) {
		t.Parallel()

		fake := &recordingREST{status: http.StatusCreated, answer: `[]`}
		app, backend, _, errBuf := newRESTApp(t, fake)

		for _, argv := range [][]string{
			{"snapshot", "create", "pvc-s", "s1"},
			{"snapshot", "create-multiple", "pvc-q:s1", "pvc-s:s1"},
			{"resource-definition", "clone", "pvc-s", "pvc-c"},
		} {
			if got := app.Run(t.Context(), argv); got == 0 {
				t.Fatalf("%v succeeded", argv)
			}
		}

		if !strings.Contains(errBuf.String(), "shared pools have no snapshots") || len(fake.calls) != 0 {
			t.Fatalf("stderr %q, REST calls %+v", errBuf.String(), fake.calls)
		}

		if keys := snapshotKeys(t, backend); len(keys) != 1 {
			t.Fatalf("snapshots %v", keys)
		}
	})

	t.Run("local", func(t *testing.T) {
		t.Parallel()

		fake := &recordingREST{status: http.StatusCreated, answer: `[]`}
		app, backend, _, errBuf := newRESTApp(t, fake)

		if got := app.Run(t.Context(), []string{"snapshot", "create", "pvc-l", "s1"}); got != 0 {
			t.Fatalf("exit %d: %s", got, errBuf.String())
		}

		snap, err := backend.Snapshots().Get(t.Context(), "pvc-l", "s1")
		if err != nil || len(fake.calls) != 0 {
			t.Fatalf("snapshot %v, REST calls %+v", err, fake.calls)
		}

		if snap.SharedSpaceID != "" || len(snap.Nodes) != 1 || snap.Nodes[0] != "n1" {
			t.Fatalf("local snapshot %+v", snap)
		}
	})
}

// No snapshot verb calls the REST door, so each says --controllers is
// ignored, the qcow2 one as the local one.
func TestControllersNoteOnTheSnapshotVerbs(t *testing.T) {
	t.Parallel()

	const note = "--controllers is ignored"

	for _, rd := range []string{"pvc-q", "pvc-l"} {
		t.Run(rd, func(t *testing.T) {
			t.Parallel()

			app, _, errBuf, fake := noRESTApp(t, controllerStandIn{})

			argv := []string{"snapshot", "create", rd, "s1", "--controllers", "http://example:3370"}
			if got := app.Run(t.Context(), argv); got != 0 {
				t.Fatalf("exit %d: %s", got, errBuf.String())
			}

			if !strings.Contains(errBuf.String(), note) || len(fake.calls) != 0 {
				t.Fatalf("stderr %q, REST calls %+v", errBuf.String(), fake.calls)
			}
		})
	}
}
