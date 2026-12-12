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
	"strings"
	"testing"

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

// The native verbs that take or restore a snapshot of a definition in a
// qcow2 shared pool send it to the REST door, which alone takes a layer
// on the LUN and restores the shared volumes, and write nothing into the
// store themselves. Written natively, the snapshot of the stand failed at
// once: it named a node and no shared space.
func TestSharedQcow2SnapshotVerbsGoThroughTheRESTDoor(t *testing.T) {
	t.Parallel()

	cases := map[string]struct {
		argv []string
		path string
		body map[string]any
	}{
		"snapshot create": {
			[]string{"snapshot", "create", "pvc-q", "s1"},
			"/v1/resource-definitions/pvc-q/snapshots",
			map[string]any{"name": "s1", "resource_name": "pvc-q"},
		},
		"snapshot create with nodes": {
			[]string{"snapshot", "create", "n1", "pvc-q", "s1"},
			"/v1/resource-definitions/pvc-q/snapshots",
			map[string]any{"name": "s1", "resource_name": "pvc-q", "nodes": []any{"n1"}},
		},
		"snapshot create-multiple": {
			[]string{"snapshot", "create-multiple", "pvc-q:s1", "pvc-l:s2"},
			"/v1/actions/snapshot/multi",
			map[string]any{"snapshots": []any{
				map[string]any{"name": "s1", "resource_name": "pvc-q"},
				map[string]any{"name": "s2", "resource_name": "pvc-l"},
			}},
		},
		"resource-definition clone": {
			[]string{"resource-definition", "clone", "pvc-q", "pvc-c"},
			"/v1/resource-definitions/pvc-q/clone",
			map[string]any{"name": "pvc-c"},
		},
		"snapshot resource restore": {
			[]string{
				"snapshot", "resource", "restore", "-n", "n2",
				"--from-resource", "pvc-q", "--from-snapshot", "s0", "--to-resource", "pvc-r",
			},
			"/v1/resource-definitions/pvc-q/snapshot-restore-resource/s0",
			map[string]any{"to_resource": "pvc-r", "nodes": []any{"n2"}},
		},
		"snapshot volume-definition restore": {
			[]string{
				"snapshot", "volume-definition", "restore",
				"--from-resource", "pvc-q", "--from-snapshot", "s0", "--to-resource", "pvc-r",
			},
			"/v1/resource-definitions/pvc-q/snapshot-restore-volume-definition/s0",
			map[string]any{"to_resource": "pvc-r"},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fake := &recordingREST{status: http.StatusCreated, answer: `[{"ret_code":1,"message":"done by the REST door"}]`}
			app, backend, out, errBuf := newRESTApp(t, fake)

			if got := app.Run(t.Context(), tc.argv); got != 0 {
				t.Fatalf("%v exited %d: %s", tc.argv, got, errBuf.String())
			}

			if len(fake.calls) != 1 || fake.calls[0].method != http.MethodPost || fake.calls[0].path != tc.path {
				t.Fatalf("REST calls %+v, want one POST %s", fake.calls, tc.path)
			}

			gotBody, _ := json.Marshal(fake.calls[0].body)
			wantBody, _ := json.Marshal(tc.body)

			if !bytes.Equal(gotBody, wantBody) {
				t.Fatalf("body %s, want %s", gotBody, wantBody)
			}

			if !strings.Contains(out.String(), "done by the REST door") {
				t.Fatalf("the answer was not printed: %q", out.String())
			}

			if keys := snapshotKeys(t, backend); len(keys) != 1 || keys[0] != "pvc-q/s0" {
				t.Fatalf("the native door wrote snapshots: %v", keys)
			}

			for _, rd := range []string{"pvc-c", "pvc-r"} {
				if _, err := backend.ResourceDefinitions().Get(t.Context(), rd); err == nil {
					t.Fatalf("the native door wrote definition %s", rd)
				}
			}
		})
	}
}

// A refusal of the REST door fails the command with its message.
func TestSharedQcow2SnapshotRefusedByTheRESTDoor(t *testing.T) {
	t.Parallel()

	fake := &recordingREST{
		status: http.StatusConflict,
		answer: `[{"ret_code":-4611686018427386902,"message":"snapshot of resource definition 'pvc-q' refused: attached"}]`,
	}
	app, _, out, errBuf := newRESTApp(t, fake)

	if got := app.Run(t.Context(), []string{"snapshot", "create", "pvc-q", "s1"}); got == 0 {
		t.Fatal("a refusal of the REST door succeeded")
	}

	if !strings.Contains(out.String(), "refused: attached") || !strings.Contains(errBuf.String(), "refused by the apiserver") {
		t.Fatalf("stdout %q stderr %q", out.String(), errBuf.String())
	}
}

// A raw shared definition is still refused, and a local one still taken
// by the native door; neither reaches the REST door.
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

// --controllers is used by a snapshot verb that went to the REST door,
// so no note says it was ignored; a snapshot written natively still
// says so.
func TestControllersNoteFollowsTheDoorTaken(t *testing.T) {
	t.Parallel()

	const note = "--controllers is ignored"

	cases := map[string]struct {
		argv     []string
		wantNote bool
	}{
		"qcow2 snapshot through REST": {
			[]string{"snapshot", "create", "pvc-q", "s1", "--controllers", "http://example:3370"}, false,
		},
		"local snapshot written natively": {
			[]string{"snapshot", "create", "pvc-l", "s1", "--controllers", "http://example:3370"}, true,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fake := &recordingREST{status: http.StatusCreated, answer: `[{"ret_code":1,"message":"done"}]`}
			app, _, _, errBuf := newRESTApp(t, fake)

			_ = app.Run(t.Context(), tc.argv)

			if got := strings.Contains(errBuf.String(), note); got != tc.wantNote {
				t.Fatalf("note printed = %v, want %v: %q", got, tc.wantNote, errBuf.String())
			}
		})
	}
}
