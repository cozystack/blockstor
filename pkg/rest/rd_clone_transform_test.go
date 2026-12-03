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
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"sync"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/clonetransform"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/store/k8s"
)

// pushRecorder is a CloneTransformKeyPusher that records what it was given.
type pushRecorder struct {
	mu     sync.Mutex
	pushes []recordedPush
}

type recordedPush struct {
	node, target, job string
	keys              clonetransform.Keys
}

func (p *pushRecorder) PushCloneTransformKeys(_ context.Context, node, target, job string, keys clonetransform.Keys) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.pushes = append(p.pushes, recordedPush{node, target, job, clonetransform.Keys{
		Source: bytes.Clone(keys.Source), Target: bytes.Clone(keys.Target),
	}})

	return nil
}

func (p *pushRecorder) all() []recordedPush {
	p.mu.Lock()
	defer p.mu.Unlock()

	return append([]recordedPush(nil), p.pushes...)
}

var (
	transformSourceKey = []byte("source-slot-key-0123456789abcdef")
	transformTargetKey = []byte("target-slot-key-fedcba9876543210")
)

type transformRESTRig struct {
	base   string
	st     store.Store
	cli    client.Client
	pusher *pushRecorder
}

func newTransformRESTRig(t *testing.T, authenticated, withPusher bool) *transformRESTRig {
	t.Helper()

	rig := &transformRESTRig{st: store.NewInMemory(), cli: newFakeRESTClient(t), pusher: &pushRecorder{}}

	srv := &Server{
		Addr: pickFreeAddr(t), Store: rig.st, Client: rig.cli, Namespace: testRESTNamespace,
		TransformAuthenticated: func(*http.Request) bool { return authenticated },
	}

	if withPusher {
		srv.CloneTransformKeys = rig.pusher
	}

	base, stop := startServerCustom(t, srv)
	t.Cleanup(stop)

	rig.base = base

	seedDeployedCloneSource(t, rig.st, "pvc-src")

	return rig
}

func (r *transformRESTRig) clone(t *testing.T, transform map[string]any) (int, []byte) {
	t.Helper()

	resp := postClone(t, r.base, "pvc-src", map[string]any{"name": "pvc-dst", "transform": transform})
	defer func() { _ = resp.Body.Close() }()

	body, _ := readAllBody(resp)

	return resp.StatusCode, body
}

func luksSide(key []byte) map[string]any {
	return map[string]any{"luks_above_drbd": true, "slot_key": base64.StdEncoding.EncodeToString(key)}
}

func plainToLUKS() map[string]any {
	return map[string]any{"target": luksSide(transformTargetKey)}
}

// A transform clone creates the target with one replica on the source's
// node, a volume grown by the header reserve when the target gains a
// header, and the record of the transform, takes the clone snapshot, and
// hands the keys to that node; the request is answered 201.
func TestCloneTransformStarts(t *testing.T) {
	t.Parallel()

	rig := newTransformRESTRig(t, true, true)

	status, body := rig.clone(t, map[string]any{"source": luksSide(transformSourceKey), "target": luksSide(transformTargetKey)})
	if status != http.StatusCreated {
		t.Fatalf("clone: %d %s", status, body)
	}

	rd, err := rig.st.ResourceDefinitions().Get(t.Context(), "pvc-dst")
	if err != nil {
		t.Fatalf("target: %v", err)
	}

	spec, found, err := clonetransform.SpecOf(rd.Props)
	if err != nil || !found || spec.Node != "node-a" || !spec.SourceLUKS || !spec.TargetLUKS ||
		spec.PBKDFMemoryKiB != clonetransform.DefaultPBKDFMemoryKiB {
		t.Fatalf("record %+v, %v, %v", spec, found, err)
	}

	if _, err := rig.st.Snapshots().Get(t.Context(), "pvc-src", spec.Snapshot[len("pvc-src:"):]); err != nil {
		t.Errorf("the clone snapshot %s: %v", spec.Snapshot, err)
	}

	replicas, _ := rig.st.Resources().ListByDefinition(t.Context(), "pvc-dst")
	if len(replicas) != 1 || replicas[0].NodeName != "node-a" || replicas[0].Props["StorPoolName"] != "zfs-thin" {
		t.Errorf("replicas %+v", replicas)
	}

	pushes := rig.pusher.all()
	if len(pushes) != 1 || pushes[0].node != "node-a" || pushes[0].target != "pvc-dst" || pushes[0].job != spec.Job ||
		!bytes.Equal(pushes[0].keys.Source, transformSourceKey) || !bytes.Equal(pushes[0].keys.Target, transformTargetKey) {
		t.Errorf("pushes %+v", pushes)
	}

	rig.requireNoKeyStored(t)
}

// Plain to LUKS gives the target room for its header.
func TestCloneTransformSizesTheTargetForItsHeader(t *testing.T) {
	t.Parallel()

	rig := newTransformRESTRig(t, true, true)

	if status, body := rig.clone(t, plainToLUKS()); status != http.StatusCreated {
		t.Fatalf("clone: %d %s", status, body)
	}

	src, _ := rig.st.VolumeDefinitions().Get(t.Context(), "pvc-src", 0)
	dst, _ := rig.st.VolumeDefinitions().Get(t.Context(), "pvc-dst", 0)

	if dst.SizeKib != src.SizeKib+clonetransform.ReserveBytes/1024 {
		t.Errorf("target %d KiB, source %d KiB", dst.SizeKib, src.SizeKib)
	}
}

// requireNoKeyStored checks that neither key, raw or base64, is in any
// object the store holds.
func (r *transformRESTRig) requireNoKeyStored(t *testing.T) {
	t.Helper()

	ctx := t.Context()

	var dump []any

	rds, _ := r.st.ResourceDefinitions().List(ctx)
	resources, _ := r.st.Resources().List(ctx)
	snaps, _ := r.st.Snapshots().List(ctx)
	vds, _ := r.st.VolumeDefinitions().ListAll(ctx)

	dump = append(dump, rds, resources, snaps, vds)

	raw, err := json.Marshal(dump)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	for _, key := range [][]byte{transformSourceKey, transformTargetKey} {
		if bytes.Contains(raw, key) || bytes.Contains(raw, []byte(base64.StdEncoding.EncodeToString(key))) {
			t.Fatalf("a key is stored: %s", raw)
		}
	}
}

// The refusals, each before anything is written.
func TestCloneTransformRefusals(t *testing.T) {
	t.Parallel()

	cases := map[string]struct {
		authenticated, pusher bool
		transform             map[string]any
		status                int
	}{
		"not over mutual TLS": {false, true, plainToLUKS(), http.StatusForbidden},
		"no stream client":    {true, false, plainToLUKS(), http.StatusNotImplemented},
		"both plain":          {true, true, map[string]any{}, http.StatusBadRequest},
		"luks without a key":  {true, true, map[string]any{"target": map[string]any{"luks_above_drbd": true}}, http.StatusBadRequest},
		"key without luks": {true, true, map[string]any{
			"source": map[string]any{"slot_key": base64.StdEncoding.EncodeToString(transformSourceKey)},
			"target": luksSide(transformTargetKey),
		}, http.StatusBadRequest},
		"source pbkdf": {true, true, map[string]any{
			"source": map[string]any{"luks_above_drbd": true, "slot_key": "c2s=", "pbkdf_memory_kib": 1},
			"target": luksSide(transformTargetKey),
		}, http.StatusBadRequest},
		"unknown field": {true, true, map[string]any{"target": map[string]any{"luks_above_drbd": true, "slot_key": "dGs=", "cipher": "x"}},
			http.StatusBadRequest},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rig := newTransformRESTRig(t, tc.authenticated, tc.pusher)

			status, body := rig.clone(t, tc.transform)
			if status != tc.status {
				t.Fatalf("status %d, want %d: %s", status, tc.status, body)
			}

			if _, err := rig.st.ResourceDefinitions().Get(t.Context(), "pvc-dst"); err == nil {
				t.Error("the refused clone created its target")
			}

			if len(rig.pusher.all()) != 0 {
				t.Error("keys were delivered for a refused clone")
			}
		})
	}
}

// A source with blockstor's own LUKS layer below DRBD is not mixed with a
// LUKS layer above it.
func TestCloneTransformRefusesBlockstorsLUKSLayer(t *testing.T) {
	t.Parallel()

	rig := newTransformRESTRig(t, true, true)

	rd, _ := rig.st.ResourceDefinitions().Get(t.Context(), "pvc-src")
	rd.LayerStack = []string{"DRBD", "LUKS", "STORAGE"}

	if err := rig.st.ResourceDefinitions().Update(t.Context(), &rd); err != nil {
		t.Fatalf("update: %v", err)
	}

	status, body := rig.clone(t, plainToLUKS())
	if status != http.StatusConflict {
		t.Fatalf("status %d, want 409: %s", status, body)
	}
}

// setTransformCondition puts the copying replica's condition in the fake
// client, as its satellite would.
func (r *transformRESTRig) setTransformCondition(t *testing.T, reason string) {
	t.Helper()

	rd, _ := r.st.ResourceDefinitions().Get(t.Context(), "pvc-dst")
	spec, _, _ := clonetransform.SpecOf(rd.Props)

	status := metav1.ConditionFalse
	if reason == clonetransform.ReasonDone {
		status = metav1.ConditionTrue
	}

	res := &crdv1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: k8s.ResourceCRName("pvc-dst", "node-a")},
		Spec:       crdv1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-dst", NodeName: "node-a"},
	}

	_ = r.cli.Delete(t.Context(), res)

	res.Status.Conditions = []metav1.Condition{{
		Type: clonetransform.ConditionType, Status: status, Reason: reason,
		Message: "job " + spec.Job + ": x", LastTransitionTime: metav1.Now(),
	}}

	if err := r.cli.Create(t.Context(), res); err != nil {
		t.Fatalf("seed the replica: %v", err)
	}
}

func (r *transformRESTRig) pollStatus(t *testing.T) (int, string) {
	t.Helper()

	resp := httpGet(t, r.base+"/v1/resource-definitions/pvc-src/clone/pvc-dst")
	defer func() { _ = resp.Body.Close() }()

	var body struct {
		Status string `json:"status"`
	}

	_ = json.NewDecoder(resp.Body).Decode(&body)

	return resp.StatusCode, body.Status
}

// The poll answers 404 until the copy is done, which sends the driver back
// to the POST: that delivers the keys again under the same job while the
// copy is unfinished, starts a failed one over under a new job, and only
// answers once it is done. Done, the poll answers COMPLETE and the clone's
// snapshot is released.
func TestCloneTransformLifecycle(t *testing.T) {
	t.Parallel()

	rig := newTransformRESTRig(t, true, true)
	transform := plainToLUKS()

	if status, body := rig.clone(t, transform); status != http.StatusCreated {
		t.Fatalf("clone: %d %s", status, body)
	}

	if code, _ := rig.pollStatus(t); code != http.StatusNotFound {
		t.Fatalf("poll while copying: %d, want 404", code)
	}

	if status, _ := rig.clone(t, transform); status != http.StatusCreated {
		t.Fatalf("replay: %d", status)
	}

	pushes := rig.pusher.all()
	if len(pushes) != 2 || pushes[0].job != pushes[1].job {
		t.Fatalf("replay pushes %+v, want the same job twice", pushes)
	}

	rig.setTransformCondition(t, clonetransform.ReasonFailed)

	if status, _ := rig.clone(t, transform); status != http.StatusCreated {
		t.Fatalf("retry after a failure: %d", status)
	}

	pushes = rig.pusher.all()
	if len(pushes) != 3 || pushes[2].job == pushes[0].job {
		t.Fatalf("retry pushes %+v, want a new job", pushes)
	}

	rig.setTransformCondition(t, clonetransform.ReasonDone)

	code, cloneStatus := rig.pollStatus(t)
	if code != http.StatusOK || cloneStatus != "COMPLETE" {
		t.Fatalf("poll once done: %d %q", code, cloneStatus)
	}

	rd, _ := rig.st.ResourceDefinitions().Get(t.Context(), "pvc-dst")
	spec, _, _ := clonetransform.SpecOf(rd.Props)
	snapRD, snapName, _ := spec.SnapshotParts()

	if _, err := rig.st.Snapshots().Get(t.Context(), snapRD, snapName); err == nil {
		t.Error("the clone snapshot outlived the finished copy")
	}

	if status, _ := rig.clone(t, transform); status != http.StatusCreated || len(rig.pusher.all()) != 3 {
		t.Errorf("replay of a finished clone: %d, %d pushes", status, len(rig.pusher.all()))
	}

	rig.requireNoKeyStored(t)
}

// A target of that name the transform did not create is refused.
func TestCloneTransformRefusesAForeignTarget(t *testing.T) {
	t.Parallel()

	rig := newTransformRESTRig(t, true, true)

	if err := rig.st.ResourceDefinitions().Create(t.Context(), &apiv1.ResourceDefinition{Name: "pvc-dst"}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	if status, _ := rig.clone(t, plainToLUKS()); status != http.StatusConflict {
		t.Fatalf("status %d, want 409", status)
	}

	if len(rig.pusher.all()) != 0 {
		t.Error("keys delivered for a foreign target")
	}
}
