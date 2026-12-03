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

package controllers

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/clonetransform"
	"github.com/cozystack/blockstor/pkg/satellite"
)

// fakeRunner records the jobs it ran and fails with err.
type fakeRunner struct {
	vault *clonetransform.Vault
	busy  bool
	err   error

	mu   sync.Mutex
	jobs []*satellite.CloneTransformJob
	done chan struct{}
}

func (f *fakeRunner) CloneTransformVault() *clonetransform.Vault { return f.vault }

func (f *fakeRunner) TryCloneTransformSlot() (func(), bool) {
	if f.busy {
		return nil, false
	}

	return func() {}, true
}

func (f *fakeRunner) RunCloneTransform(_ context.Context, job *satellite.CloneTransformJob) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	cp := *job
	cp.Keys = clonetransform.Keys{Source: append([]byte(nil), job.Keys.Source...), Target: append([]byte(nil), job.Keys.Target...)}
	f.jobs = append(f.jobs, &cp)

	if f.done != nil {
		close(f.done)
	}

	return f.err
}

type transformCtrlRig struct {
	cli    client.Client
	runner *fakeRunner
	rec    *CloneTransformReconciler
}

func newTransformCtrlRig(t *testing.T, created time.Time, upToDate bool, cond *metav1.Condition) *transformCtrlRig {
	t.Helper()

	scheme := runtime.NewScheme()
	if err := blockstoriov1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}

	spec := clonetransform.Spec{Job: "job1", Node: "n1", Snapshot: "pvc-src:snap", SourceLUKS: true, TargetLUKS: true}
	record, _ := spec.Encode()
	minor := int32(1000)

	rd := &blockstoriov1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-dst", CreationTimestamp: metav1.NewTime(created)},
		Spec: blockstoriov1alpha1.ResourceDefinitionSpec{
			Props:             map[string]string{clonetransform.SpecProp: record},
			VolumeDefinitions: []blockstoriov1alpha1.ResourceDefinitionVolume{{VolumeNumber: 0, SizeKib: 1 << 20, DRBDMinor: &minor}},
		},
	}

	disk := "Inconsistent"
	if upToDate {
		disk = "UpToDate"
	}

	res := &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-dst.n1"},
		Spec:       blockstoriov1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-dst", NodeName: "n1", StoragePool: "data"},
		Status:     blockstoriov1alpha1.ResourceStatus{Volumes: []blockstoriov1alpha1.ResourceVolumeStatus{{VolumeNumber: 0, DiskState: disk}}},
	}

	if cond != nil {
		res.Status.Conditions = []metav1.Condition{*cond}
	}

	snap := &blockstoriov1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-src.snap"},
		Spec: blockstoriov1alpha1.SnapshotSpec{
			ResourceDefinitionName: "pvc-src", SnapshotName: "snap",
			VolumeDefinitions: []blockstoriov1alpha1.SnapshotVolumeRef{{VolumeNumber: 0, SizeKib: 1 << 20}},
		},
	}

	cli := fake.NewClientBuilder().WithScheme(scheme).WithObjects(rd, res, snap).
		WithStatusSubresource(&blockstoriov1alpha1.Resource{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, c client.Client, _ string, obj client.Object, patch client.Patch, _ ...client.SubResourcePatchOption) error {
				body, err := patch.Data(obj)
				if err != nil {
					return errors.Wrap(err, "patch body")
				}

				var applied blockstoriov1alpha1.Resource
				if err := json.Unmarshal(body, &applied); err != nil {
					return errors.Wrap(err, "decode patch")
				}

				var cur blockstoriov1alpha1.Resource
				if err := c.Get(ctx, client.ObjectKeyFromObject(obj), &cur); err != nil {
					return err //nolint:wrapcheck // test double
				}

				for _, cond := range applied.Status.Conditions {
					meta.SetStatusCondition(&cur.Status.Conditions, cond)
				}

				return c.Status().Update(ctx, &cur) //nolint:wrapcheck // test double
			},
		}).Build()

	runner := &fakeRunner{vault: clonetransform.NewVault(0)}

	return &transformCtrlRig{cli: cli, runner: runner, rec: &CloneTransformReconciler{Client: cli, Reader: cli, NodeName: "n1", Runner: runner}}
}

func (r *transformCtrlRig) reconcile(t *testing.T) ctrl.Result {
	t.Helper()

	res, err := r.rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Name: "pvc-dst.n1"}})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	return res
}

func (r *transformCtrlRig) condition(t *testing.T) *metav1.Condition {
	t.Helper()

	var res blockstoriov1alpha1.Resource
	if err := r.cli.Get(t.Context(), client.ObjectKey{Name: "pvc-dst.n1"}, &res); err != nil {
		t.Fatalf("get: %v", err)
	}

	return meta.FindStatusCondition(res.Status.Conditions, clonetransform.ConditionType)
}

func (r *transformCtrlRig) waitFor(t *testing.T, reason string) *metav1.Condition {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond := r.condition(t); cond != nil && cond.Reason == reason {
			return cond
		}

		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("condition never reached %s: %+v", reason, r.condition(t))

	return nil
}

// With the keys delivered and the replica up to date the copy runs with
// the record's job, the snapshot's sizes, the replica's pool and DRBD
// device, and the keys; once done the condition says so and the keys are
// gone.
func TestCloneTransformRunsAndReportsDone(t *testing.T) {
	t.Parallel()

	rig := newTransformCtrlRig(t, time.Now(), true, nil)
	rig.runner.vault.Put("pvc-dst", "job1", clonetransform.Keys{Source: []byte("s"), Target: []byte("t")})
	rig.runner.done = make(chan struct{})

	rig.reconcile(t)
	<-rig.runner.done

	cond := rig.waitFor(t, clonetransform.ReasonDone)
	if cond.Status != metav1.ConditionTrue || !strings.HasPrefix(cond.Message, "job job1: ") {
		t.Errorf("condition %+v", cond)
	}

	job := rig.runner.jobs[0]
	vol := job.Volume[0]

	if job.Target != "pvc-dst" || vol.Pool != "data" || vol.TargetDevice != "/dev/drbd1000" ||
		vol.SourceSizeKib != 1<<20 || string(job.Keys.Source) != "s" || string(job.Keys.Target) != "t" {
		t.Errorf("job %+v", job)
	}

	if _, ok, _ := rig.runner.vault.Get("job1"); ok {
		t.Error("the keys outlived the copy")
	}
}

// A failed copy is Failed with its error, and its keys go.
func TestCloneTransformReportsAFailure(t *testing.T) {
	t.Parallel()

	rig := newTransformCtrlRig(t, time.Now(), true, nil)
	rig.runner.vault.Put("pvc-dst", "job1", clonetransform.Keys{Target: []byte("t"), Source: []byte("s")})
	rig.runner.err = errors.New("dd failed")

	rig.reconcile(t)

	cond := rig.waitFor(t, clonetransform.ReasonFailed)
	if !strings.Contains(cond.Message, "dd failed") {
		t.Errorf("condition %+v", cond)
	}

	if _, ok, _ := rig.runner.vault.Get("job1"); ok {
		t.Error("the keys outlived the failed copy")
	}
}

// Nothing runs before the replica is up to date, or while the node's copy
// slots are taken, or before the keys arrive.
func TestCloneTransformWaits(t *testing.T) {
	t.Parallel()

	notReady := newTransformCtrlRig(t, time.Now(), false, nil)
	notReady.runner.vault.Put("pvc-dst", "job1", clonetransform.Keys{Target: []byte("t"), Source: []byte("s")})

	busy := newTransformCtrlRig(t, time.Now(), true, nil)
	busy.runner.vault.Put("pvc-dst", "job1", clonetransform.Keys{Target: []byte("t"), Source: []byte("s")})
	busy.runner.busy = true

	noKeys := newTransformCtrlRig(t, time.Now(), true, nil)

	for name, rig := range map[string]*transformCtrlRig{"not up to date": notReady, "slots taken": busy, "no keys yet": noKeys} {
		if res := rig.reconcile(t); res.RequeueAfter == 0 {
			t.Errorf("%s: not looked at again", name)
		}

		if len(rig.runner.jobs) != 0 || rig.condition(t) != nil {
			t.Errorf("%s: ran %d jobs, condition %+v", name, len(rig.runner.jobs), rig.condition(t))
		}
	}
}

// Keys that never came, and a copy whose satellite restarted, fail the
// transform so the caller clones again.
func TestCloneTransformFailsWithoutItsKeys(t *testing.T) {
	t.Parallel()

	late := newTransformCtrlRig(t, time.Now().Add(-time.Hour), true, nil)
	late.reconcile(t)

	if cond := late.condition(t); cond == nil || cond.Reason != clonetransform.ReasonFailed ||
		!strings.Contains(cond.Message, "never delivered") {
		t.Errorf("keys never delivered: %+v", cond)
	}

	restarted := newTransformCtrlRig(t, time.Now(), true, &metav1.Condition{
		Type: clonetransform.ConditionType, Status: metav1.ConditionFalse, Reason: clonetransform.ReasonCopying,
		Message: "job job1: copying", LastTransitionTime: metav1.Now(),
	})
	restarted.reconcile(t)

	if cond := restarted.condition(t); cond == nil || cond.Reason != clonetransform.ReasonFailed ||
		!strings.Contains(cond.Message, "restarted") {
		t.Errorf("restart during the copy: %+v", cond)
	}
}

// Keys for a target that is gone, or that records another job, are
// dropped.
func TestCloneTransformForgetsStaleKeys(t *testing.T) {
	t.Parallel()

	rig := newTransformCtrlRig(t, time.Now(), false, nil)
	rig.runner.vault.Put("pvc-gone", "jobX", clonetransform.Keys{Target: []byte("t")})
	rig.runner.vault.Put("pvc-dst", "jobOld", clonetransform.Keys{Target: []byte("t")})
	rig.runner.vault.Put("pvc-dst", "job1", clonetransform.Keys{Target: []byte("t")})

	rig.reconcile(t)

	jobs := rig.runner.vault.Jobs()
	if _, ok := jobs["jobX"]; ok {
		t.Error("keys of a deleted target kept")
	}

	if _, ok := jobs["jobOld"]; ok {
		t.Error("keys of a superseded job kept")
	}

	if _, ok := jobs["job1"]; !ok {
		t.Error("the current job's keys dropped")
	}
}
