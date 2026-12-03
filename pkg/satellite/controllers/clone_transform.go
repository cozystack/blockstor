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
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/clonetransform"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/satellite"
	"github.com/cozystack/blockstor/pkg/storage"
)

// cloneTransformFieldOwner owns the CloneTransformed condition.
const cloneTransformFieldOwner = "blockstor-clone-transform"

// How often a waiting transform is looked at again, and how long a
// transform may wait for its keys before it fails: the REST server delivers
// them before it answers the clone, so keys that never came mean that
// delivery failed and the caller has to try again.
const (
	cloneTransformPoll       = 10 * time.Second
	cloneTransformKeysWindow = 10 * time.Minute
)

// CloneTransformRunner abstracts the satellite's side of a clone transform
// (satellite.Reconciler), for tests.
type CloneTransformRunner interface {
	CloneTransformVault() *clonetransform.Vault
	TryCloneTransformSlot() (func(), bool)
	RunCloneTransform(ctx context.Context, job *satellite.CloneTransformJob) error
}

// CloneTransformReconciler runs the copy of a clone transform
// (docs/clone-transform.md) on the node its record names, once the
// target's replica here is up to date and the keys are delivered, and
// reports it in the replica's CloneTransformed condition. The keys stay in
// the runner's vault, in memory, until the copy is done or failed, the
// target is gone, or the satellite restarts; a restart during the copy
// fails it, since the keys went with the process.
type CloneTransformReconciler struct {
	Client   client.Client
	Reader   client.Reader
	NodeName string
	Runner   CloneTransformRunner

	running sync.Map
}

// SetupWithManager registers the reconciler for this node's replicas.
func (r *CloneTransformReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Reader == nil {
		r.Reader = mgr.GetAPIReader()
	}

	return errors.Wrap(ctrl.NewControllerManagedBy(mgr).
		For(&blockstoriov1alpha1.Resource{}, builder.WithPredicates(nodeNamePredicate(r.NodeName))).
		Named("satellite-clone-transform").
		Complete(r), "set up the clone transform controller")
}

// Reconcile looks at one replica of this node.
func (r *CloneTransformReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	r.forgetStaleKeys(ctx)

	var res blockstoriov1alpha1.Resource

	err := r.Reader.Get(ctx, req.NamespacedName, &res)
	if apierrors.IsNotFound(err) {
		return ctrl.Result{}, nil
	}

	if err != nil {
		return ctrl.Result{}, errors.Wrapf(err, "get %s", req.Name)
	}

	var rd blockstoriov1alpha1.ResourceDefinition

	err = r.Reader.Get(ctx, client.ObjectKey{Name: naming.Key(res.Spec.ResourceDefinitionName)}, &rd)
	if apierrors.IsNotFound(err) {
		return ctrl.Result{}, nil
	}

	if err != nil {
		return ctrl.Result{}, errors.Wrapf(err, "get %s", res.Spec.ResourceDefinitionName)
	}

	spec, found, err := clonetransform.SpecOf(rd.Spec.Props)
	if !found || err != nil || !naming.Same(spec.Node, r.NodeName) {
		return ctrl.Result{}, nil //nolint:nilerr // a malformed record is the REST server's to answer for
	}

	if res.DeletionTimestamp != nil || rd.DeletionTimestamp != nil {
		r.Runner.CloneTransformVault().Forget(spec.Job)

		return ctrl.Result{}, nil
	}

	return r.advance(ctx, &res, &rd, spec)
}

// advance takes the transform one step: done, failed, waiting, or started.
func (r *CloneTransformReconciler) advance(
	ctx context.Context, res *blockstoriov1alpha1.Resource, rd *blockstoriov1alpha1.ResourceDefinition, spec *clonetransform.Spec,
) (ctrl.Result, error) {
	vault := r.Runner.CloneTransformVault()
	state := transformState(res, spec.Job)

	if state == clonetransform.ReasonDone || state == clonetransform.ReasonFailed {
		vault.Forget(spec.Job)

		return ctrl.Result{}, nil
	}

	if _, busy := r.running.Load(spec.Job); busy {
		return ctrl.Result{RequeueAfter: cloneTransformPoll}, nil
	}

	keys, ok, err := vault.Get(spec.Job)
	if err != nil {
		return ctrl.Result{}, r.finish(ctx, res, spec, err)
	}

	if !ok {
		return r.withoutKeys(ctx, res, rd, spec, state)
	}

	job, ready := r.jobFor(ctx, res, rd, spec, keys)
	if !ready {
		keys.Clear()

		return ctrl.Result{RequeueAfter: cloneTransformPoll}, nil
	}

	release, free := r.Runner.TryCloneTransformSlot()
	if !free {
		keys.Clear()

		return ctrl.Result{RequeueAfter: cloneTransformPoll}, nil
	}

	err = r.setCondition(ctx, res.Name, spec.Job, metav1.ConditionFalse, clonetransform.ReasonCopying, "copying")
	if err != nil {
		release()
		keys.Clear()

		return ctrl.Result{}, err
	}

	r.running.Store(spec.Job, true)

	go r.run(context.WithoutCancel(ctx), res.Name, job, release)

	return ctrl.Result{RequeueAfter: cloneTransformPoll}, nil
}

// withoutKeys waits for keys not delivered yet, and fails a transform
// whose keys are gone for good.
func (r *CloneTransformReconciler) withoutKeys(
	ctx context.Context, res *blockstoriov1alpha1.Resource, rd *blockstoriov1alpha1.ResourceDefinition,
	spec *clonetransform.Spec, state string,
) (ctrl.Result, error) {
	switch {
	case state == clonetransform.ReasonCopying:
		return ctrl.Result{}, r.finish(ctx, res, spec,
			errors.New("the satellite restarted during the copy and its keys went with it; clone again"))
	case time.Since(rd.CreationTimestamp.Time) > cloneTransformKeysWindow:
		return ctrl.Result{}, r.finish(ctx, res, spec, errors.New("the keys were never delivered to this node; clone again"))
	}

	return ctrl.Result{RequeueAfter: cloneTransformPoll}, nil
}

// run copies, records the outcome, and drops the keys.
func (r *CloneTransformReconciler) run(ctx context.Context, resName string, job *satellite.CloneTransformJob, release func()) {
	defer release()
	defer r.running.Delete(job.Spec.Job)
	defer job.Keys.Clear()

	err := r.Runner.RunCloneTransform(ctx, job)
	if errors.Is(err, storage.ErrNotFound) {
		// The snapshot has not reached this node yet: not a failure.
		log.FromContext(ctx).Info("clone transform waits for its snapshot", "resource", job.Target, "reason", err.Error())

		return
	}

	res := &blockstoriov1alpha1.Resource{}
	res.Name = resName

	finishErr := r.finish(ctx, res, &job.Spec, err)
	if finishErr != nil {
		log.FromContext(ctx).Error(finishErr, "clone transform: record the outcome", "resource", job.Target)
	}
}

// finish records the transform as done (err nil) or failed, and drops its
// keys.
func (r *CloneTransformReconciler) finish(ctx context.Context, res *blockstoriov1alpha1.Resource, spec *clonetransform.Spec, err error) error {
	r.Runner.CloneTransformVault().Forget(spec.Job)

	if err == nil {
		return r.setCondition(ctx, res.Name, spec.Job, metav1.ConditionTrue, clonetransform.ReasonDone, "copied")
	}

	log.FromContext(ctx).Error(err, "clone transform failed", "resource", res.Name, "job", spec.Job)

	return r.setCondition(ctx, res.Name, spec.Job, metav1.ConditionFalse, clonetransform.ReasonFailed, err.Error())
}

// jobFor builds the copy job, and reports whether the target's replica here
// is ready for it: every volume up to date, with a device minor.
func (r *CloneTransformReconciler) jobFor(
	ctx context.Context, res *blockstoriov1alpha1.Resource, rd *blockstoriov1alpha1.ResourceDefinition,
	spec *clonetransform.Spec, keys clonetransform.Keys,
) (*satellite.CloneTransformJob, bool) {
	sourceSizes, ok := r.sourceSizes(ctx, spec)
	if !ok {
		return nil, false
	}

	pool := res.Spec.StoragePool
	if pool == "" {
		pool = res.Spec.Props["StorPoolName"]
	}

	job := &satellite.CloneTransformJob{Spec: *spec, Target: rd.Name, Keys: keys}

	for i := range rd.Spec.VolumeDefinitions {
		vd := &rd.Spec.VolumeDefinitions[i]
		if vd.Deleting() {
			continue
		}

		if vd.DRBDMinor == nil || !volumeUpToDate(res, vd.VolumeNumber) || sourceSizes[vd.VolumeNumber] == 0 {
			return nil, false
		}

		job.Volume = append(job.Volume, satellite.CloneTransformVolume{
			Number:        vd.VolumeNumber,
			Pool:          pool,
			SourceSizeKib: sourceSizes[vd.VolumeNumber],
			TargetSizeKib: vd.SizeKib,
			TargetDevice:  "/dev/drbd" + strconv.Itoa(int(*vd.DRBDMinor)),
		})
	}

	return job, len(job.Volume) > 0
}

// sourceSizes are the source volume sizes the snapshot recorded.
func (r *CloneTransformReconciler) sourceSizes(ctx context.Context, spec *clonetransform.Spec) (map[int32]int64, bool) {
	srcRD, snapName, _ := spec.SnapshotParts()

	name, err := snapshotCRName(ctx, r.Reader, srcRD, snapName)
	if err != nil {
		return nil, false
	}

	var snap blockstoriov1alpha1.Snapshot

	err = r.Reader.Get(ctx, client.ObjectKey{Name: name}, &snap)
	if err != nil {
		return nil, false
	}

	sizes := make(map[int32]int64, len(snap.Spec.VolumeDefinitions))
	for _, vd := range snap.Spec.VolumeDefinitions {
		sizes[vd.VolumeNumber] = vd.SizeKib
	}

	return sizes, true
}

func volumeUpToDate(res *blockstoriov1alpha1.Resource, vol int32) bool {
	for _, status := range res.Status.Volumes {
		if status.VolumeNumber == vol {
			return status.DiskState == "UpToDate"
		}
	}

	return false
}

// transformState is the reason of res's CloneTransformed condition when it
// is about job, "" otherwise.
func transformState(res *blockstoriov1alpha1.Resource, job string) string {
	cond := meta.FindStatusCondition(res.Status.Conditions, clonetransform.ConditionType)
	if cond == nil || !strings.HasPrefix(cond.Message, jobPrefix(job)) {
		return ""
	}

	return cond.Reason
}

func jobPrefix(job string) string {
	return "job " + job + ": "
}

// setCondition SSA-patches the CloneTransformed condition on the replica.
func (r *CloneTransformReconciler) setCondition(
	ctx context.Context, resName, job string, status metav1.ConditionStatus, reason, message string,
) error {
	apply := &blockstoriov1alpha1.Resource{
		TypeMeta:   metav1.TypeMeta{Kind: resourceKind, APIVersion: blockstoriov1alpha1.GroupVersion.String()},
		ObjectMeta: metav1.ObjectMeta{Name: resName},
		Status: blockstoriov1alpha1.ResourceStatus{Conditions: []metav1.Condition{{
			Type: clonetransform.ConditionType, Status: status, Reason: reason,
			Message: jobPrefix(job) + message, LastTransitionTime: metav1.Now(),
		}}},
	}

	err := r.Client.Status().Patch(ctx, apply,
		client.Apply, //nolint:staticcheck // SA1019: applyconfiguration-gen output not yet available for our CRDs
		client.FieldOwner(cloneTransformFieldOwner), client.ForceOwnership)
	if err != nil {
		return errors.Wrapf(err, "set %s on %s", clonetransform.ConditionType, resName)
	}

	return nil
}

// forgetStaleKeys drops keys whose target definition is gone or now
// records another job.
func (r *CloneTransformReconciler) forgetStaleKeys(ctx context.Context) {
	vault := r.Runner.CloneTransformVault()

	for job, target := range vault.Jobs() {
		var rd blockstoriov1alpha1.ResourceDefinition

		err := r.Reader.Get(ctx, client.ObjectKey{Name: naming.Key(target)}, &rd)
		if err != nil && !apierrors.IsNotFound(err) {
			continue
		}

		spec, found, _ := clonetransform.SpecOf(rd.Spec.Props)
		if apierrors.IsNotFound(err) || rd.DeletionTimestamp != nil || !found || spec == nil || spec.Job != job {
			vault.Forget(job)
		}
	}
}
