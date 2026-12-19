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

package controller

import (
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	ctrlbuilder "sigs.k8s.io/controller-runtime/pkg/builder"
	ctrl "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	ctrlmgr "sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
	"github.com/cozystack/blockstor/pkg/store"
)

// +kubebuilder:rbac:groups=blockstor.org,resources=sharedvolumes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=blockstor.org,resources=sharedvolumes/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=blockstor.org,resources=sharedvolumes/finalizers,verbs=update
// +kubebuilder:rbac:groups=blockstor.org,resources=sharedlayers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=blockstor.org,resources=sharedlayers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=blockstor.org,resources=sharedlayers/finalizers,verbs=update
// +kubebuilder:rbac:groups=blockstor.org,resources=sharedspaces,verbs=get;list;watch;update;patch;delete
// +kubebuilder:rbac:groups=blockstor.org,resources=sharedspaces/finalizers,verbs=update
// +kubebuilder:rbac:groups=blockstor.org,resources=sharedspaces/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=blockstor.org,resources=storagepools,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch

// SharedVolumeReconciler keeps a SharedVolume for every volume of a
// definition with a replica in a shared pool (docs/shared-lun.md 5.3).
// It creates the object when the first such replica appears and raises
// its size with the volume definition's; it never deletes one: that is
// the explicit deletes of D12 alone. When the coordinator reports the LV
// removed, it drops the finalizer.
type SharedVolumeReconciler struct {
	ctrl.Client

	// Now is the clock; nil means time.Now.
	Now func() time.Time

	abandoned abandonedTops

	// Namespace holds the coordinators' Leases (FenceReconciler).
	Namespace string
	// Recorder records the Events of a space's removal.
	Recorder events.EventRecorder
}

// ReconcileResource creates or grows the SharedVolumes of the replica's
// definition when the replica is in a shared pool.
func (r *SharedVolumeReconciler) ReconcileResource(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	var res blockstoriov1alpha1.Resource

	err := r.Get(ctx, req.NamespacedName, &res)
	if err != nil || !res.DeletionTimestamp.IsZero() {
		return reconcile.Result{}, ctrl.IgnoreNotFound(err)
	}

	pool, err := r.poolOf(ctx, &res)
	if err != nil || pool == nil {
		return reconcile.Result{}, err
	}

	var rd blockstoriov1alpha1.ResourceDefinition

	err = r.Get(ctx, ctrl.ObjectKey{Name: naming.Key(res.Spec.ResourceDefinitionName)}, &rd)
	if err != nil {
		return reconcile.Result{}, ctrl.IgnoreNotFound(err)
	}

	if !rd.DeletionTimestamp.IsZero() {
		return reconcile.Result{}, nil
	}

	for i := range rd.Spec.VolumeDefinitions {
		err = r.ensureVolume(ctx, &rd, res.Spec.ResourceDefinitionName, &rd.Spec.VolumeDefinitions[i], pool)
		if err != nil {
			return reconcile.Result{}, err
		}
	}

	return reconcile.Result{}, nil
}

// poolOf returns the replica's pool when it is of a shared kind.
func (r *SharedVolumeReconciler) poolOf(ctx context.Context, res *blockstoriov1alpha1.Resource) (*blockstoriov1alpha1.StoragePool, error) {
	if res.Spec.StoragePool == "" {
		return nil, nil //nolint:nilnil // no pool, nothing to do
	}

	var pools blockstoriov1alpha1.StoragePoolList

	err := r.List(ctx, &pools)
	if err != nil {
		return nil, fmt.Errorf("list storage pools: %w", err)
	}

	for i := range pools.Items {
		pool := &pools.Items[i]
		if naming.Same(pool.Spec.NodeName, res.Spec.NodeName) && naming.Same(pool.Spec.PoolName, res.Spec.StoragePool) {
			if apiv1.IsSharedPoolKind(pool.Spec.ProviderKind) && pool.Spec.SharedSpaceID != "" {
				return pool, nil
			}

			return nil, nil //nolint:nilnil // a local pool
		}
	}

	return nil, nil //nolint:nilnil // the pool is gone
}

// poolFormat is the format of a shared volume in pool.
func poolFormat(pool *blockstoriov1alpha1.StoragePool) blockstoriov1alpha1.SharedVolumeFormat {
	if pool.Spec.ProviderKind == apiv1.StoragePoolKindSharedLVMQcow2 {
		return blockstoriov1alpha1.SharedVolumeFormatQcow2
	}

	return blockstoriov1alpha1.SharedVolumeFormatRaw
}

// ensureVolume creates the volume's SharedVolume, or raises its size.
func (r *SharedVolumeReconciler) ensureVolume(
	ctx context.Context, rd *blockstoriov1alpha1.ResourceDefinition, rdName string,
	vd *blockstoriov1alpha1.ResourceDefinitionVolume, pool *blockstoriov1alpha1.StoragePool,
) error {
	name := store.SharedVolumeName(rdName, vd.VolumeNumber)

	var vol blockstoriov1alpha1.SharedVolume

	err := r.Get(ctx, ctrl.ObjectKey{Name: name}, &vol)
	if apierrors.IsNotFound(err) {
		// A volume restored from a shared snapshot is made over the
		// snapshot's layer by the restore controller, never empty here
		// (S47).
		if _, restored := take.DeclaredFrom(vd.VolumeNumber, vd.SizeKib, vd.Props); restored {
			return nil
		}

		return r.createVolume(ctx, rd, rdName, vd, pool, name)
	}

	if err != nil {
		return fmt.Errorf("get shared volume %s: %w", name, err)
	}

	if !vol.DeletionTimestamp.IsZero() || vol.Spec.VirtualSizeKib >= vd.SizeKib {
		return nil
	}

	// A volume of another space or format is not this replica's: the
	// replica guards refuse it (S10), and its sizes are not this pool's.
	if vol.Spec.SharedSpaceID != pool.Spec.SharedSpaceID || vol.Spec.Format != poolFormat(pool) {
		return nil
	}

	vol.Spec.VirtualSizeKib = vd.SizeKib

	// A thin volume's LV grows with its writes, not with its virtual
	// size; only the ceiling moves (D14).
	if vol.Spec.Format == blockstoriov1alpha1.SharedVolumeFormatQcow2 {
		_, maxKib, err := r.thinSizes(ctx, vol.Spec.SharedSpaceID, vd.SizeKib)
		if err != nil {
			return err
		}

		vol.Spec.MaxPhysicalSizeKib = max(vol.Spec.MaxPhysicalSizeKib, maxKib)
	} else {
		vol.Spec.PhysicalSizeKib = max(vol.Spec.PhysicalSizeKib, vd.SizeKib)
	}

	err = r.Update(ctx, &vol)
	if err != nil {
		return fmt.Errorf("grow shared volume %s: %w", name, err)
	}

	return nil
}

func (r *SharedVolumeReconciler) createVolume(
	ctx context.Context, rd *blockstoriov1alpha1.ResourceDefinition, rdName string,
	vd *blockstoriov1alpha1.ResourceDefinitionVolume, pool *blockstoriov1alpha1.StoragePool, name string,
) error {
	format := blockstoriov1alpha1.SharedVolumeFormatRaw
	physicalKib, maxKib := vd.SizeKib, int64(0)

	if pool.Spec.ProviderKind == apiv1.StoragePoolKindSharedLVMQcow2 {
		format = blockstoriov1alpha1.SharedVolumeFormatQcow2

		var err error

		physicalKib, maxKib, err = r.thinSizes(ctx, pool.Spec.SharedSpaceID, vd.SizeKib)
		if err != nil {
			return err
		}
	}

	vol := &blockstoriov1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:       name,
			Finalizers: []string{blockstoriov1alpha1.SharedVolumeFinalizer},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: blockstoriov1alpha1.GroupVersion.String(), Kind: "ResourceDefinition",
				Name: rd.Name, UID: rd.UID,
			}},
		},
		Spec: blockstoriov1alpha1.SharedVolumeSpec{
			SharedSpaceID:      pool.Spec.SharedSpaceID,
			ResourceDefinition: rdName,
			VolumeNumber:       vd.VolumeNumber,
			Format:             format,
			VirtualSizeKib:     vd.SizeKib,
			PhysicalSizeKib:    physicalKib,
			MaxPhysicalSizeKib: maxKib,
		},
	}

	err := r.Create(ctx, vol)
	if err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create shared volume %s: %w", name, err)
	}

	return nil
}

// thinSizes are the sizes of a qcow2 volume of virtualKib in space
// (docs/shared-lun-qcow2.md 4.2): the initial LV size, the first mark
// plus the smallest step or the cap when smaller, and the cap, both in
// KiB.
func (r *SharedVolumeReconciler) thinSizes(ctx context.Context, spaceID string, virtualKib int64) (int64, int64, error) {
	var space blockstoriov1alpha1.SharedSpace

	err := r.Get(ctx, ctrl.ObjectKey{Name: spaceID}, &space)
	if err != nil {
		return 0, 0, fmt.Errorf("get shared space %s: %w", spaceID, err)
	}

	initialKib, maxKib := thin.Sizes(&space.Spec.Qcow2, space.Status.ExtentSizeKib, virtualKib)

	return initialKib, maxKib, nil
}

// ReconcileSharedVolume sweeps a cut past its deadline, and drops the
// finalizer of a deleted SharedVolume once the coordinator reports its
// LV removed.
func (r *SharedVolumeReconciler) ReconcileSharedVolume(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	var vol blockstoriov1alpha1.SharedVolume

	err := r.Get(ctx, req.NamespacedName, &vol)
	if err != nil {
		return reconcile.Result{}, ctrl.IgnoreNotFound(err)
	}

	cutDue, err := r.sweepCut(ctx, &vol)
	if err != nil {
		return reconcile.Result{}, err
	}

	nextDue, err := r.sweepNextTop(ctx, &vol)
	if err != nil {
		return reconcile.Result{}, err
	}

	if nextDue > 0 && (cutDue == 0 || nextDue < cutDue) {
		cutDue = nextDue
	}

	err = r.reportDepth(ctx, &vol)
	if err != nil {
		return reconcile.Result{}, err
	}

	if vol.DeletionTimestamp.IsZero() || !slices.Contains(vol.Finalizers, blockstoriov1alpha1.SharedVolumeFinalizer) {
		return reconcile.Result{RequeueAfter: cutDue}, nil
	}

	if !meta.IsStatusConditionTrue(vol.Status.Conditions, coordinator.SharedVolumeConditionRemoved) {
		lost, released, err := r.lostRelease(ctx, &vol)

		switch {
		case err != nil:
			return reconcile.Result{}, err
		case !lost:
			return reconcile.Result{}, nil
		case !released:
			return reconcile.Result{RequeueAfter: lostVolumeRecheck}, nil
		}

		logf.FromContext(ctx).Info("releasing a volume of a lost space without removing its LV", "volume", vol.Name)
	}

	controllerutil.RemoveFinalizer(&vol, blockstoriov1alpha1.SharedVolumeFinalizer)

	err = r.Update(ctx, &vol)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("drop the finalizer of %s: %w", vol.Name, err)
	}

	return reconcile.Result{}, nil
}

// OutOfServiceTaint is the taint Kubernetes defines as a statement that a
// node is shut down. medik8s (Self Node Remediation, Fence Agents
// Remediation) sets it after the node was power-fenced or rebooted.
const OutOfServiceTaint = coordinator.OutOfServiceTaint

// OutOfServiceReconciler takes the out-of-service taint as fence evidence
// on the shared spaces without persistent reservations (docs/shared-lun.md
// 9.2): the node is overruled in their volumes and cleared from their
// coordinator.node, on the word of whoever set the taint, since nothing in
// the storage stops the node there. Spaces with reservations are left to
// the coordinator, which preempts the node's key first.
type OutOfServiceReconciler struct {
	ctrl.Client

	Store store.Store
}

// Reconcile implements reconcile.Reconciler for core Nodes.
func (r *OutOfServiceReconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	var node corev1.Node

	err := r.Get(ctx, req.NamespacedName, &node)
	if err != nil {
		return reconcile.Result{}, ctrl.IgnoreNotFound(err)
	}

	if !slices.ContainsFunc(node.Spec.Taints, func(t corev1.Taint) bool { return t.Key == OutOfServiceTaint }) {
		return reconcile.Result{}, nil
	}

	err = store.ForgetSharedNode(ctx, r.Store, node.Name)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("overrule %s in the shared spaces without reservations: %w", node.Name, err)
	}

	return reconcile.Result{}, nil
}

// SetupWithManager registers the loops: replicas (and their definitions,
// for a resize) to SharedVolumes, SharedVolume finalizers, the fences
// verified on the LUN, and the out-of-service taint.
func (r *SharedVolumeReconciler) SetupWithManager(mgr ctrlmgr.Manager, st store.Store) error {
	err := ctrlbuilder.ControllerManagedBy(mgr).
		For(&blockstoriov1alpha1.Resource{}).
		Watches(&blockstoriov1alpha1.ResourceDefinition{}, handler.EnqueueRequestsFromMapFunc(r.replicasOfDefinition)).
		Named("shared-volume-create").
		Complete(reconcile.Func(r.ReconcileResource))
	if err != nil {
		return fmt.Errorf("set up shared-volume-create: %w", err)
	}

	err = ctrlbuilder.ControllerManagedBy(mgr).
		For(&blockstoriov1alpha1.SharedVolume{}).
		Named("shared-volume-finalizer").
		Complete(reconcile.Func(r.ReconcileSharedVolume))
	if err != nil {
		return fmt.Errorf("set up shared-volume-finalizer: %w", err)
	}

	err = ctrlbuilder.ControllerManagedBy(mgr).
		For(&blockstoriov1alpha1.SharedSpace{}).
		Watches(&corev1.Node{}, handler.EnqueueRequestsFromMapFunc(r.allSpaces)).
		Watches(&blockstoriov1alpha1.Node{}, handler.EnqueueRequestsFromMapFunc(r.allSpaces)).
		Watches(&blockstoriov1alpha1.StoragePool{}, handler.EnqueueRequestsFromMapFunc(r.allSpaces)).
		Watches(&blockstoriov1alpha1.SharedVolume{}, handler.EnqueueRequestsFromMapFunc(r.allSpaces)).
		Named("shared-lun-fence").
		Complete(&FenceReconciler{
			Client: r.Client, Reader: mgr.GetAPIReader(), Store: st, Namespace: r.Namespace, Recorder: r.Recorder,
		})
	if err != nil {
		return fmt.Errorf("set up shared-lun-fence: %w", err)
	}

	err = ctrlbuilder.ControllerManagedBy(mgr).
		For(&corev1.Node{}).
		Named("shared-lun-out-of-service").
		Complete(&OutOfServiceReconciler{Client: r.Client, Store: st})
	if err != nil {
		return fmt.Errorf("set up shared-lun-out-of-service: %w", err)
	}

	return nil
}

// allSpaces maps any change the fence decision reads (a Node, a pool, a
// volume) to every shared space; there are few.
func (r *SharedVolumeReconciler) allSpaces(ctx context.Context, _ ctrl.Object) []reconcile.Request {
	var list blockstoriov1alpha1.SharedSpaceList

	err := r.List(ctx, &list)
	if err != nil {
		return nil
	}

	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, reconcile.Request{NamespacedName: ctrl.ObjectKeyFromObject(&list.Items[i])})
	}

	return out
}

// replicasOfDefinition maps a definition to its replicas, so a resize
// reaches the SharedVolumes.
func (r *SharedVolumeReconciler) replicasOfDefinition(ctx context.Context, obj ctrl.Object) []reconcile.Request {
	var list blockstoriov1alpha1.ResourceList

	err := r.List(ctx, &list)
	if err != nil {
		return nil
	}

	var out []reconcile.Request

	for i := range list.Items {
		if naming.Key(list.Items[i].Spec.ResourceDefinitionName) == obj.GetName() {
			out = append(out, reconcile.Request{NamespacedName: ctrl.ObjectKeyFromObject(&list.Items[i])})
		}
	}

	return out
}
