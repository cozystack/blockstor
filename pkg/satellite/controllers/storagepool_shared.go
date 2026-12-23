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
	"time"

	"github.com/cockroachdb/errors"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/qsd/permit"
	"github.com/cozystack/blockstor/pkg/sharedlun/attacher"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	"github.com/cozystack/blockstor/pkg/sharedlun/member"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// StoragePoolConditionVolumeGroup is True on a shared pool whose node sees
// the space's volume group with the recorded UUID (docs/shared-lun.md 4.3).
const StoragePoolConditionVolumeGroup = "VolumeGroup"

// sharedRunnerInterval is how often the satellite looks at its shared
// pools to stand as a candidate for their spaces' coordinators.
const sharedRunnerInterval = 10 * time.Second

// wireSharedDefaults gives the shared-LUN fields their production values.
func wireSharedDefaults(cfg *Config) {
	if cfg.SharedLVM == nil {
		cfg.SharedLVM = &vg.Commands{Exec: cfg.Exec}
	}

	if cfg.SharedGuards == nil {
		cfg.SharedGuards = &attacher.Guards{}
	}

	if cfg.SharedDevices == nil {
		cfg.SharedDevices = &vg.SysfsDevices{Exec: cfg.Exec}
	}
}

// sharedMember is this satellite's view of the shared spaces.
func sharedMember(cfg *Config, cli member.Client) member.Member {
	return member.Member{
		Node: cfg.NodeName, Client: cli, LVM: cfg.SharedLVM, Devices: cfg.SharedDevices,
		Log: log.Log.WithName("shared-lun"),
	}
}

// writeSharedCapacity is writeCapacity for a pool of a shared kind: the
// node must see the space's volume group with the recorded UUID, or the
// pool is Faulty with the reason in its VolumeGroup condition. The
// capacity is the volume group's, as for a local LVM pool; it also proves
// the node sees it (4.4).
func (r *StoragePoolReconciler) writeSharedCapacity(ctx context.Context, pool *blockstoriov1alpha1.StoragePool) {
	logger := log.FromContext(ctx).WithValues("storagepool", pool.Name)

	m := sharedMember(&r.Config, r.Client)

	// Bounded, so a command of the space that hangs holds neither this
	// pass nor the next work of the pool worker, a probe of the pool
	// among it.
	state := r.sharedChecks.Check(ctx, pool.Spec.SharedSpaceID, r.Config.SharedCheckWait, func(ctx context.Context) member.PoolState {
		return m.CheckPool(ctx, pool.Spec.SharedSpaceID)
	})
	if state.Reason == member.ReasonNoAnswer {
		r.writeSharedUnknown(ctx, pool, state)

		return
	}

	cond := metav1.Condition{
		Type: StoragePoolConditionVolumeGroup, Status: metav1.ConditionTrue,
		Reason: "Matches", Message: "this node sees the shared space's volume group",
	}

	if state.Reason != "" {
		cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, state.Reason, state.Message
	}

	changed := meta.SetStatusCondition(&pool.Status.Conditions, cond)

	missing := state.Reason != ""

	if pool.Spec.ProviderKind == apiv1.StoragePoolKindSharedLVMQcow2 {
		signals, faulty := r.qsdSignals(ctx)
		for _, signal := range signals {
			r.noteHandover(pool, &signal)
			changed = meta.SetStatusCondition(&pool.Status.Conditions, signal) || changed
		}

		// A node whose qsd pod cannot serve qcow2 volumes is no place
		// for one: the pool is Faulty, and the placer passes it by.
		missing = missing || faulty
	}

	// A qcow2 pool takes snapshots as layers on the LUN; a raw pool takes
	// none (docs/shared-lun-snapshots.md 13.1, D16).
	snapshots := pool.Spec.ProviderKind == apiv1.StoragePoolKindSharedLVMQcow2

	if !changed && pool.Status.PoolMissing == missing && pool.Status.SupportsSnapshots == snapshots &&
		pool.Status.FreeCapacity == state.FreeKib && pool.Status.TotalCapacity == state.TotalKib {
		return
	}

	pool.Status.PoolMissing = missing
	pool.Status.FreeCapacity = state.FreeKib
	pool.Status.TotalCapacity = state.TotalKib
	pool.Status.SupportsSnapshots = snapshots

	err := r.Status().Update(ctx, pool)
	if err != nil {
		logger.Info("Status.Update for a shared pool", "err", err)
	}
}

// noteHandover emits a Warning on the pool when the QSDHandover
// condition turns to stuck, or names other volumes, so that the stop of
// the qsd rollout is seen where the operator looks.
func (r *StoragePoolReconciler) noteHandover(pool *blockstoriov1alpha1.StoragePool, next *metav1.Condition) {
	if next.Type != StoragePoolConditionQSDHandover || next.Reason != reasonHandoverStuck || r.Config.Recorder == nil {
		return
	}

	prev := meta.FindStatusCondition(pool.Status.Conditions, next.Type)
	if prev != nil && prev.Reason == next.Reason && prev.Message == next.Message {
		return
	}

	r.Config.Recorder.Eventf(pool, nil, corev1.EventTypeWarning, reasonHandoverStuck, "QSDHandover", "%s", next.Message)
}

// writeSharedUnknown records a pool check that has not returned: the
// VolumeGroup condition says Unknown and why, and the capacity and
// PoolMissing stay as the last check that answered left them.
func (r *StoragePoolReconciler) writeSharedUnknown(ctx context.Context, pool *blockstoriov1alpha1.StoragePool, state member.PoolState) {
	changed := meta.SetStatusCondition(&pool.Status.Conditions, metav1.Condition{
		Type: StoragePoolConditionVolumeGroup, Status: metav1.ConditionUnknown, Reason: state.Reason, Message: state.Message,
	})
	if !changed {
		return
	}

	err := r.Status().Update(ctx, pool)
	if err != nil {
		log.FromContext(ctx).Info("Status.Update for a shared pool", "storagepool", pool.Name, "err", err)
	}
}

// addSharedRunnables registers the shared spaces' runner and orphan
// sweep. The runner registers a node's reservation key only after the
// sweep cleared the mappings it may not hold (docs/shared-lun.md D44).
func addSharedRunnables(mgr manager.Manager, cfg *Config) error {
	swept := &member.Swept{}

	err := addSharedRunner(mgr, cfg, swept)
	if err != nil {
		return err
	}

	return addSharedSweep(mgr, cfg, swept)
}

// addSharedRunner registers the runnable that stands this node as a
// candidate for its shared spaces' coordinators.
func addSharedRunner(mgr manager.Manager, cfg *Config, swept *member.Swept) error {
	clientset, err := kubernetes.NewForConfig(mgr.GetConfig())
	if err != nil {
		return errors.Wrap(err, "coordination client for shared spaces")
	}

	runner := &member.Runner{
		Member:    sharedMember(cfg, mgr.GetClient()),
		Namespace: cfg.Namespace,
		Leases:    clientset.CoordinationV1(),
		Processes: coordinator.HostProcesses{},
		Timings:   coordinator.DefaultTimings(),
		BackupDir: coordinator.DefaultBackupDir,
		Interval:  sharedRunnerInterval,

		Reservations: reservation.BlockOpener{},
		Reader:       cfg.APIReader,
		Events:       cfg.Recorder,
		Swept:        swept,
		Wake:         make(chan struct{}, 1),
	}

	if pod := qsdClient(cfg); pod != nil {
		runner.Images = pod
	}

	if pod := qsdClient(cfg); pod != nil {
		path := &thin.Exporter{QSD: pod, Permits: permit.In(cfg.QSDStateDir)}
		runner.Thin = path
		runner.ThinState = path
	}

	err = mgr.Add(runner)
	if err != nil {
		return errors.Wrap(err, "add the shared-space runner")
	}

	// A reservation conflict in the kernel log runs the registration
	// check at once; without the log the period is the bound.
	watcher := &member.ConflictWatcher{
		Open: member.OpenKmsg, Names: runner.ConflictNames, Wake: runner.Wake, Log: runner.Log,
		Unwatched: runner.ConflictsUnwatched,
	}

	return errors.Wrap(mgr.Add(watcher), "add the reservation-conflict watcher")
}
