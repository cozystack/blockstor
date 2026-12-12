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
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	qsdclient "github.com/cozystack/blockstor/pkg/qsd/client"
	"github.com/cozystack/blockstor/pkg/qsd/dm"
	"github.com/cozystack/blockstor/pkg/qsd/permit"
	"github.com/cozystack/blockstor/pkg/qsd/server"
	"github.com/cozystack/blockstor/pkg/sharedlun/attacher"
	"github.com/cozystack/blockstor/pkg/sharedlun/member"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
)

// qsdClients holds one client per socket path. A client owns its
// connections to the pod, so one built per reconcile would leave an
// idle connection behind on every pass.
var qsdClients sync.Map //nolint:gochecknoglobals // one client per socket for the whole process

// qsdClient is the node's blockstor-qsd pod, or nil when the satellite
// was not given its state directory.
func qsdClient(cfg *Config) *qsdclient.Client {
	if cfg.QSDStateDir == "" {
		return nil
	}

	path := filepath.Join(cfg.QSDStateDir, server.SocketName)

	if c, ok := qsdClients.Load(path); ok {
		return c.(*qsdclient.Client) //nolint:forcetypeassert // the map holds only clients
	}

	c, _ := qsdClients.LoadOrStore(path, qsdclient.New(path))

	return c.(*qsdclient.Client) //nolint:forcetypeassert // the map holds only clients
}

// thinPath is the qcow2 data path of this node, or nil when qcow2
// volumes are not served here.
func thinPath(cfg *Config) attacher.Thin {
	pod := qsdClient(cfg)
	if pod == nil {
		return nil
	}

	return &thin.Exporter{QSD: pod, Permits: permit.In(cfg.QSDStateDir)}
}

// QSDChanges is the change feed of the node's qsd pod.
type QSDChanges interface {
	Changes(ctx context.Context, since uint64) (uint64, error)
}

// qsdRetry is how long the feed waits after the pod did not answer.
const qsdRetry = time.Second

// qsdTriggerBuffer is the capacity of the channel the feed wakes the
// shared replicas through.
const qsdTriggerBuffer = 64

// watchQSD wakes this node's shared replicas whenever the qsd pod says
// that something changed (docs/shared-lun-qcow2.md 9.3): a standby
// device armed, requests started waiting on it, a daemon gave the image
// up. The satellite then writes its report at once instead of on the
// next poll. It returns the runnable of the feed, or nil without a pod.
func (r *ResourceReconciler) watchQSD(bldr *builder.Builder) (*builder.Builder, func(context.Context) error) {
	pod := qsdClient(&r.Config)
	if pod == nil {
		return bldr, nil
	}

	trigger := make(chan event.GenericEvent, qsdTriggerBuffer)
	bldr = bldr.WatchesRawSource(source.Channel(trigger, &handler.EnqueueRequestForObject{}))

	return bldr, func(ctx context.Context) error {
		r.FollowQSD(ctx, pod, trigger)

		return nil
	}
}

// FollowQSD long-polls feed and sends every shared replica of this node
// to trigger on each change, until ctx ends.
func (r *ResourceReconciler) FollowQSD(ctx context.Context, feed QSDChanges, trigger chan<- event.GenericEvent) {
	logger := log.FromContext(ctx).WithName("qsd-changes")

	var seq uint64

	for ctx.Err() == nil {
		next, err := feed.Changes(ctx, seq)
		if err != nil {
			if ctx.Err() == nil {
				logger.V(1).Info("the qsd pod did not answer", "err", err.Error())

				select {
				case <-ctx.Done():
				case <-time.After(qsdRetry):
				}
			}

			continue
		}

		if next == seq {
			continue
		}

		seq = next

		r.wakeShared(ctx, trigger)
	}
}

// wakeShared sends every live shared replica of this node to trigger.
func (r *ResourceReconciler) wakeShared(ctx context.Context, trigger chan<- event.GenericEvent) {
	var list blockstoriov1alpha1.ResourceList

	err := r.List(ctx, &list)
	if err != nil {
		return
	}

	for i := range list.Items {
		res := &list.Items[i]
		if !naming.Same(res.Spec.NodeName, r.Config.NodeName) {
			continue
		}

		shared, err := r.sharedPoolOf(ctx, res)
		if err != nil || !shared {
			continue
		}

		select {
		case trigger <- event.GenericEvent{Object: res}:
		case <-ctx.Done():
			return
		}
	}
}

// sharedSweepInterval is how often the satellite looks for mappings of
// its shared spaces' LVs that nothing accounts for (D23).
const sharedSweepInterval = 30 * time.Second

// sharedAttacher is the attach side of this node for the shared pools.
func sharedAttacher(cli client.Client, cfg *Config) *attacher.Attacher {
	reader := cfg.APIReader
	if reader == nil {
		reader = cli
	}

	return &attacher.Attacher{
		Node: cfg.NodeName, Client: cli, Reader: reader, LVM: cfg.SharedLVM, Devices: cfg.SharedDevices,
		Exec: sharedExec(cfg), Thin: thinPath(cfg), DM: sharedMapper(cfg), Guards: cfg.SharedGuards,
		Log: log.Log.WithName("shared-attach"),
	}
}

// sharedMapper is the node's device-mapper for the teardown of a lost
// space; nil when the satellite has no runner.
func sharedMapper(cfg *Config) attacher.Mapper {
	if cfg.Exec == nil {
		return nil
	}

	return &dm.DM{Exec: cfg.Exec}
}

// sharedExec is the runner the attacher formats with; nil, and no
// format, when the satellite has none.
func sharedExec(cfg *Config) attacher.Runner {
	if cfg.Exec == nil {
		return nil
	}

	return cfg.Exec
}

// sharedPoolOf reports whether res is placed in a pool of a shared kind on
// this node. A replica of a shared pool never goes through the DRBD and
// local-storage apply chain: its mapping is the attacher's alone.
func (r *ResourceReconciler) sharedPoolOf(ctx context.Context, res *blockstoriov1alpha1.Resource) (bool, error) {
	pool, found, err := r.poolOf(ctx, res)

	return found && apiv1.IsSharedPoolKind(pool.Spec.ProviderKind), err
}

// poolOf is the replica's pool on this node; not found for a diskless
// replica or a pool this node does not have.
func (r *ResourceReconciler) poolOf(ctx context.Context, res *blockstoriov1alpha1.Resource) (*blockstoriov1alpha1.StoragePool, bool, error) {
	var pools blockstoriov1alpha1.StoragePoolList

	if res.Spec.StoragePool == "" {
		return &blockstoriov1alpha1.StoragePool{}, false, nil
	}

	err := r.List(ctx, &pools)
	if err != nil {
		return &blockstoriov1alpha1.StoragePool{}, false, errors.Wrap(err, "list storage pools")
	}

	idx := slices.IndexFunc(pools.Items, func(p blockstoriov1alpha1.StoragePool) bool {
		return naming.Same(p.Spec.NodeName, r.Config.NodeName) && naming.Same(p.Spec.PoolName, res.Spec.StoragePool)
	})
	if idx < 0 {
		return &blockstoriov1alpha1.StoragePool{}, false, nil
	}

	return &pools.Items[idx], true, nil
}

// reconcileShared syncs a live replica of a shared pool and looks again
// after attacher.Poll, since the open count and the LV size change
// without any object changing.
func (r *ResourceReconciler) reconcileShared(ctx context.Context, res *blockstoriov1alpha1.Resource) (ctrl.Result, error) {
	result, err := sharedAttacher(r.Client, &r.Config).Sync(ctx, res)
	if err != nil {
		return ctrl.Result{}, errors.Wrapf(err, "attach %s", res.Name)
	}

	return ctrl.Result{RequeueAfter: sharedRequeue(result)}, nil
}

// sharedRequeue is when to look at a live shared replica again: the
// attacher's own period when it asks for one, as for a thin volume whose
// growth requests and allocation travel through this poll (5.3), else
// attacher.Poll.
func sharedRequeue(result attacher.Result) time.Duration {
	if result.Requeue > 0 {
		return result.Requeue
	}

	return attacher.Poll
}

// deleteShared lets a replica of a shared pool go once nothing of it is
// mapped and its node is in no volume's attach.nodes or attach.releasing:
// the controller drains a release on the report this replica carries, so
// the replica stays until it has. The LV stays: it goes only with its
// SharedVolume (D12).
func (r *ResourceReconciler) deleteShared(ctx context.Context, res *blockstoriov1alpha1.Resource) (ctrl.Result, error) {
	result, err := sharedAttacher(r.Client, &r.Config).Sync(ctx, res)
	if err != nil {
		return ctrl.Result{}, errors.Wrapf(err, "detach %s", res.Name)
	}

	if !result.Released {
		return ctrl.Result{RequeueAfter: attacher.Poll}, nil
	}

	return r.releaseShared(ctx, res)
}

// deleteLostShared deletes a replica of a lost shared space: its
// mappings are taken down without LVM, and the finalizer goes once
// nothing of them is left (docs/storage-pool-lost.md 4.2).
func (r *ResourceReconciler) deleteLostShared(ctx context.Context, res *blockstoriov1alpha1.Resource) (ctrl.Result, error) {
	done, err := sharedAttacher(r.Client, &r.Config).TearDownLost(ctx, res)
	if err != nil {
		return ctrl.Result{}, errors.Wrapf(err, "tear down %s on a lost space", res.Name)
	}

	if !done {
		return ctrl.Result{RequeueAfter: attacher.Poll}, nil
	}

	return r.releaseShared(ctx, res)
}

// releaseShared removes the satellite's finalizer of a replica of a
// shared pool once nothing of it is mapped here.
func (r *ResourceReconciler) releaseShared(ctx context.Context, res *blockstoriov1alpha1.Resource) (ctrl.Result, error) {
	if !controllerutil.RemoveFinalizer(res, SatelliteResourceFinalizer) {
		return ctrl.Result{}, nil
	}

	return ctrl.Result{}, errors.Wrap(r.Update(ctx, res), "remove finalizer")
}

// enqueueForSharedVolume maps a SharedVolume to this node's replica of
// its definition: a change of attach is what the node acts on.
func (r *ResourceReconciler) enqueueForSharedVolume(_ context.Context, obj client.Object) []reconcile.Request {
	vol, ok := obj.(*blockstoriov1alpha1.SharedVolume)
	if !ok {
		return nil
	}

	return []reconcile.Request{{
		NamespacedName: client.ObjectKey{Name: naming.Key(vol.Spec.ResourceDefinition + "." + r.Config.NodeName)},
	}}
}

// sharedSweepUnswept counts, per space, the passes of the orphan sweep in
// a row that did not sweep it, skipped or failed: one that keeps
// growing is a node whose key waits on a sweep that never runs (D23).
//
//nolint:gochecknoglobals // Prometheus collectors are package-scoped by convention (pkg/rest/metrics.go).
var sharedSweepUnswept = promauto.With(metrics.Registry).NewGaugeVec(prometheus.GaugeOpts{
	Name: "blockstor_shared_sweep_unswept_passes",
	Help: "Passes of the orphan sweep in a row that did not sweep the shared space, skipped or failed.",
}, []string{"space"})

// sharedSweeper is what a pass of the orphan sweep runs.
type sharedSweeper interface {
	ReportLostLeftovers(ctx context.Context) error
	Sweep(ctx context.Context, spaceID string) error
}

// sweepShared is one pass of the orphan sweep over the shared spaces of
// node's pools. Only a pass that ran marks its space swept: a skipped or
// failed one leaves the space unmarked, and the node's key waits for a
// pass that ran (D23).
func sweepShared(ctx context.Context, c client.Reader, att sharedSweeper, node string, swept *member.Swept) {
	logger := log.Log.WithName("shared-sweep")

	var pools blockstoriov1alpha1.StoragePoolList

	err := c.List(ctx, &pools)
	if err != nil {
		return
	}

	// docs/storage-pool-lost.md 4.2: what this node still has of a lost
	// space, read from its own devices and records only.
	err = att.ReportLostLeftovers(ctx)
	if err != nil {
		logger.Info("report the leftovers of lost spaces", "err", err.Error())
	}

	seen := map[string]bool{}

	for i := range pools.Items {
		pool := &pools.Items[i]
		if !naming.Same(pool.Spec.NodeName, node) || !apiv1.IsSharedPoolKind(pool.Spec.ProviderKind) ||
			pool.Spec.SharedSpaceID == "" || seen[pool.Spec.SharedSpaceID] {
			continue
		}

		seen[pool.Spec.SharedSpaceID] = true

		err = att.Sweep(ctx, pool.Spec.SharedSpaceID)
		if err != nil {
			logger.Info("sweep", "space", pool.Spec.SharedSpaceID, "err", err.Error())
			sharedSweepUnswept.WithLabelValues(pool.Spec.SharedSpaceID).Inc()

			continue
		}

		sharedSweepUnswept.WithLabelValues(pool.Spec.SharedSpaceID).Set(0)
		swept.Mark(pool.Spec.SharedSpaceID)
	}
}

// addSharedSweep registers the orphan sweep of D23. Runnables start once
// the caches synced; every kill rests on a direct read on top of that.
func addSharedSweep(mgr manager.Manager, cfg *Config, swept *member.Swept) error {
	att := sharedAttacher(mgr.GetClient(), cfg)

	runnable := manager.RunnableFunc(func(ctx context.Context) error {
		ticker := time.NewTicker(sharedSweepInterval)
		defer ticker.Stop()

		for {
			sweepShared(ctx, mgr.GetClient(), att, cfg.NodeName, swept)

			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
			}
		}
	})

	return errors.Wrap(mgr.Add(runnable), "add the shared sweep")
}
