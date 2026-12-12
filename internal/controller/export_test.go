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
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
)

// MergeTimedOut counts a timeout of m's wait for its base's extension
// at now, as an earlier reconcile would have.
func (r *SharedMergeReconciler) MergeTimedOut(m *layer.Merge, now time.Time) {
	r.extension.TimedOut(m, now)
}

// EnqueueResourcesForRD exposes the internal RD-watch fan-out for
// the *_test.go suite. Pure forward; the production wiring (in
// SetupWithManager) keeps using the unexported method.
func (r *ResourceReconciler) EnqueueResourcesForRD(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.enqueueResourcesForRD(ctx, obj)
}

// EnqueueSiblings exposes the internal sibling fan-out for tests.
func (r *ResourceReconciler) EnqueueSiblings(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.enqueueSiblings(ctx, obj)
}

// ResourceUpdateCarriesChange exposes the Resource watch filter the
// controller applies to updates, so tests can pin which writes reach it.
func ResourceUpdateCarriesChange(oldObj, newObj client.Object) bool {
	return resourceUpdateCarriesChange(oldObj, newObj)
}

// EnqueueRDForResource exposes the RD-side parent lookup for tests.
// Production wiring stays unexported via SetupWithManager.
func (r *ResourceDefinitionReconciler) EnqueueRDForResource(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.enqueueRDForResource(ctx, obj)
}

// EnqueueRDsForNode exposes the Bug-386 Node-watch fan-out for tests.
// Production wiring stays unexported via SetupWithManager. Pins the
// "node flag toggle re-enqueues every RD" contract that recreates a
// collapsed tiebreaker after `linstor n rst`.
func (r *ResourceDefinitionReconciler) EnqueueRDsForNode(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.enqueueRDsForNode(ctx, obj)
}

// NodeHasDrainFlag exposes the EVICTED/LOST flag-set probe the Bug-386
// Node-watch predicate uses to decide whether a Node event is a drain
// transition worth re-enqueueing RDs for.
func NodeHasDrainFlag(n *blockstoriov1alpha1.Node) bool {
	return nodeHasDrainFlag(n)
}

// AlreadyExists exposes the wrapped-error keyword check the RD
// reconciler uses to tolerate kube-apiserver "already exists"
// races. Tests pin both the positive and the false-positive paths.
func AlreadyExists(err error) bool {
	return alreadyExists(err)
}

// ResolveEffectiveProps exposes the four-tier prop resolver: cluster
// ControllerProps → RG → RD → Resource. Tests pin each tier and the
// soft-fail-on-missing-RG path.
func (r *ResourceReconciler) ResolveEffectiveProps(ctx context.Context, target *blockstoriov1alpha1.Resource, rd *blockstoriov1alpha1.ResourceDefinition) (map[string]string, error) {
	return r.resolveEffectiveProps(ctx, target, rd)
}

// FirstAvailablePool exposes the auto-diskful pool selector so the
// test suite can pin its diskless-skip + node-filter rules.
func (r *ResourceReconciler) FirstAvailablePool(ctx context.Context, nodeName string) (string, error) {
	return r.firstAvailablePool(ctx, nodeName)
}

// IsAutoTieBreakerEnabled exposes the prop-driven default for the
// auto-quorum-tiebreaker logic. The default is on; an explicit
// "false" override (case-insensitive) is the only way to disable it.
func IsAutoTieBreakerEnabled(rd *blockstoriov1alpha1.ResourceDefinition) bool {
	return isAutoTieBreakerEnabled(rd)
}

// SetQuorum exposes the conflict-retry quorum prop writer for tests.
func (r *ResourceDefinitionReconciler) SetQuorum(ctx context.Context, rd *blockstoriov1alpha1.ResourceDefinition, value string) error {
	return r.setQuorum(ctx, rd, value)
}

// LookupRD exposes the soft-fail RD fetcher. Tests pin the
// (nil, nil) return on NotFound so the dispatcher can still set up
// connection state when the RD is being deleted concurrently.
func (r *ResourceReconciler) LookupRD(ctx context.Context, name string) (*blockstoriov1alpha1.ResourceDefinition, error) {
	return r.lookupRD(ctx, name)
}

// PtrEqI32 exposes the nil-aware *int32 equality helper. Tests pin
// every branch of the three-way nil check so a refactor that flipped
// the nil-vs-non-nil case wouldn't silently make ID-equality tests
// always-false (which would trigger spurious Status updates on
// every reconcile).
func PtrEqI32(a, b *int32) bool {
	return ptrEqI32(a, b)
}

// RangeProp exposes the Node-range resolver the per-node port and
// minor allocators use. Tests pin the four-tier fallback (missing
// node → defaults; typed pointer set → wins; legacy Props key set
// → falls through; bad format → error) without spinning up the
// full allocator path. Backwards-compat shim for the existing
// test signature: this wrapper resolves typed via the legacy
// Props-key path so old tests keep working without rewriting.
func (r *ResourceReconciler) RangeProp(ctx context.Context, nodeName, prop string, defLow, defHigh int32) (int32, int32, error) {
	return r.nodeRange(ctx, nodeName,
		func(*blockstoriov1alpha1.NodeSpec) *blockstoriov1alpha1.PortRange { return nil },
		prop, defLow, defHigh)
}

// RangePropWithClusterFallback exposes the cluster-scope-aware
// resolver behind the port/minor allocators. Tests pin the
// extra tier (ControllerConfig.Spec.ExtraProps[clusterProp])
// between the per-node fallback and the compiled-in default
// for scenario 3.W05.
func (r *ResourceReconciler) RangePropWithClusterFallback(ctx context.Context, nodeName, legacyProp, clusterProp string, defLow, defHigh int32) (int32, int32, error) {
	return r.nodeRangeWithClusterFallback(ctx, nodeName,
		func(*blockstoriov1alpha1.NodeSpec) *blockstoriov1alpha1.PortRange { return nil },
		legacyProp, clusterProp, defLow, defHigh)
}

// QuorumPolicy exposes upstream-LINSTOR's isQuorumFeasible
// decision: 2 diskful + ≥1 diskless OR ≥3 diskful → majority,
// else off. Tests pin every (diskful, diskless) combination.
func QuorumPolicy(diskful, diskless int) string {
	return quorumPolicy(diskful, diskless)
}

// SplitByDiskless exposes the disk-class partitioner the quorum
// helper feeds. A regression that swapped which slice a Resource
// lands in would silently flip the quorum decision for every RD.
func SplitByDiskless(replicas []apiv1.Resource) ([]apiv1.Resource, []apiv1.Resource) {
	return splitByDiskless(replicas)
}

// FilterTieBreaker exposes the TIE_BREAKER subset filter — pins
// "regular diskless mixed with witnesses" → only-witnesses shape
// the witness-create / witness-remove decision relies on.
func FilterTieBreaker(diskless []apiv1.Resource) []apiv1.Resource {
	return filterTieBreaker(diskless)
}

// PickTiebreakerNode exposes the witness-node selector for tests.
// Production wiring stays unexported via createWitness.
func (r *ResourceDefinitionReconciler) PickTiebreakerNode(ctx context.Context, hostingReplica map[string]bool) (string, error) {
	return r.pickTiebreakerNode(ctx, hostingReplica)
}

// PickTiebreakerNodeForRD exposes the Bug-261-defended selector
// (re-probes the store for diskful Resources of the RD and excludes
// their nodes unconditionally). Pinned via the bug 261 tests so the
// defense-in-depth contract — "never pick a diskful node, even on a
// stale hostingReplica snapshot" — doesn't quietly regress.
func (r *ResourceDefinitionReconciler) PickTiebreakerNodeForRD(
	ctx context.Context,
	rdName string,
	hostingReplica map[string]bool,
) (string, error) {
	return r.pickTiebreakerNodeForRD(ctx, rdName, hostingReplica)
}

// IsDisabledNode exposes the EVICTED/LOST flag check used by both
// the placer and the RD-level tiebreaker path. Pins the "drain
// signal" flag set so the witness path doesn't pin a dying node.
func IsDisabledNode(node *apiv1.Node) bool {
	return isDisabledNode(node)
}

// RemoveWitnesses exposes the witness-cleanup helper for tests.
// Production wiring stays unexported via applyWitnessDecision.
func (r *ResourceDefinitionReconciler) RemoveWitnesses(ctx context.Context, rdName string, witnesses []apiv1.Resource) error {
	return r.removeWitnesses(ctx, rdName, witnesses)
}

// ApplyWitnessDecision exposes the witness create-or-remove gate
// for tests. Pinning the want=true/witnesses=0 → create branch and
// the want=false/witnesses>0 → remove branch keeps the auto-quorum
// reconcile logic from drifting.
func (r *ResourceDefinitionReconciler) ApplyWitnessDecision(
	ctx context.Context,
	rd *blockstoriov1alpha1.ResourceDefinition,
	replicas, diskless, witness []apiv1.Resource,
	wantWitness bool,
) ([]apiv1.Resource, error) {
	return r.applyWitnessDecision(ctx, rd, replicas, diskless, witness, wantWitness)
}

// EnsureTiebreaker exposes the full ensure-tiebreaker pipeline
// (decision + quorum prop write) for tests. The wired-up version
// fires from RD reconcile; tests pin the boundary cases (witness
// auto-add on 2-replica, quorum off on 1-replica, quorum majority
// on 3-replica) without reconstructing the full Reconcile call.
func (r *ResourceDefinitionReconciler) EnsureTiebreaker(ctx context.Context, rd *blockstoriov1alpha1.ResourceDefinition) error {
	return r.ensureTiebreaker(ctx, rd)
}

// IsTiebreakerSuppressed exposes the suppression-window helper for
// tests. The reconciler honours the stamped deadline so a recent
// `linstor r d <tiebreaker>` doesn't get immediately undone by the
// next reconcile.
func IsTiebreakerSuppressed(rd *blockstoriov1alpha1.ResourceDefinition) bool {
	return isTiebreakerSuppressed(rd)
}

// IsKeepTiebreakerActive exposes the operator-intent override helper
// for tests. Mirrors the IsTiebreakerSuppressed pattern: tests can
// assert both that the helper reads the annotation and that the
// reconciler honours the deadline window.
func IsKeepTiebreakerActive(rd *blockstoriov1alpha1.ResourceDefinition) bool {
	return isKeepTiebreakerActive(rd)
}

// IsAutoQuorumDisabled exposes the auto-quorum opt-out gate for
// tests. Scenario 7.W01 pins both the disabled-and-skip path and
// the default-enabled passthrough.
func IsAutoQuorumDisabled(rd *blockstoriov1alpha1.ResourceDefinition) bool {
	return isAutoQuorumDisabled(rd)
}

// AutoTiebreakerSuppressedUntilAnnotation exposes the annotation
// key for tests so a regression that renamed the key on one side
// would fail to compile here.
const AutoTiebreakerSuppressedUntilAnnotation = apiv1.AutoTiebreakerSuppressedUntilAnnotation

// KeepTiebreakerUntilAnnotation exposes the operator-intent
// annotation key for tests. Same compile-time-rename guard as the
// suppression key above.
const KeepTiebreakerUntilAnnotation = apiv1.KeepTiebreakerUntilAnnotation

// RDReconcileRequeue exposes the RD reconciler's periodic requeue.
const RDReconcileRequeue = rdReconcileRequeue

// CurrentDiskfulTarget exposes the evacuation drain target for tests.
func (r *NodeReconciler) CurrentDiskfulTarget(ctx context.Context, rdName, evictedNode string) (int, error) {
	return r.currentDiskfulTarget(ctx, rdName, evictedNode)
}
