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
	"slices"
	"strconv"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/conflict"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
)

// AutoDiskfulReconciler implements the `DrbdOptions/auto-diskful=<minutes>`
// timer (scenario 7.W03 — UG9 §"Auto-diskful and related options",
// lines 4349-4425). It complements the existing
// ResourceReconciler.maybeAutoDiskful path: the existing path promotes a
// DISKLESS replica that has already been observed InUse on its node; this
// reconciler covers the cluster-scope timer for the dual case — refilling
// a diskful-replica deficit (count < SelectFilter.PlaceCount) when an
// UpToDate peer has been missing for >= N minutes.
//
// Algorithm on each RD reconcile:
//
//  1. Resolve the effective auto-diskful minutes from the
//     Controller → RG → RD hierarchy (lower scope wins). A
//     non-positive / unparseable value disables the feature at that
//     scope; the resolver falls back to the next layer.
//  2. Count diskful replicas (no DISKLESS flag) and the non-tiebreaker
//     diskless candidates. Pull the target PlaceCount from the RG
//     SelectFilter. RDs with no RG, no place_count or count >= target
//     short-circuit to no-op + annotation strip.
//  3. On first observation of a deficit, stamp the deadline annotation
//     `blockstor.org/auto-diskful-deadline = now + N minutes` and
//     requeue at that time. Subsequent reconciles before the deadline
//     fire are no-ops (the stamp survives across reconciles via the
//     CRD annotation).
//  4. Once the wall clock crosses the deadline, pick the first
//     non-tiebreaker DISKLESS candidate sitting on a node that exposes
//     a non-diskless storage pool, then strip the DISKLESS flag and
//     stamp Spec.StoragePool — the same toggle-disk shape the REST
//     `linstor r td <node> <rd>` handler writes (scenario 4.W22).
//     The annotation is stripped so a re-run after the next deficit
//     starts a fresh timer.
//
// Strictly additive against existing replicas — the reconciler never
// deletes a diskful replica; the `auto-diskful-allow-cleanup` half of
// the upstream feature (excess-Secondary trim) is left as follow-up.
type AutoDiskfulReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	// Store is the shared blockstor store. Used for replica /
	// ControllerProps / RG lookups so the timer reads the same data
	// path the REST handlers write.
	Store store.Store

	// Now is the wall-clock provider. Production wires
	// `time.Now`; tests override it so the deadline transition can
	// be exercised without a real sleep. Nil defaults to time.Now.
	Now func() time.Time

	// conflicts retries a pass that lost an optimistic-concurrency
	// race and counts such races per object.
	conflicts conflict.Retrier
}

// +kubebuilder:rbac:groups=blockstor.org,resources=resourcedefinitions,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=blockstor.org,resources=resources,verbs=get;list;watch;update;patch

// Reconcile runs one pass and retries one that lost an
// optimistic-concurrency race instead of reporting it as an error;
// see conflict.Retrier.
func (r *AutoDiskfulReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return r.conflicts.Reconcile(ctx, req, r.ReconcilePass)
}

// ReconcilePass drives the auto-diskful timer for one ResourceDefinition.
// The body is intentionally thin: configuration, deficit-evaluation,
// and timer-state branches are each one helper so the funlen budget
// + the per-step early returns stay readable.
func (r *AutoDiskfulReconciler) ReconcilePass(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.Store == nil {
		return ctrl.Result{}, nil
	}

	rd, err := r.Store.ResourceDefinitions().Get(ctx, req.Name)
	if err != nil {
		// RD already gone; nothing to time.
		return ctrl.Result{}, nil //nolint:nilerr // RD-not-found is success — caller doesn't requeue
	}

	minutes, placeCount, skip, err := r.evaluateConfig(ctx, &rd)
	if err != nil {
		return ctrl.Result{}, err
	}

	if skip {
		return ctrl.Result{}, r.stripDeadlineIfPresent(ctx, &rd)
	}

	replicas, err := r.Store.Resources().ListByDefinition(ctx, rd.Name)
	if err != nil {
		return ctrl.Result{}, err
	}

	// A definition in a shared pool has no disk to add: its replicas
	// attach the space's one copy (docs/shared-lun.md 10.3).
	shared, err := definitionInSharedPool(ctx, r.Store, rd.Name)
	if err != nil {
		return ctrl.Result{}, err
	}

	if shared {
		return ctrl.Result{}, r.stripDeadlineIfPresent(ctx, &rd)
	}

	disabled, err := r.disabledNodeSet(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}

	diskful, candidates := splitDiskfulAndCandidates(replicas, disabled)

	if int32(len(diskful)) >= placeCount { //nolint:gosec // len of an in-memory slice fits int32
		// Cluster is back at full diskful health — clear the timer.
		return ctrl.Result{}, r.stripDeadlineIfPresent(ctx, &rd)
	}

	return r.handleDeficit(ctx, &rd, deficit{
		minutes:      minutes,
		placeCount:   placeCount,
		diskfulCount: len(diskful),
		candidates:   candidates,
	})
}

// deficit packages the numbers handleDeficit needs so the helper's
// signature stays under the parameter-count linter without resorting
// to package-level mutable state.
type deficit struct {
	minutes      int
	placeCount   int32
	diskfulCount int
	candidates   []apiv1.Resource
}

// evaluateConfig resolves the auto-diskful minutes and the parent-RG
// place_count. skip=true means "feature off or no target" — the caller
// strips any stale deadline and exits.
func (r *AutoDiskfulReconciler) evaluateConfig(ctx context.Context, rd *apiv1.ResourceDefinition) (int, int32, bool, error) {
	minutes, err := r.resolveAutoDiskfulMinutes(ctx, rd)
	if err != nil {
		return 0, 0, true, err
	}

	if minutes <= 0 {
		return 0, 0, true, nil
	}

	placeCount, ok := r.placeCountForRD(ctx, rd)
	if !ok || placeCount <= 0 {
		return 0, 0, true, nil
	}

	return minutes, placeCount, false, nil
}

// handleDeficit implements the three timer states: arm, wait, fire.
// Extracted so Reconcile stays under the funlen budget while the
// per-state logging + requeue shapes stay close together.
func (r *AutoDiskfulReconciler) handleDeficit(ctx context.Context, rd *apiv1.ResourceDefinition, d deficit) (ctrl.Result, error) {
	log := logf.FromContext(ctx).WithValues("rd", rd.Name)
	now := r.now()

	deadline, hasDeadline := readDeadline(rd)

	if !hasDeadline {
		newDeadline := now.Add(time.Duration(d.minutes) * time.Minute)

		log.Info("auto-diskful: deficit observed, arming timer",
			"diskful", d.diskfulCount,
			"place_count", d.placeCount,
			"minutes", d.minutes,
			"deadline", newDeadline.Format(time.RFC3339))

		err := r.stampDeadline(ctx, rd, newDeadline)
		if err != nil {
			return ctrl.Result{}, err
		}

		return ctrl.Result{RequeueAfter: time.Duration(d.minutes) * time.Minute}, nil
	}

	if now.Before(deadline) {
		return ctrl.Result{RequeueAfter: deadline.Sub(now)}, nil
	}

	promoted, err := r.promoteOne(ctx, rd, d.candidates)
	if err != nil {
		return ctrl.Result{}, err
	}

	if !promoted {
		log.Info("auto-diskful: deadline fired but no viable candidate",
			"diskful", d.diskfulCount,
			"place_count", d.placeCount,
			"candidates", len(d.candidates))

		return ctrl.Result{RequeueAfter: time.Minute}, nil
	}

	return ctrl.Result{}, r.stripDeadlineIfPresent(ctx, rd)
}

// resolveAutoDiskfulMinutes walks the Controller → RG → RD hierarchy
// and returns the lowest-scope positive value. A non-positive /
// unparseable value at any scope is treated as "not set at this
// scope" — the resolver falls through. Returns 0 when the feature
// isn't configured anywhere.
func (r *AutoDiskfulReconciler) resolveAutoDiskfulMinutes(ctx context.Context, rd *apiv1.ResourceDefinition) (int, error) {
	// RD wins.
	if m, ok := parsePositiveMinutes(rd.Props[apiv1.AutoDiskfulPropKey]); ok {
		return m, nil
	}

	// RG next.
	if rd.ResourceGroupName != "" {
		rg, err := r.Store.ResourceGroups().Get(ctx, rd.ResourceGroupName)
		if err == nil {
			if m, ok := parsePositiveMinutes(rg.Props[apiv1.AutoDiskfulPropKey]); ok {
				return m, nil
			}
		}
	}

	// Cluster fallback.
	ctrlProps, err := r.Store.ControllerProps().Get(ctx)
	if err != nil {
		return 0, err
	}

	if m, ok := parsePositiveMinutes(ctrlProps[apiv1.AutoDiskfulPropKey]); ok {
		return m, nil
	}

	return 0, nil
}

// placeCountForRD pulls the target replica count from the RD's parent
// RG SelectFilter. An RD without an RG has no target; the second
// return value reflects "found" so the caller can no-op cleanly
// without confusing "0" with "not configured".
func (r *AutoDiskfulReconciler) placeCountForRD(ctx context.Context, rd *apiv1.ResourceDefinition) (int32, bool) {
	if rd.ResourceGroupName == "" {
		return 0, false
	}

	rg, err := r.Store.ResourceGroups().Get(ctx, rd.ResourceGroupName)
	if err != nil {
		// Soft-fail: RG might be deleting concurrently; the next
		// reconcile retries.
		return 0, false
	}

	return int32(rg.SelectFilter.PlaceCount), true
}

// promoteOne picks the first non-tiebreaker DISKLESS replica that
// sits on a node with a non-diskless storage pool and flips it to
// diskful. Mirrors the upstream `linstor r td <node> <rd>` shape:
// drop DISKLESS, stamp Spec.StoragePool. Returns false when no
// viable candidate exists so the caller can keep the timer armed
// for a later retry.
func (r *AutoDiskfulReconciler) promoteOne(ctx context.Context, rd *apiv1.ResourceDefinition, candidates []apiv1.Resource) (bool, error) {
	for i := range candidates {
		pool, err := r.firstAvailablePool(ctx, candidates[i].NodeName)
		if err != nil {
			return false, err
		}

		if pool == "" {
			continue
		}

		fresh, err := r.Store.Resources().Get(ctx, rd.Name, candidates[i].NodeName)
		if err != nil {
			// Replica disappeared between List and Get — try the
			// next candidate rather than fail the whole pass.
			continue
		}

		fresh.Flags = slices.DeleteFunc(fresh.Flags,
			func(s string) bool { return s == apiv1.ResourceFlagDiskless })

		if fresh.Props == nil {
			fresh.Props = map[string]string{}
		}

		fresh.Props["StorPoolName"] = pool

		err = r.Store.Resources().Update(ctx, &fresh)
		if err != nil {
			return false, err
		}

		logf.FromContext(ctx).Info("auto-diskful: promoted diskless replica",
			"rd", rd.Name,
			"node", fresh.NodeName,
			"pool", pool)

		return true, nil
	}

	return false, nil
}

// firstAvailablePool mirrors the helper on ResourceReconciler but
// scoped to the cluster-store path (the controller uses the same
// in-memory + K8s-backed Store). Skips diskless-provider pools and
// pools of a shared kind.
func (r *AutoDiskfulReconciler) firstAvailablePool(ctx context.Context, nodeName string) (string, error) {
	return promotionPool(ctx, r.Store, nodeName)
}

// stampDeadline writes the deadline annotation back through the K8s
// CRD path so the next reconcile (potentially a fresh
// process / pod / restart) re-reads the same wall-clock target rather
// than starting a brand-new timer. Tests using the in-memory store
// short-circuit through the K8s-typed CRD update by going through
// the Store.ResourceDefinitions().Update path the rest of the
// reconciler relies on.
func (r *AutoDiskfulReconciler) stampDeadline(ctx context.Context, rd *apiv1.ResourceDefinition, deadline time.Time) error {
	// Try the CRD path first (production wiring). When the Client
	// is nil (unit tests using in-memory store only), fall back to
	// the Store path which round-trips the annotation through the
	// same surface the K8s store would.
	if r.stampDeadlineViaCRD(ctx, rd.Name, deadline) {
		return nil
	}

	if rd.Annotations == nil {
		rd.Annotations = map[string]string{}
	}

	rd.Annotations[apiv1.AutoDiskfulDeadlineAnnotation] = deadline.Format(time.RFC3339)

	return r.Store.ResourceDefinitions().Update(ctx, rd)
}

// stampDeadlineViaCRD updates the annotation through the typed K8s
// CRD client. Returns true on success; any failure (no Client, Get
// error, Update error) yields false so the caller falls back to the
// Store path.
func (r *AutoDiskfulReconciler) stampDeadlineViaCRD(ctx context.Context, rdName string, deadline time.Time) bool {
	if r.Client == nil {
		return false
	}

	var crd blockstoriov1alpha1.ResourceDefinition
	if err := r.Get(ctx, client.ObjectKey{Name: naming.Key(rdName)}, &crd); err != nil {
		return false
	}

	if crd.Annotations == nil {
		crd.Annotations = map[string]string{}
	}

	crd.Annotations[apiv1.AutoDiskfulDeadlineAnnotation] = deadline.Format(time.RFC3339)

	return r.Update(ctx, &crd) == nil
}

// stripDeadlineIfPresent is a no-op when the annotation isn't set,
// so the dominant "cluster healthy" path stays write-free.
func (r *AutoDiskfulReconciler) stripDeadlineIfPresent(ctx context.Context, rd *apiv1.ResourceDefinition) error {
	if _, ok := rd.Annotations[apiv1.AutoDiskfulDeadlineAnnotation]; !ok {
		return nil
	}

	if r.stripDeadlineViaCRD(ctx, rd.Name) {
		return nil
	}

	delete(rd.Annotations, apiv1.AutoDiskfulDeadlineAnnotation)

	return r.Store.ResourceDefinitions().Update(ctx, rd)
}

// stripDeadlineViaCRD deletes the annotation through the typed K8s
// CRD client. Returns true on success or when the annotation is
// already absent on the CRD; any failure yields false so the caller
// falls back to the Store path.
func (r *AutoDiskfulReconciler) stripDeadlineViaCRD(ctx context.Context, rdName string) bool {
	if r.Client == nil {
		return false
	}

	var crd blockstoriov1alpha1.ResourceDefinition
	if err := r.Get(ctx, client.ObjectKey{Name: naming.Key(rdName)}, &crd); err != nil {
		return false
	}

	if _, present := crd.Annotations[apiv1.AutoDiskfulDeadlineAnnotation]; !present {
		return true
	}

	delete(crd.Annotations, apiv1.AutoDiskfulDeadlineAnnotation)

	return r.Update(ctx, &crd) == nil
}

// now defers to the injected clock or wall time. The injection point
// is the test seam — production never sets Now.
func (r *AutoDiskfulReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}

	return time.Now()
}

// splitDiskfulAndCandidates partitions an RD's replicas.
//
// A replica sitting on a disabled (EVICTED/LOST) node is dropped from
// BOTH buckets: it must not be counted as a live diskful (Bug 390 #2 —
// otherwise the deficit from the lost node is masked and the timer
// never arms), and it must not be selected as a promotion candidate
// (Bug 390 #4 — promoting onto a draining/gone node re-creates diskful
// storage where the operator is trying to drain). This mirrors the
// placer's countDiskfulReplicas / disabledNodes gating.
//
// Diskful is "no DISKLESS flag and not INACTIVE". An INACTIVE replica
// (`drbdadm down`) serves no I/O and must not satisfy place_count for
// auto-repair purposes (Bug 390 #3 — same miscount class Bug 387 fixed
// at the tiebreaker entry).
//
// Candidates are active, non-disabled diskless replicas without the
// TIE_BREAKER flag — promoting a witness defeats its sole purpose
// (network presence for quorum) and would burn storage on what's
// supposed to be a free vote.
func splitDiskfulAndCandidates(replicas []apiv1.Resource, disabled map[string]struct{}) ([]apiv1.Resource, []apiv1.Resource) {
	var (
		diskful    []apiv1.Resource
		candidates []apiv1.Resource
	)

	for i := range replicas {
		if _, off := disabled[naming.Key(replicas[i].NodeName)]; off {
			// Replica on an EVICTED/LOST node — treat as absent.
			continue
		}

		if slices.Contains(replicas[i].Flags, apiv1.ResourceFlagInactive) {
			// `drbdadm down` — serves no I/O, never counts toward
			// place_count and is not a promotion candidate.
			continue
		}

		if !slices.Contains(replicas[i].Flags, apiv1.ResourceFlagDiskless) {
			diskful = append(diskful, replicas[i])

			continue
		}

		if slices.Contains(replicas[i].Flags, apiv1.ResourceFlagTieBreaker) {
			continue
		}

		candidates = append(candidates, replicas[i])
	}

	return diskful, candidates
}

// disabledNodeSet returns the EVICTED/LOST nodes as a set keyed by CR name,
// reusing the shared isDisabledNode predicate (defined alongside the
// RD-controller tiebreaker path) so auto-diskful gates on exactly the
// same disabled-node definition the placer uses. Eviction is the
// operator's drain signal: a replica on such a node must not be counted
// as live, and must never be a promotion target.
func (r *AutoDiskfulReconciler) disabledNodeSet(ctx context.Context) (map[string]struct{}, error) {
	nodes, err := r.Store.Nodes().List(ctx)
	if err != nil {
		return nil, err
	}

	out := make(map[string]struct{}, len(nodes))

	for i := range nodes {
		if isDisabledNode(&nodes[i]) {
			out[naming.Key(nodes[i].Name)] = struct{}{}
		}
	}

	return out, nil
}

// parsePositiveMinutes accepts the upstream-LINSTOR property shape:
// an integer-as-string in minutes. Anything that fails to parse or
// is <= 0 returns (0, false) so the resolver treats the scope as
// "unset" and falls through to the next layer.
func parsePositiveMinutes(s string) (int, bool) {
	if s == "" {
		return 0, false
	}

	n, err := strconv.Atoi(s)
	if err != nil || n <= 0 {
		return 0, false
	}

	return n, true
}

// parseNonNegativeMinutes is the zero-permitting sibling of
// parsePositiveMinutes for knobs where 0 is a legal explicit value —
// upstream LINSTOR accepts `BalanceResourcesGracePeriod 0` as "no
// grace window". Negative values and garbage still return
// (0, false) so the resolver falls back to the default.
func parseNonNegativeMinutes(s string) (int, bool) {
	if s == "" {
		return 0, false
	}

	n, err := strconv.Atoi(s)
	if err != nil || n < 0 {
		return 0, false
	}

	return n, true
}

// readDeadline pulls the stamped wall-clock deadline off the RD's
// annotations. Bad / unparseable values are treated as "not set" so
// a hand-edited annotation can't permanently disarm or wedge the
// timer.
func readDeadline(rd *apiv1.ResourceDefinition) (time.Time, bool) {
	if rd.Annotations == nil {
		return time.Time{}, false
	}

	raw, ok := rd.Annotations[apiv1.AutoDiskfulDeadlineAnnotation]
	if !ok || raw == "" {
		return time.Time{}, false
	}

	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, false
	}

	return t, true
}

// SetupWithManager wires the reconciler against RD CRD watches.
// Each Resource event also fans out to the parent RD so a fresh
// replica delete (which causes the deficit) triggers a timer-arm
// pass without waiting for the periodic sync.
func (r *AutoDiskfulReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&blockstoriov1alpha1.ResourceDefinition{}).
		Named("auto-diskful").
		Complete(r)
}
