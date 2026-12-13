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

package k8s

import (
	"context"
	"sort"

	"github.com/cockroachdb/errors"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
)

// Upstream LINSTOR's StoragePool.State enumerates "Ok" / "Faulty" / "Error";
// blockstor only emits the first two today (PoolMissing → Faulty, else Ok).
const (
	storagePoolStateOk     = "Ok"
	storagePoolStateFaulty = "Faulty"
)

// storagePools implements store.StoragePoolStore against the StoragePool CRD.
type storagePools struct {
	c ctrlclient.Client

	// apiReader is the manager's direct, uncached reader. The node-scoped
	// listing uses it for the reason its Resource sibling does: `node
	// delete` is refused on this answer and cascades away what it names, so
	// a pool the read misses is one left pointing at a node that is gone.
	apiReader ctrlclient.Reader
}

// crdName encodes the (pool, node) composite key into a single CRD name.
// LINSTOR accepts mixed-case names that k8s would rejected, so the result
// is run through Name() to slugify when needed.
//
// The order is `<pool>.<node>` — matches Resource (`<rd>.<node>`) and
// the CRD-level CEL rule `self.metadata.name == self.spec.poolName +
// '.' + self.spec.nodeName`. Any helper or test that builds the name
// by hand must use the same order; mismatched orders will be rejected
// by the apiserver on Create with a CEL validation error.
//
// IMPORTANT: blockstor's StoragePool CRDs may still carry an operator-
// chosen metadata.name (e.g. piraeus's "zfs-thin-w3" produced via
// `kubectl apply -f`) that does NOT follow this convention. The (node,
// pool) identity is anchored in Spec.NodeName + Spec.PoolName, not the
// CRD name. crdName() is authoritative for OUR own Create path (so
// newly-created pools land predictably AND satisfy CEL), but per-key
// reads/writes (Get/Delete/Update/SetCapacity) must resolve through
// resolveCRDName() to honour operator-managed CRDs. See Bug 55.
func crdName(node, pool string) string {
	return Name(pool + "." + node)
}

// poolIs reports whether crd is pool on node. A pool keeps the node
// spelling it was created with, and a caller may ask in another one (a
// replica's spec carries the node's CR name), so the node is compared the
// way the store addresses it: Node-1 and node-1 are one node.
func poolIs(crd *crdv1alpha1.StoragePool, node, pool string) bool {
	return crd.Spec.PoolName == pool && naming.Same(crd.Spec.NodeName, node)
}

// List returns every StoragePool CRD as a wire-shape value, sorted by
// (node, pool).
func (s *storagePools) List(ctx context.Context) ([]apiv1.StoragePool, error) {
	var crdList crdv1alpha1.StoragePoolList

	err := s.c.List(ctx, &crdList)
	if err != nil {
		return nil, errors.Wrap(err, "list StoragePool CRDs")
	}

	out := make([]apiv1.StoragePool, 0, len(crdList.Items))
	for i := range crdList.Items {
		out = append(out, crdToWireStoragePool(&crdList.Items[i]))
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].NodeName != out[j].NodeName {
			return out[i].NodeName < out[j].NodeName
		}

		return out[i].StoragePoolName < out[j].StoragePoolName
	})

	return out, nil
}

// ListByNode returns pools on the named node, narrowed server-side on the
// spec.nodeName selectable field.
//
// It used to select on the node LABEL, and a label is written by whoever
// created the object. Piraeus and operators create pools with `kubectl apply`
// and no label, so the selector answered with a partial-but-correct subset —
// the Bug 038 shape the Resource store was already moved off labels for, and
// worse here: this list is what `node delete` refuses on and what the cascade
// removes, so a pool the selector could not see was a node deleted with pools
// still registered against it, and a pool left behind referencing a node that
// no longer exists.
//
// The fallback is the exhaustive read, for a cluster whose CRD predates the
// field; see listScoped on the Resource store for why a rejected selector is
// safe to fall back from and a wrong one would not be.
func (s *storagePools) ListByNode(ctx context.Context, node string) ([]apiv1.StoragePool, error) {
	var crdList crdv1alpha1.StoragePoolList

	err := s.nodeScopedReader().List(ctx, &crdList, ctrlclient.MatchingFields{FieldStoragePoolNodeName: node})
	if err != nil {
		if !SelectorUnsupported(err) {
			return nil, errors.Wrapf(err, "list StoragePool CRDs on node %q", node)
		}

		log.FromContext(ctx).V(1).Info("scoped StoragePool read unavailable; reading every pool instead",
			"node", node, "reason", err.Error())

		return s.listByNodeExhaustively(ctx, node)
	}

	out := make([]apiv1.StoragePool, 0, len(crdList.Items))
	for i := range crdList.Items {
		out = append(out, crdToWireStoragePool(&crdList.Items[i]))
	}

	sort.Slice(out, func(i, j int) bool {
		return out[i].StoragePoolName < out[j].StoragePoolName
	})

	return out, nil
}

// Get returns the named pool on the named node, or ErrNotFound.
//
// Resolves the underlying CRD by Spec.NodeName / Spec.PoolName rather
// than assuming the canonical crdName() shape, so operator-managed
// pools (e.g. piraeus's `zfs-thin-w3` created via `kubectl apply -f`
// with Spec.NodeName=worker-3 + Spec.PoolName=zfs-thin) are reachable.
// See Bug 55.
func (s *storagePools) Get(ctx context.Context, node, pool string) (apiv1.StoragePool, error) {
	name, err := s.resolveCRDName(ctx, node, pool)
	if err != nil {
		return apiv1.StoragePool{}, err
	}

	var crd crdv1alpha1.StoragePool

	err = s.c.Get(ctx, types.NamespacedName{Name: name}, &crd)
	if err != nil {
		if apierrors.IsNotFound(err) {
			// Race: matched in resolveCRDName, deleted before
			// we re-fetched. Treat as not-found.
			return apiv1.StoragePool{}, errors.Wrapf(store.ErrNotFound, "storage pool %q on node %q", pool, node)
		}

		return apiv1.StoragePool{}, errors.Wrapf(err, "get StoragePool %s/%s", node, pool)
	}

	return crdToWireStoragePool(&crd), nil
}

// Create persists a new StoragePool CRD.
func (s *storagePools) Create(ctx context.Context, in *apiv1.StoragePool) error {
	if in == nil {
		return errors.New("nil StoragePool")
	}

	crd := wireToCRDStoragePool(in)

	err := s.c.Create(ctx, crd)
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			return errors.Wrapf(store.ErrAlreadyExists, "storage pool %q on node %q", in.StoragePoolName, in.NodeName)
		}

		return errors.Wrapf(err, "create StoragePool %s/%s", in.NodeName, in.StoragePoolName)
	}

	return nil
}

// Update overwrites the spec of an existing pool.
func (s *storagePools) Update(ctx context.Context, in *apiv1.StoragePool) error {
	if in == nil {
		return errors.New("nil StoragePool")
	}

	var existing crdv1alpha1.StoragePool

	key := types.NamespacedName{Name: crdName(in.NodeName, in.StoragePoolName)}

	err := s.c.Get(ctx, key, &existing)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return errors.Wrapf(store.ErrNotFound, "storage pool %q on node %q", in.StoragePoolName, in.NodeName)
		}

		return errors.Wrapf(err, "get StoragePool %s/%s", in.NodeName, in.StoragePoolName)
	}

	existing.Spec = wireToCRDStoragePoolSpec(in)

	err = s.c.Update(ctx, &existing)
	if err != nil {
		return errors.Wrapf(err, "update StoragePool %s/%s", in.NodeName, in.StoragePoolName)
	}

	return nil
}

// PatchStoragePoolSpec runs `mutate` against the freshly-fetched current
// wire-shape StoragePool and persists the mutated value via a typed-
// Patch (JSON-merge-patch) under `RetryOnConflict` with the Bug 201
// backoff. On 409 the cycle re-runs against fresh state — so concurrent
// disjoint edits (sp set-property racing satellite Status pushes / the
// piraeus operator's racing Hello loop) converge instead of being lost
// to the wholesale `Update`'s un-retried wire-snapshot replace
// (Bug 204b).
//
// Resolves the underlying CRD by Spec.NodeName / Spec.PoolName, mirroring
// `Get`/`Delete`/`Update`, so operator-managed pools whose metadata.name
// doesn't follow blockstor's canonical "<pool>.<node>" shape (e.g.
// piraeus's `zfs-thin-w3`) are reachable here too. Bug 55 parity.
func (s *storagePools) PatchStoragePoolSpec(ctx context.Context, node, pool string, mutate func(*apiv1.StoragePool) error) error {
	if mutate == nil {
		return errors.New("nil mutate")
	}

	return errors.Wrapf(retry.RetryOnConflict(patchRetryBackoff(), func() error {
		name, err := s.resolveCRDName(ctx, node, pool)
		if err != nil {
			return err
		}

		var existing crdv1alpha1.StoragePool

		err = s.c.Get(ctx, types.NamespacedName{Name: name}, &existing)
		if err != nil {
			if apierrors.IsNotFound(err) {
				return errors.Wrapf(store.ErrNotFound, "storage pool %q on node %q", pool, node)
			}

			return errors.Wrapf(err, "get StoragePool %s/%s", node, pool)
		}

		base := existing.DeepCopy()

		wire := crdToWireStoragePool(&existing)

		err = mutate(&wire)
		if err != nil {
			return err
		}

		existing.Spec = wireToCRDStoragePoolSpec(&wire)

		err = s.c.Patch(ctx, &existing, ctrlclient.MergeFromWithOptions(base, ctrlclient.MergeFromWithOptimisticLock{}))
		if err != nil {
			return err //nolint:wrapcheck // wrapped once below, after the retries
		}

		// The object written back is the API server's: a CRD that
		// predates spec.lostRequest pruned it.
		if wire.LostRequest != nil && existing.Spec.LostRequest == nil {
			return store.ErrLostRequestPruned
		}

		return nil
	}), "patch StoragePool %s/%s", node, pool)
}

// Delete removes the named pool. Registry-only: the REST DELETE
// handler folds ErrNotFound into a 200 success envelope, and the
// satellite-side finalizer (handlePoolDelete in pkg/satellite/
// controllers/storagepool.go) only deregisters the in-memory
// provider — on-disk pool teardown (vgremove/zpool destroy) is an
// out-of-band operator concern.
//
// Resolves the underlying CRD by Spec.NodeName / Spec.PoolName so
// operator-managed CRDs whose metadata.name doesn't follow blockstor's
// canonical "node.pool" shape are still deletable. See Bug 55.
func (s *storagePools) Delete(ctx context.Context, node, pool string) error {
	name, err := s.resolveCRDName(ctx, node, pool)
	if err != nil {
		return err
	}

	crd := &crdv1alpha1.StoragePool{ObjectMeta: metav1.ObjectMeta{Name: name}}

	err = s.c.Delete(ctx, crd)
	if err != nil {
		if apierrors.IsNotFound(err) {
			// Race: matched in resolveCRDName, deleted before
			// we issued our own DELETE. Treat as already-gone.
			return errors.Wrapf(store.ErrNotFound, "storage pool %q on node %q", pool, node)
		}

		return errors.Wrapf(err, "delete StoragePool %s/%s", node, pool)
	}

	return nil
}

// crdToWireStoragePool flattens a StoragePool CRD into the LINSTOR REST shape.
func crdToWireStoragePool(crd *crdv1alpha1.StoragePool) apiv1.StoragePool {
	poolName := crd.Spec.PoolName
	if poolName == "" {
		// Recover pool name from labels (set on Create), fall back to the
		// portion of metadata.name after the first '.'.
		if l, ok := crd.Labels[LabelPoolName]; ok {
			poolName = l
		}
	}

	// Upstream LINSTOR populates FreeSpaceMgrName with `<Node>;<Pool>`
	// for local pools (SharedStorPoolName's reserved connector) and
	// with the shared_space identifier for shared ones. linstor-csi
	// from v1.13 tells a shared space by the absence of `;`, so any
	// other separator makes every local pool look shared to it. The
	// field is always set: the Python CLI reads it for its SharedName
	// column and crashes with TypeError on null.
	fsmName := crd.Spec.NodeName + ";" + poolName
	if crd.Spec.SharedSpaceID != "" {
		fsmName = crd.Spec.SharedSpaceID
	}

	// Surface the satellite's PoolMissing signal as the wire `state`
	// field. Upstream LINSTOR uses "Ok" / "Faulty" / "Error" — we map
	// PoolMissing=true → "Faulty", everything else → "Ok".
	//
	// The `state` string alone is not enough for the Python linstor-
	// client to render the State column: `storpool_cmds.py` derives
	// the column value from `get_replies_state(storpool.reports)`, the
	// structured ApiCallRc array, NOT from the bare `state` field.
	// With an empty reports[], `get_replies_state` returns ("Ok",
	// green) regardless of `state` — so a satellite-reported "Faulty"
	// pool still rendered as Ok in `linstor sp l`. Synthesise an
	// ERROR-severity reports[] entry whenever PoolMissing=true so the
	// CLI sees the real state. Bug 83.
	state := storagePoolStateOk

	var reports []apiv1.APICallRc

	if crd.Status.PoolMissing {
		state = storagePoolStateFaulty
		reports = []apiv1.APICallRc{poolMissingReport(crd.Spec.NodeName, poolName)}
	}

	lost := lostToWire(crd.Spec.Lost)
	if lost != nil {
		state = storagePoolStateFaulty
		reports = []apiv1.APICallRc{apiv1.LostReport(crd.Spec.NodeName, poolName, lost)}
	}

	return apiv1.StoragePool{
		StoragePoolName:  poolName,
		NodeName:         crd.Spec.NodeName,
		ProviderKind:     crd.Spec.ProviderKind,
		SharedSpaceID:    crd.Spec.SharedSpaceID,
		Props:            crd.Spec.Props,
		FreeCapacity:     crd.Status.FreeCapacity,
		TotalCapacity:    crd.Status.TotalCapacity,
		SupportsSnapshot: crd.Status.SupportsSnapshots,
		StaticTraits:     crd.Status.StaticTraits,
		FreeSpaceMgrName: fsmName,
		UUID:             string(crd.UID),
		State:            state,
		Reports:          reports,
		PoolMissing:      crd.Status.PoolMissing,
		Deleting:         !crd.DeletionTimestamp.IsZero(),
		QSDFault:         qsdFault(crd),
		Lost:             lost,
		Probe:            probeToWire(crd.Status.Probe),
		ProbeRequested:   crd.Annotations[AnnotationProbeRequested],
		LostRequest:      lostRequestToWire(crd),
		LostAnswer:       lostAnswerToWire(crd.Status.LostRequest),
	}
}

// qsdFault is the QSD condition of a qcow2 pool while it is not True,
// as "<reason>: <message>"; empty otherwise.
func qsdFault(crd *crdv1alpha1.StoragePool) string {
	if crd.Spec.ProviderKind != apiv1.StoragePoolKindSharedLVMQcow2 {
		return ""
	}

	cond := meta.FindStatusCondition(crd.Status.Conditions, crdv1alpha1.StoragePoolConditionQSD)
	if cond == nil || cond.Status == metav1.ConditionTrue {
		return ""
	}

	return cond.Reason + ": " + cond.Message
}

// poolMissingReport builds the structured ApiCallRc entry blockstor stamps
// onto a StoragePool's wire shape whenever the satellite has flagged its
// backing storage as missing. The Python linstor-client's State column is
// derived from `get_replies_state(storpool.reports)` rather than the bare
// `state` string field — an empty reports[] always renders "Ok" — so the
// entry MUST be present for `linstor sp l` to surface the real condition.
//
// The ret_code combines upstream LINSTOR's `MASK_ERROR` (severity bit) +
// `MASK_STOR_POOL` (subject bit) + `FAIL_STOR_POOL_CONFIGURATION_ERROR`
// (990) — byte-identical to the value upstream's `CtrlStorPoolApiCallHandler`
// emits when a storage-pool's underlying configuration is broken. Bug 83.
func poolMissingReport(node, pool string) apiv1.APICallRc {
	return apiv1.APICallRc{
		RetCode: apiv1.APICallRcMaskError |
			apiv1.APICallRcMaskStorPool |
			apiv1.APICallRcFailStorPoolConfigurationError,
		Message: "pool backing storage missing on node " + node +
			": storage pool " + pool + " is not present",
		Cause: "The satellite probed the backing volume group / zpool / " +
			"directory for this storage pool and found it absent — " +
			"typically the result of an operator `zpool destroy`, " +
			"`vgremove`, or an unmounted filesystem.",
		Correc: "Re-discover the pool via `linstor ps cdp <provider> " +
			"<node> <pool>` once the backing storage is restored, or " +
			"recreate the pool with `linstor sp c`.",
		ObjRefs: map[string]string{
			"Node":     node,
			"StorPool": pool,
		},
	}
}

// SetCapacity updates the pool's Status subresource with live free /
// total / supports-snapshots numbers. Avoids a Spec rewrite so a
// Hello racing with a periodic capacity push doesn't lose either side.
func (s *storagePools) SetCapacity(ctx context.Context, node, pool string, freeKib, totalKib int64, supportsSnap bool) error {
	var existing crdv1alpha1.StoragePool

	err := s.c.Get(ctx, types.NamespacedName{Name: crdName(node, pool)}, &existing)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return errors.Wrapf(store.ErrNotFound, "storage pool %q on node %q", pool, node)
		}

		return errors.Wrapf(err, "get StoragePool %s/%s", node, pool)
	}

	// Store raw KiB. The CRD field was originally documented as
	// "bytes" but the wire shape (gRPC SatellitePool.FreeCapacityKib,
	// REST `free_capacity_kib`) is KiB end-to-end; multiplying by
	// 1024 here introduced a 1024x reporting error for /v1/view/
	// storage-pools and the autoplacer's capacity comparisons. The
	// shared storetest suite catches the divergence between the
	// InMemory store (raw KiB) and this implementation.
	existing.Status.FreeCapacity = freeKib
	existing.Status.TotalCapacity = totalKib
	existing.Status.SupportsSnapshots = supportsSnap

	err = s.c.Status().Update(ctx, &existing)
	if err != nil {
		return errors.Wrapf(err, "status update StoragePool %s/%s", node, pool)
	}

	return nil
}

// resolveCRDName finds the actual metadata.name of the StoragePool CRD
// whose Spec.NodeName / Spec.PoolName match the given pair. Returns
// store.ErrNotFound when no CRD matches, or a non-sentinel error when
// multiple CRDs claim the same (node, pool) identity (a data-integrity
// violation that the operator must resolve — we refuse to auto-pick a
// winner since deleting/updating the wrong one would silently corrupt
// state).
//
// We try the canonical crdName() shape first as a fast-path: the vast
// majority of clusters use blockstor's Create() path and the direct
// Get is O(1). On miss, we fall back to a full List + Spec filter,
// which is the only correct way to find operator-named CRDs (e.g.
// piraeus's `zfs-thin-w3` from `kubectl apply -f`). Bug 55.
func (s *storagePools) resolveCRDName(ctx context.Context, node, pool string) (string, error) {
	// Fast path: assume the CRD was created by our Create() and
	// follows the canonical name shape. A single Get avoids the
	// full-List cost on every Delete/Get.
	canonical := crdName(node, pool)

	var fast crdv1alpha1.StoragePool

	err := s.c.Get(ctx, types.NamespacedName{Name: canonical}, &fast)
	if err == nil {
		// Defence in depth: if the CRD's Spec disagrees with the
		// name (someone renamed the spec inside an operator-named
		// CRD that happens to collide with our canonical shape),
		// fall through to the List+filter pass. Mismatch is rare
		// enough that the cost is acceptable.
		if poolIs(&fast, node, pool) {
			return canonical, nil
		}
	} else if !apierrors.IsNotFound(err) {
		return "", errors.Wrapf(err, "get StoragePool by canonical name %q", canonical)
	}

	// Slow path: List + Spec filter. This is the same shape List()
	// uses, so operator-named CRDs (Spec.NodeName=N, Spec.PoolName=P,
	// metadata.name=anything) are found here.
	var crdList crdv1alpha1.StoragePoolList

	listErr := s.c.List(ctx, &crdList)
	if listErr != nil {
		return "", errors.Wrap(listErr, "list StoragePool CRDs")
	}

	var matches []string

	for i := range crdList.Items {
		item := &crdList.Items[i]
		if poolIs(item, node, pool) {
			matches = append(matches, item.Name)
		}
	}

	switch len(matches) {
	case 0:
		return "", errors.Wrapf(store.ErrNotFound, "storage pool %q on node %q", pool, node)
	case 1:
		return matches[0], nil
	default:
		// Data-integrity violation. Surface loudly with all
		// colliding CRD names so the operator can pick one and
		// delete the rest. Auto-picking would risk deleting the
		// wrong CRD (and the satellite finalizer would then
		// unregister the live provider).
		return "", errors.Wrap(
			errors.Newf("multiple StoragePool CRDs claim node=%q pool=%q: %v (operator must resolve duplicates)",
				node, pool, matches),
			"resolve StoragePool by spec")
	}
}

// wireToCRDStoragePool builds a fresh CRD from an apiv1.StoragePool.
func wireToCRDStoragePool(in *apiv1.StoragePool) *crdv1alpha1.StoragePool {
	return &crdv1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{
			Name: crdName(in.NodeName, in.StoragePoolName),
			Labels: map[string]string{
				LabelNodeName: in.NodeName,
				LabelPoolName: in.StoragePoolName,
			},
		},
		Spec: wireToCRDStoragePoolSpec(in),
	}
}

// wireToCRDStoragePoolSpec is the spec-only converter for Update.
func wireToCRDStoragePoolSpec(in *apiv1.StoragePool) crdv1alpha1.StoragePoolSpec {
	return crdv1alpha1.StoragePoolSpec{
		NodeName:      in.NodeName,
		PoolName:      in.StoragePoolName,
		ProviderKind:  in.ProviderKind,
		SharedSpaceID: in.SharedSpaceID,
		Props:         in.Props,
		Lost:          lostToCRD(in.Lost),
		LostRequest:   lostRequestToCRD(in.LostRequest),
	}
}

// listByNodeExhaustively filters every pool here, on the authoritative
// Spec.NodeName.
func (s *storagePools) listByNodeExhaustively(ctx context.Context, node string) ([]apiv1.StoragePool, error) {
	var crdList crdv1alpha1.StoragePoolList

	err := s.nodeScopedReader().List(ctx, &crdList)
	if err != nil {
		return nil, errors.Wrapf(err, "list StoragePool CRDs on node %q", node)
	}

	out := make([]apiv1.StoragePool, 0, len(crdList.Items))

	for i := range crdList.Items {
		if crdList.Items[i].Spec.NodeName != node {
			continue
		}

		out = append(out, crdToWireStoragePool(&crdList.Items[i]))
	}

	sort.Slice(out, func(i, j int) bool {
		return out[i].StoragePoolName < out[j].StoragePoolName
	})

	return out, nil
}

// nodeScopedReader mirrors the Resource store's; see the comment there.
func (s *storagePools) nodeScopedReader() ctrlclient.Reader {
	if s.apiReader != nil {
		return s.apiReader
	}

	return s.c
}
