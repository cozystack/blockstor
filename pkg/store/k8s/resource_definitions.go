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
	"maps"
	"sort"

	"github.com/cockroachdb/errors"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

type resourceDefinitions struct {
	c ctrlclient.Client

	// apiReader is a direct, UNCACHED reader (mgr.GetAPIReader()). The
	// cached client's Get trails a just-committed RD create by the
	// informer watch round-trip, so a GET /v1/resource-definitions/{rd}
	// that load-balances to a replica whose cache has not yet observed
	// the create returns 404 while the RD already exists in the API
	// server. linstor-csi then fails ControllerPublishVolume with a
	// transient 404 and backs off, slowing bulk attach. On a cache
	// NotFound we re-read live before concluding the RD is absent. nil in
	// non-production stores (in-memory / unit) → keep the cached result.
	apiReader ctrlclient.Reader

	// replicas is read past the cache before a create: a name whose
	// replicas of an earlier definition are still being deleted is
	// refused (store.RefuseOverDrainingReplicas).
	replicas *resources
}

func (s *resourceDefinitions) List(ctx context.Context) ([]apiv1.ResourceDefinition, error) {
	return s.listThrough(ctx, s.c)
}

// ListUncached lists through the direct reader when one is wired, and through
// the cache otherwise, where the cache is all there is.
func (s *resourceDefinitions) ListUncached(ctx context.Context) ([]apiv1.ResourceDefinition, error) {
	if s.apiReader == nil {
		return s.listThrough(ctx, s.c)
	}

	return s.listThrough(ctx, s.apiReader)
}

func (s *resourceDefinitions) Get(ctx context.Context, name string) (apiv1.ResourceDefinition, error) {
	var crd crdv1alpha1.ResourceDefinition

	err := s.c.Get(ctx, types.NamespacedName{Name: Name(name)}, &crd)
	if err == nil {
		return crdToWireRD(&crd), nil
	}

	if !apierrors.IsNotFound(err) {
		return apiv1.ResourceDefinition{}, errors.Wrapf(err, "get ResourceDefinition %q", name)
	}

	// Cache NotFound: re-read live before concluding the RD is absent, so a
	// just-created RD not yet in this replica's informer cache is not
	// reported as a spurious 404 to linstor-csi (see the apiReader doc).
	return s.getUncached(ctx, name)
}

// GetUncached reads the definition from the API server when the store has a
// direct reader, and through the client otherwise.
func (s *resourceDefinitions) GetUncached(ctx context.Context, name string) (apiv1.ResourceDefinition, error) {
	if s.apiReader == nil {
		return s.Get(ctx, name)
	}

	return s.getUncached(ctx, name)
}

func (s *resourceDefinitions) Create(ctx context.Context, in *apiv1.ResourceDefinition) error {
	if in == nil {
		return errors.New("nil ResourceDefinition")
	}

	if s.replicas != nil {
		replicas, err := s.replicas.ListByDefinitionUncached(ctx, in.Name)
		if err != nil {
			return errors.Wrapf(err, "list the replicas under %q", in.Name)
		}

		err = store.RefuseOverDrainingReplicas(in.Name, replicas)
		if err != nil {
			return err //nolint:wrapcheck // already names the definition and wraps store.ErrAlreadyExists
		}
	}

	crd := wireToCRDRD(in)

	err := s.c.Create(ctx, crd)
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			return errors.Wrapf(store.ErrAlreadyExists, "resource definition %q", in.Name)
		}

		return errors.Wrapf(err, "create ResourceDefinition %q", in.Name)
	}

	return nil
}

func (s *resourceDefinitions) Update(ctx context.Context, in *apiv1.ResourceDefinition) error {
	if in == nil {
		return errors.New("nil ResourceDefinition")
	}

	// RetryOnConflict wraps the get-modify-update cycle: the RD
	// reconciler writes Status / finalizer concurrently with the
	// REST shim's spec updates (linstor-csi DeleteVolume runs a
	// finaliser-strip + spec patch under apiserver load). A bare
	// Update racy-conflicts and surfaces as "the object has been
	// modified" in csi-sanity's AfterEach cleanup — re-fetch
	// before retrying is the apiserver-recommended pattern.
	return errors.Wrapf(retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var existing crdv1alpha1.ResourceDefinition

		err := s.c.Get(ctx, types.NamespacedName{Name: Name(in.Name)}, &existing)
		if err != nil {
			if apierrors.IsNotFound(err) {
				return errors.Wrapf(store.ErrNotFound, "resource definition %q", in.Name)
			}

			return errors.Wrapf(err, "get ResourceDefinition %q", in.Name)
		}

		// VolumeDefinitions live inline on the CRD spec but have
		// no counterpart on the wire `ResourceDefinition` shape —
		// upstream LINSTOR addresses VDs through a separate
		// `/v1/.../volume-definitions` endpoint family.
		// `wireToCRDRDSpec` builds a fresh spec from the wire
		// shape, so a naïve replace would silently wipe the
		// inline VolumeDefinitions on every RD update (linstor rd
		// set-property, RG-rebind, etc.). Carry them across
		// explicitly. Status volumes are on a subresource and
		// aren't touched by spec writes.
		//
		// The typed Encryption pointer is the same shape of
		// problem (Bug 209): operator-only, no wire counterpart,
		// silently wiped on every routine RD modify, which
		// downgrades subsequent volumes to unencrypted. Carry it
		// across alongside VolumeDefinitions.
		prevVDs := existing.Spec.VolumeDefinitions
		prevEncryption := existing.Spec.Encryption
		prevPort := existing.Spec.DRBDPort
		// Skip-init-sync hardening: preserve the append-only initialized
		// latch across the wire rebuild — golinstor never sends it, so a
		// naïve rebuild would wipe it and a later replica added to this
		// established RD would wrongly skip the initial sync.
		prevInitialized := existing.Spec.Initialized
		// The layer stack is decided once and then only replaced, never
		// emptied: a caller writing back a copy read before the pin would
		// otherwise undo it, and the RD reconcile would then judge the
		// volume built under the default and re-pin that over LUKS data.
		prevLayerStack := existing.Spec.LayerStack
		prevPeerSlots := existing.Spec.PeerSlots
		existing.Spec = wireToCRDRDSpec(in)
		keepPeerSlots(&existing.Spec, prevPeerSlots)

		if len(existing.Spec.LayerStack) == 0 {
			existing.Spec.LayerStack = prevLayerStack
		}

		existing.Spec.VolumeDefinitions = prevVDs
		existing.Spec.Encryption = prevEncryption
		// Identity-to-spec: preserve the optional controller/operator
		// DRBD preferred-port seed across the wire rebuild.
		existing.Spec.DRBDPort = prevPort
		existing.Spec.Initialized = prevInitialized

		mergeUserAnnotationsInto(&existing.ObjectMeta, in.Annotations)

		return s.c.Update(ctx, &existing)
	}), "update ResourceDefinition %q", in.Name)
}

// mergeUserAnnotationsInto applies the wire-side annotation map
// onto existing.Annotations. Behavior:
//   - nil wire input: no-op (preserves whatever the controller-side
//     reconciler may have stamped under blockstor.org/* keys).
//   - non-nil: replaces ALL non-preserved annotations with the wire
//     set; keys in `preserve` survive (the OriginalName store-internal
//     marker, satellite-stamped Bug-107 fallback keys, etc.).
//
// Phase 10.4: lets the REST KV-store handler write
// `blockstor.org/csi-volume-data` via Update without losing the
// store-internal `blockstor.org/original-name`.
//
// Bug 210: the `preserve` slice extends the preservation set per-store
// — Resources adds `blockstor.org/volume-numbers` (the satellite-stamped
// fallback used by the RD cascade-delete path) so a wire-snapshot that
// raced the satellite stamp does not wipe it on the wholesale replace.
func mergeUserAnnotationsInto(meta *metav1.ObjectMeta, wire map[string]string, preserve ...string) {
	if wire == nil {
		return
	}

	preserved := map[string]string{}

	for _, k := range append([]string{AnnotationLinstorName}, preserve...) {
		if v, ok := meta.Annotations[k]; ok {
			preserved[k] = v
		}
	}

	if meta.Annotations == nil {
		meta.Annotations = map[string]string{}
	}

	// Drop existing user keys.
	for k := range meta.Annotations {
		if _, keep := preserved[k]; keep {
			continue
		}

		delete(meta.Annotations, k)
	}

	maps.Copy(meta.Annotations, wire)

	// Re-stamp preserved internal keys after the wire copy so a
	// caller that accidentally includes a stale (or even zero) value
	// for a preserved key on the wire does not clobber the live CRD
	// state. The wire surface should never carry internal keys —
	// `userAnnotations` filters them out on read — but a defensive
	// re-stamp keeps the invariant robust against future regressions.
	maps.Copy(meta.Annotations, preserved)

	if len(meta.Annotations) == 0 {
		meta.Annotations = nil
	}
}

// PatchResourceDefinitionSpec runs `mutate` against the freshly-fetched
// current wire-shape ResourceDefinition and persists the mutated value
// via a typed-Patch (JSON-merge-patch). On 409 the cycle re-runs against
// fresh state, with `mutate` re-applied to the live wire value — so
// concurrent disjoint edits converge instead of clobbering one another.
//
// Distinct from `Update`, whose `RetryOnConflict` loop replays the
// stale wire-side snapshot the caller built once before the loop and
// therefore re-applies the same stale write on every retry (Bug 204b).
// As with `Update`, the parent RD's inline Spec.VolumeDefinitions are
// preserved across the spec rebuild (VDs have no wire-side counterpart)
// and user annotations are merged through `mergeUserAnnotationsInto`.
func (s *resourceDefinitions) PatchResourceDefinitionSpec(ctx context.Context, name string, mutate func(*apiv1.ResourceDefinition) error) error {
	if mutate == nil {
		return errors.New("nil mutate")
	}

	return errors.Wrapf(retry.RetryOnConflict(patchRetryBackoff(), func() error {
		existing, err := s.getForPatch(ctx, name)
		if err != nil {
			return err
		}

		base := existing.DeepCopy()

		// Surface as wire shape so the closure runs in the same
		// vocabulary as REST handlers.
		wire := crdToWireRD(existing)

		err = mutate(&wire)
		if err != nil {
			return err
		}

		// Preserve inline VolumeDefinitions and the typed Encryption
		// pointer — both are operator-only with no wire-side
		// counterpart and would be wiped by a naïve spec rebuild.
		// Mirrors the carry-across in `Update` (Bug 206 / Bug 209).
		prevVDs := existing.Spec.VolumeDefinitions
		prevEncryption := existing.Spec.Encryption
		prevPort := existing.Spec.DRBDPort
		// Skip-init-sync hardening: preserve the append-only initialized
		// latch across the wire rebuild (mirrors `Update`).
		prevInitialized := existing.Spec.Initialized
		prevPeerSlots := existing.Spec.PeerSlots
		existing.Spec = wireToCRDRDSpec(&wire)
		keepPeerSlots(&existing.Spec, prevPeerSlots)
		existing.Spec.VolumeDefinitions = prevVDs
		existing.Spec.Encryption = prevEncryption
		// Identity-to-spec: preserve the optional DRBD preferred-port
		// seed across the wire rebuild (mirrors `Update`).
		existing.Spec.DRBDPort = prevPort
		existing.Spec.Initialized = prevInitialized

		mergeUserAnnotationsInto(&existing.ObjectMeta, wire.Annotations)

		return s.c.Patch(ctx, existing, ctrlclient.MergeFromWithOptions(base, ctrlclient.MergeFromWithOptimisticLock{}))
	}), "patch ResourceDefinition %q", name)
}

func (s *resourceDefinitions) Delete(ctx context.Context, name string) error {
	crd := &crdv1alpha1.ResourceDefinition{ObjectMeta: metav1.ObjectMeta{Name: Name(name)}}

	err := s.c.Delete(ctx, crd)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return errors.Wrapf(store.ErrNotFound, "resource definition %q", name)
		}

		return errors.Wrapf(err, "delete ResourceDefinition %q", name)
	}

	return nil
}

func (s *resourceDefinitions) listThrough(ctx context.Context, reader ctrlclient.Reader) ([]apiv1.ResourceDefinition, error) {
	var crdList crdv1alpha1.ResourceDefinitionList

	err := reader.List(ctx, &crdList)
	if err != nil {
		return nil, errors.Wrap(err, "list ResourceDefinition CRDs")
	}

	out := make([]apiv1.ResourceDefinition, 0, len(crdList.Items))
	for i := range crdList.Items {
		out = append(out, crdToWireRD(&crdList.Items[i]))
	}

	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })

	return out, nil
}

// getForPatch reads the object a patch starts from. A cache NotFound is
// re-read live, the way Get does: a caller that patches a definition it has
// just created reads it at the peak of the informer's lag, and taking the
// cache's word there drops the write as if the definition were gone. A stale
// object the cache does hold costs nothing, since the optimistic lock refuses
// the patch and the retry reads again.
func (s *resourceDefinitions) getForPatch(ctx context.Context, name string) (*crdv1alpha1.ResourceDefinition, error) {
	var existing crdv1alpha1.ResourceDefinition

	err := s.c.Get(ctx, types.NamespacedName{Name: Name(name)}, &existing)
	if err == nil {
		return &existing, nil
	}

	if !apierrors.IsNotFound(err) {
		return nil, errors.Wrapf(err, "get ResourceDefinition %q", name)
	}

	if s.apiReader == nil {
		return nil, errors.Wrapf(store.ErrNotFound, "resource definition %q", name)
	}

	err = s.apiReader.Get(ctx, types.NamespacedName{Name: Name(name)}, &existing)
	if err == nil {
		return &existing, nil
	}

	if apierrors.IsNotFound(err) {
		return nil, errors.Wrapf(store.ErrNotFound, "resource definition %q", name)
	}

	return nil, errors.Wrapf(err, "get ResourceDefinition %q live", name)
}

// getUncached resolves a cache-miss RD Get against the direct API reader.
// nil apiReader (unit/in-memory stores) keeps the cached NotFound.
func (s *resourceDefinitions) getUncached(ctx context.Context, name string) (apiv1.ResourceDefinition, error) {
	if s.apiReader == nil {
		return apiv1.ResourceDefinition{}, errors.Wrapf(store.ErrNotFound, "resource definition %q", name)
	}

	var crd crdv1alpha1.ResourceDefinition

	err := s.apiReader.Get(ctx, types.NamespacedName{Name: Name(name)}, &crd)
	if err == nil {
		return crdToWireRD(&crd), nil
	}

	if apierrors.IsNotFound(err) {
		return apiv1.ResourceDefinition{}, errors.Wrapf(store.ErrNotFound, "resource definition %q", name)
	}

	return apiv1.ResourceDefinition{}, errors.Wrapf(err, "get ResourceDefinition %q (uncached)", name)
}

func crdToWireRD(crd *crdv1alpha1.ResourceDefinition) apiv1.ResourceDefinition {
	// Re-emit typed DRBDOptions + ExtraProps back as a flat Props
	// bag so golinstor (which only knows the upstream
	// `props["DrbdOptions/..."]` shape) keeps working unmodified
	// across the typed-fields migration.
	props := mergeProps(crd.Spec.Props, typedToProps(crd.Spec.DRBDOptions, crd.Spec.ExtraProps))

	out := apiv1.ResourceDefinition{
		Name:              OriginalName(&crd.ObjectMeta),
		ExternalName:      crd.Spec.ExternalName,
		ResourceGroupName: crd.Spec.ResourceGroupName,
		Props:             props,
		Annotations:       userAnnotations(crd.Annotations),
		Flags:             withDeletingFlag(crd.Spec.Flags, crd.DeletionTimestamp != nil),
		LayerStack:        crd.Spec.LayerStack,
		UUID:              string(crd.UID),
	}

	if crd.Spec.PeerSlots != nil {
		out.PeerSlots = *crd.Spec.PeerSlots
	}

	if crd.Spec.Encryption != nil && crd.Spec.Encryption.KeySecretRef != nil {
		out.EncryptionKey = &apiv1.TenantKeyRef{
			Namespace: crd.Spec.Encryption.KeySecretRef.Namespace, Name: crd.Spec.Encryption.KeySecretRef.Name,
		}
	}

	return out
}

// userAnnotations strips the store-internal annotation keys
// (`blockstor.org/original-name` etc.) from a CRD's metadata.annotations
// before surfacing it on the wire — only operator/CSI-managed keys
// (e.g. `blockstor.org/csi-volume-data`) reach the REST layer.
// Returns nil when no user-facing annotation survives the filter.
func userAnnotations(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}

	out := make(map[string]string, len(in))

	for k, v := range in {
		if k == AnnotationLinstorName {
			continue
		}

		out[k] = v
	}

	if len(out) == 0 {
		return nil
	}

	return out
}

func wireToCRDRD(in *apiv1.ResourceDefinition) *crdv1alpha1.ResourceDefinition {
	crd := &crdv1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{
			Name:        Name(in.Name),
			Annotations: cloneAnnotations(in.Annotations),
		},
		Spec: wireToCRDRDSpec(in),
	}
	SetOriginalName(&crd.ObjectMeta, in.Name)

	return crd
}

// cloneAnnotations returns a defensive copy of the wire annotation
// map. nil → nil. Used by Create/Update so callers can mutate the
// input apiv1.ResourceDefinition without us silently writing through.
func cloneAnnotations(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}

	return maps.Clone(in)
}

func wireToCRDRDSpec(in *apiv1.ResourceDefinition) crdv1alpha1.ResourceDefinitionSpec {
	// Split the wire Props bag into typed DRBDOptions (recognised
	// keys → admission-validated structured fields) + ExtraProps
	// (unknown DrbdOptions/* keys, kept as forward-compat shim).
	// Non-DRBD props (StorPoolName, Aux/zone, …) stay in Spec.Props
	// for now — Phase 10.3 only owns the DRBD slice; Phase 10.4
	// drops Spec.Props entirely.
	typed, extras := propsToTyped(in.Props)
	residual := stripDRBDProps(in.Props)

	spec := crdv1alpha1.ResourceDefinitionSpec{
		ExternalName:      in.ExternalName,
		ResourceGroupName: in.ResourceGroupName,
		Props:             residual,
		Flags:             in.Flags,
		LayerStack:        in.LayerStack,
		DRBDOptions:       typed,
		ExtraProps:        extras,
	}

	if in.PeerSlots > 0 {
		slots := in.PeerSlots
		spec.PeerSlots = &slots
	}

	// Only the create reads it; every update carries the stored
	// encryption block across instead.
	if in.EncryptionKey != nil {
		spec.Encryption = &crdv1alpha1.EncryptionConfig{KeySecretRef: &crdv1alpha1.TenantKeyRef{
			Namespace: in.EncryptionKey.Namespace, Name: in.EncryptionKey.Name,
		}}
	}

	return spec
}

// keepPeerSlots carries the recorded peer-slot count across a spec
// rebuilt from a wire value that does not name one. A writer that read
// the definition carries the count anyway; one that built its value from
// scratch, as a full-shape PUT does, must not reset a definition whose
// replicas were created with its count to the 15 a missing count means.
func keepPeerSlots(spec *crdv1alpha1.ResourceDefinitionSpec, prev *int32) {
	if spec.PeerSlots == nil {
		spec.PeerSlots = prev
	}
}
