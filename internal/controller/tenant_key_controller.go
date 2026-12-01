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
	"bytes"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/keyring"
	"github.com/cozystack/blockstor/pkg/store/k8s"
	"github.com/cozystack/blockstor/pkg/tenantkey"
)

// defaultTenantKeyInterval is how often a definition under a tenant key is
// looked at again: the Secret is read by name, not watched, so a changed
// passphrase is picked up on this beat.
const defaultTenantKeyInterval = 5 * time.Minute

// TenantKeyReconciler keeps the volume passwords of a definition under a
// tenant key wrapped under the key's current version. A tenant who changes
// their passphrase writes the new one to `passphrase` and keeps the old one
// as `passphrase.*`; this re-wraps every replica's and every snapshot's
// password from the old version to the new one, without touching a LUKS
// header, and reports the versions still in use in
// status.encryption.keyIDs, so the old one can be dropped once it is no
// longer listed. It never wraps anything under the cluster master key.
type TenantKeyReconciler struct {
	// Client writes the Resources, Snapshots and the definition's status.
	Client client.Client

	// Reader reads them, and the tenant key Secrets, past the cache.
	Reader client.Reader

	// Tenants derives the keys; built on Reader when nil.
	Tenants *tenantkey.Loader

	// Interval overrides defaultTenantKeyInterval.
	Interval time.Duration

	loaderOnce sync.Once
}

// SetupWithManager registers the reconciler for definitions that name a
// tenant key.
func (r *TenantKeyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	underTenantKey := predicate.NewPredicateFuncs(func(obj client.Object) bool {
		rd, ok := obj.(*blockstoriov1alpha1.ResourceDefinition)

		return ok && tenantKeyRefOf(rd) != nil
	})

	return errors.Wrap(ctrl.NewControllerManagedBy(mgr).
		For(&blockstoriov1alpha1.ResourceDefinition{}, builder.WithPredicates(underTenantKey, predicate.Funcs{
			UpdateFunc: func(e event.UpdateEvent) bool { return e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() },
		})).
		Named("tenant-key").
		Complete(r), "set up the tenant key controller")
}

func (r *TenantKeyReconciler) tenants() *tenantkey.Loader {
	r.loaderOnce.Do(func() {
		if r.Tenants == nil {
			r.Tenants = &tenantkey.Loader{Reader: r.Reader}
		}
	})

	return r.Tenants
}

func (r *TenantKeyReconciler) interval() time.Duration {
	if r.Interval > 0 {
		return r.Interval
	}

	return defaultTenantKeyInterval
}

// Reconcile re-wraps one definition's passwords and reports its key
// versions.
func (r *TenantKeyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("resourceDefinition", req.Name)

	var rd blockstoriov1alpha1.ResourceDefinition

	err := r.Reader.Get(ctx, req.NamespacedName, &rd)
	if apierrors.IsNotFound(err) {
		return ctrl.Result{}, nil
	}

	if err != nil {
		return ctrl.Result{}, errors.Wrapf(err, "get resource definition %s", req.Name)
	}

	ref := tenantKeyRefOf(&rd)
	if ref == nil || rd.DeletionTimestamp != nil {
		return ctrl.Result{}, nil
	}

	ring, err := r.tenants().Load(ctx, ref)
	if errors.Is(err, tenantkey.ErrSecretMissing) || errors.Is(err, tenantkey.ErrNoPassphrase) {
		// Nothing to re-wrap with; the satellites refuse to open the volumes
		// on their own. The status keeps what it last saw.
		logger.Info("tenant key unavailable; passwords left as they are", "secret", ref.String(), "reason", err.Error())

		return ctrl.Result{RequeueAfter: r.interval()}, nil
	}

	if err != nil {
		return ctrl.Result{}, errors.Wrapf(err, "resource definition %s", rd.Name)
	}

	inUse, err := r.rewrap(ctx, &rd, ring)
	if err != nil {
		return ctrl.Result{}, err
	}

	err = r.reportKeyIDs(ctx, &rd, inUse)
	if err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{RequeueAfter: r.interval()}, nil
}

// rewrap moves every password of rd under an older version of ring to its
// active one, and returns the key IDs in use afterwards.
func (r *TenantKeyReconciler) rewrap(ctx context.Context, rd *blockstoriov1alpha1.ResourceDefinition, ring *tenantkey.Ring) ([]string, error) {
	inUse := map[string]bool{}

	replicas, err := k8s.ResourceCRDsOfDefinition(ctx, r.Reader, rd.Name)
	if err != nil {
		return nil, errors.Wrapf(err, "list the replicas of %s", rd.Name)
	}

	for i := range replicas {
		ids, rewrapErr := r.rewrapReplica(ctx, &replicas[i], ring)
		if rewrapErr != nil {
			return nil, rewrapErr
		}

		for _, id := range ids {
			inUse[id] = true
		}
	}

	var snaps blockstoriov1alpha1.SnapshotList

	err = r.Reader.List(ctx, &snaps, client.MatchingLabels{k8s.LabelResourceDefinition: rd.Name})
	if err != nil {
		return nil, errors.Wrapf(err, "list the snapshots of %s", rd.Name)
	}

	for i := range snaps.Items {
		ids, rewrapErr := r.rewrapSnapshot(ctx, &snaps.Items[i], ring)
		if rewrapErr != nil {
			return nil, rewrapErr
		}

		for _, id := range ids {
			inUse[id] = true
		}
	}

	out := make([]string, 0, len(inUse))
	for id := range inUse {
		out = append(out, id)
	}

	slices.Sort(out)

	return out, nil
}

// rewrapReplica re-wraps the replica's passwords under the active version,
// in one optimistic write, and returns the key IDs it carries after.
func (r *TenantKeyReconciler) rewrapReplica(ctx context.Context, res *blockstoriov1alpha1.Resource, ring *tenantkey.Ring) ([]string, error) {
	changed := false
	ids := make([]string, 0, len(res.Spec.Volumes))

	for i := range res.Spec.Volumes {
		key := res.Spec.Volumes[i].LUKSKey
		if key == nil {
			continue
		}

		moved, err := rewrapKey(key, ring)
		if err != nil {
			return nil, errors.Wrapf(err, "replica %s volume %d", res.Name, res.Spec.Volumes[i].VolumeNumber)
		}

		changed = changed || moved

		ids = append(ids, key.KeyID)
	}

	if !changed {
		return ids, nil
	}

	err := r.Client.Update(ctx, res)
	if apierrors.IsNotFound(err) {
		// Deleted since it was listed: it holds no password any more.
		return nil, nil
	}

	if err != nil {
		return nil, errors.Wrapf(err, "re-wrap the passwords of replica %s", res.Name)
	}

	log.FromContext(ctx).Info("re-wrapped the replica's LUKS passwords under the current tenant key", "resource", res.Name)

	return ids, nil
}

// rewrapSnapshot is rewrapReplica for a snapshot's recorded passwords.
func (r *TenantKeyReconciler) rewrapSnapshot(ctx context.Context, snap *blockstoriov1alpha1.Snapshot, ring *tenantkey.Ring) ([]string, error) {
	// One being deleted is left to go; one under another key holds no
	// password this ring wraps.
	if snap.DeletionTimestamp != nil || !snap.Spec.EncryptionKeyRef.Equal(ring.Ref()) {
		return nil, nil
	}

	changed := false
	ids := make([]string, 0, len(snap.Spec.LUKSKeys))

	for i := range snap.Spec.LUKSKeys {
		key := &snap.Spec.LUKSKeys[i].LUKSKey

		moved, err := rewrapKey(key, ring)
		if err != nil {
			return nil, errors.Wrapf(err, "snapshot %s", snap.Name)
		}

		changed = changed || moved

		ids = append(ids, key.KeyID)
	}

	if !changed {
		return ids, nil
	}

	err := r.Client.Update(ctx, snap)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	if err != nil {
		return nil, errors.Wrapf(err, "re-wrap the passwords of snapshot %s", snap.Name)
	}

	return ids, nil
}

// rewrapKey moves key in place from the version that wrapped it to the
// active one, and reports whether it did. A key under the active version,
// or under one the Secret no longer holds, is left as it is: the second is
// for the satellite to report, and nothing can open it here either.
func rewrapKey(key *blockstoriov1alpha1.LUKSKey, ring *tenantkey.Ring) (bool, error) {
	active := ring.Active()
	if key.KeyID == active.KeyID() {
		return false, nil
	}

	old, ok := ring.ByID(key.KeyID)
	if !ok {
		return false, nil
	}

	password, err := old.UnwrapVolumePassword(keyring.WrappedKey{KeyID: key.KeyID, Wrapped: key.Wrapped})
	if err != nil {
		return false, errors.Wrapf(err, "unwrap under key %s", key.KeyID)
	}

	defer clear(password)

	wrapped, err := active.WrapVolumePassword(password)
	if err != nil {
		return false, errors.Wrapf(err, "wrap under key %s", active.KeyID())
	}

	// Checked before it replaces the only stored copy.
	back, err := active.UnwrapVolumePassword(wrapped)
	if err != nil || !bytes.Equal(back, password) {
		return false, errors.Newf("the password re-wrapped under key %s does not read back", active.KeyID())
	}

	clear(back)

	key.KeyID, key.Wrapped = wrapped.KeyID, wrapped.Wrapped

	return true, nil
}

// reportKeyIDs writes the key versions in use to rd's status.
func (r *TenantKeyReconciler) reportKeyIDs(ctx context.Context, rd *blockstoriov1alpha1.ResourceDefinition, ids []string) error {
	if rd.Status.Encryption != nil && slices.Equal(rd.Status.Encryption.KeyIDs, ids) {
		return nil
	}

	patched := rd.DeepCopy()
	patched.Status.Encryption = &blockstoriov1alpha1.EncryptionStatus{KeyIDs: ids}

	err := r.Client.Status().Patch(ctx, patched, client.MergeFrom(rd))
	if apierrors.IsNotFound(err) {
		// Deleted since it was read: nothing left to report on.
		return nil
	}

	if err != nil {
		return errors.Wrapf(err, "report the tenant key versions of %s", rd.Name)
	}

	return nil
}
