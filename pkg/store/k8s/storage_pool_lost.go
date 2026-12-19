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

	"github.com/cockroachdb/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// AnnotationProbeRequested carries the token of a probe request on a
// StoragePool (docs/storage-pool-lost.md 4.4); the satellite answers in
// status.probe with the same token.
const AnnotationProbeRequested = crdv1alpha1.AnnotationProbeRequested

var _ store.PoolProbes = (*storagePools)(nil)

func lostToWire(in *crdv1alpha1.StorageLost) *apiv1.StorageLost {
	if in == nil {
		return nil
	}

	return &apiv1.StorageLost{At: in.At.Time, Requester: in.Requester, Pool: in.Pool}
}

func lostToCRD(in *apiv1.StorageLost) *crdv1alpha1.StorageLost {
	if in == nil {
		return nil
	}

	return &crdv1alpha1.StorageLost{At: metav1.NewTime(in.At), Requester: in.Requester, Pool: in.Pool}
}

func probeToWire(in *crdv1alpha1.PoolProbe) *apiv1.PoolProbe {
	if in == nil {
		return nil
	}

	return &apiv1.PoolProbe{
		Token: in.Token, ObservedAt: in.ObservedAt.Time, BackingPresent: in.BackingPresent,
		VGUUID: in.VGUUID, Active: in.Active, Unknown: in.Unknown,
	}
}

// RequestPoolProbe implements store.PoolProbes: it sets the token of a
// probe request on the pool's object.
func (s *storagePools) RequestPoolProbe(ctx context.Context, node, pool, token string) error {
	return errors.Wrapf(retry.RetryOnConflict(patchRetryBackoff(), func() error {
		name, err := s.resolveCRDName(ctx, node, pool)
		if err != nil {
			return err
		}

		var existing crdv1alpha1.StoragePool

		err = s.c.Get(ctx, types.NamespacedName{Name: name}, &existing)
		if err != nil {
			return errors.Wrapf(err, "get StoragePool %s/%s", node, pool)
		}

		base := existing.DeepCopy()

		if existing.Annotations == nil {
			existing.Annotations = map[string]string{}
		}

		existing.Annotations[AnnotationProbeRequested] = token

		return s.c.Patch(ctx, &existing, ctrlclient.MergeFromWithOptions(base, ctrlclient.MergeFromWithOptimisticLock{}))
	}), "request a probe of StoragePool %s/%s", node, pool)
}

// MarkLost implements store.SharedSpaceStore.
func (s *sharedSpaces) MarkLost(ctx context.Context, spaceID string, lost *crdv1alpha1.StorageLost) error {
	return errors.Wrapf(retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var space crdv1alpha1.SharedSpace

		err := s.c.Get(ctx, ctrlclient.ObjectKey{Name: spaceID}, &space)
		if err != nil {
			return sharedErr(err, "shared space", spaceID)
		}

		if space.Spec.Lost != nil {
			return nil
		}

		base := space.DeepCopy()
		space.Spec.Lost = lost.DeepCopy()

		return s.c.Patch(ctx, &space, ctrlclient.MergeFromWithOptions(base, ctrlclient.MergeFromWithOptimisticLock{}))
	}), "mark shared space %s lost", spaceID)
}
