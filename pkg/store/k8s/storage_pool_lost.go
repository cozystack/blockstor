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
	"encoding/json"
	"time"

	"github.com/cockroachdb/errors"
	"k8s.io/apimachinery/pkg/api/meta"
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

var (
	_ store.PoolProbes      = (*storagePools)(nil)
	_ store.PoolLostAnswers = (*storagePools)(nil)
)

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

// StoragePoolToWire is the wire carrier of a StoragePool object read
// elsewhere, as the controller reads one past its cache.
func StoragePoolToWire(crd *crdv1alpha1.StoragePool) apiv1.StoragePool {
	return crdToWireStoragePool(crd)
}

func lostRequestToWire(crd *crdv1alpha1.StoragePool) *apiv1.StorageLostRequest {
	in := crd.Spec.LostRequest
	if in == nil {
		return nil
	}

	return &apiv1.StorageLostRequest{
		Requester: in.Requester, At: in.At.Truncate(time.Second), WrittenAt: lostRequestWrittenAt(crd),
	}
}

// lostRequestWrittenAt is when the API server took the pool's lost
// request: the newest time among the managedFields entries of the main
// resource that own spec.lostRequest. The API server stamps that time,
// so it does not depend on the writer's clock; a later write by the same
// manager moves it on, which only makes the request look younger. Zero
// when no entry owns the field, as when managedFields are not kept.
func lostRequestWrittenAt(crd *crdv1alpha1.StoragePool) time.Time {
	var newest time.Time

	for i := range crd.ManagedFields {
		entry := &crd.ManagedFields[i]
		if entry.Subresource != "" || entry.Time == nil || entry.FieldsV1 == nil {
			continue
		}

		var fields struct {
			Spec map[string]json.RawMessage `json:"f:spec"`
		}

		if json.Unmarshal(entry.FieldsV1.Raw, &fields) != nil {
			continue
		}

		if _, owns := fields.Spec["f:lostRequest"]; owns && entry.Time.After(newest) {
			newest = entry.Time.Time
		}
	}

	return newest
}

func lostRequestToCRD(in *apiv1.StorageLostRequest) *crdv1alpha1.StorageLostRequest {
	if in == nil {
		return nil
	}

	return &crdv1alpha1.StorageLostRequest{Requester: in.Requester, At: metav1.NewTime(in.At)}
}

func lostAnswerToWire(in *crdv1alpha1.StorageLostAnswer) *apiv1.StorageLostAnswer {
	if in == nil {
		return nil
	}

	return &apiv1.StorageLostAnswer{
		Requester: in.Requester, At: in.At.Truncate(time.Second), Result: string(in.Result),
		Message: in.Message, Details: in.Details, Cause: in.Cause, Correction: in.Correction,
		DecidedAt: in.DecidedAt.Time,
	}
}

func lostAnswerToCRD(in *apiv1.StorageLostAnswer) *crdv1alpha1.StorageLostAnswer {
	return &crdv1alpha1.StorageLostAnswer{
		Requester: in.Requester, At: metav1.NewTime(in.At), Result: crdv1alpha1.StorageLostResult(in.Result),
		Message: in.Message, Details: in.Details, Cause: in.Cause, Correction: in.Correction,
		DecidedAt: metav1.NewTime(in.DecidedAt),
	}
}

// lostAnswerCondition is the condition LostRequest that carries answer.
func lostAnswerCondition(answer *apiv1.StorageLostAnswer, generation int64) metav1.Condition {
	status := metav1.ConditionTrue
	if answer.Result == apiv1.StorageLostRefused || answer.Result == apiv1.StorageLostFailed {
		status = metav1.ConditionFalse
	}

	return metav1.Condition{
		Type: crdv1alpha1.StoragePoolConditionLostRequest, Status: status, Reason: answer.Result,
		Message: answer.Message, ObservedGeneration: generation,
	}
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

// SetPoolLostAnswer implements store.PoolLostAnswers: it writes the
// answer and the condition LostRequest into the pool's status.
func (s *storagePools) SetPoolLostAnswer(ctx context.Context, node, pool string, answer *apiv1.StorageLostAnswer) error {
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
		existing.Status.LostRequest = lostAnswerToCRD(answer)
		meta.SetStatusCondition(&existing.Status.Conditions, lostAnswerCondition(answer, existing.Generation))

		return s.c.Status().Patch(ctx, &existing, ctrlclient.MergeFromWithOptions(base, ctrlclient.MergeFromWithOptimisticLock{}))
	}), "record the answer to the lost request of StoragePool %s/%s", node, pool)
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
