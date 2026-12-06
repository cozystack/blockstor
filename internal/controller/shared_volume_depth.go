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

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
)

// chainDepth is the depth of each qcow2 volume's chain: the frozen
// layers behind its top (docs/shared-lun-snapshots.md S17).
var chainDepth = promauto.With(metrics.Registry).NewGaugeVec(prometheus.GaugeOpts{
	Name: "blockstor_shared_volume_chain_depth",
	Help: "Frozen layers behind the top of a qcow2 shared volume.",
}, []string{metricVolume})

// reportDepth keeps the volume's depth gauge and its ChainDeep condition
// (S17): True while its chain is deeper than MaxChainDepth. Nothing is
// refused or flattened. A volume that goes loses its gauge.
func (r *SharedVolumeReconciler) reportDepth(ctx context.Context, vol *blockstoriov1alpha1.SharedVolume) error {
	if vol.Spec.Format != blockstoriov1alpha1.SharedVolumeFormatQcow2 {
		return nil
	}

	if !vol.DeletionTimestamp.IsZero() {
		chainDepth.DeleteLabelValues(vol.Name)

		return nil
	}

	depth := len(vol.Spec.Chain)
	chainDepth.WithLabelValues(vol.Name).Set(float64(depth))

	status, reason := metav1.ConditionFalse, "Shallow"
	if depth > blockstoriov1alpha1.MaxChainDepth {
		status, reason = metav1.ConditionTrue, "Deep"
	}

	cond := meta.FindStatusCondition(vol.Status.Conditions, blockstoriov1alpha1.SharedVolumeConditionChainDeep)
	if cond == nil && status == metav1.ConditionFalse {
		return nil
	}

	message := fmt.Sprintf("%d frozen layers behind the top, %d at most before this condition",
		depth, blockstoriov1alpha1.MaxChainDepth)
	if cond != nil && cond.Status == status && cond.Message == message {
		return nil
	}

	next := vol.DeepCopy()
	meta.SetStatusCondition(&next.Status.Conditions, metav1.Condition{
		Type: blockstoriov1alpha1.SharedVolumeConditionChainDeep, Status: status, Reason: reason, Message: message,
	})

	err := r.Status().Update(ctx, next)
	if err != nil {
		return fmt.Errorf("report the chain depth of %s: %w", vol.Name, err)
	}

	return nil
}
