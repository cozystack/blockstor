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
	"time"

	ctrl "sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
)

// lostVolumeRecheck is how often a deleted volume of a lost space is
// looked at while a node still reports a mapping of it.
const lostVolumeRecheck = 10 * time.Second

// lostRelease says whether a deleted volume's finalizer may go without
// an lvremove (docs/storage-pool-lost.md 4.2): its space is lost, so no
// coordinator removes the LV, and no node reports a mapping of it any
// more. lost is false for a volume of a working space.
func (r *SharedVolumeReconciler) lostRelease(ctx context.Context, vol *blockstoriov1alpha1.SharedVolume) (bool, bool, error) {
	var space blockstoriov1alpha1.SharedSpace

	err := r.Get(ctx, ctrl.ObjectKey{Name: vol.Spec.SharedSpaceID}, &space)
	if err != nil {
		return false, false, ctrl.IgnoreNotFound(err)
	}

	if space.Spec.Lost == nil {
		return false, false, nil
	}

	var replicas blockstoriov1alpha1.ResourceList

	err = r.List(ctx, &replicas)
	if err != nil {
		return true, false, fmt.Errorf("list resources: %w", err)
	}

	for i := range replicas.Items {
		res := &replicas.Items[i]
		if !naming.Same(res.Spec.ResourceDefinitionName, vol.Spec.ResourceDefinition) {
			continue
		}

		for j := range res.Status.Shared {
			if report := &res.Status.Shared[j]; report.VolumeNumber == vol.Spec.VolumeNumber && mapped(report.State) {
				logf.FromContext(ctx).V(1).Info("a node still reports a mapping of a volume of a lost space",
					"volume", vol.Name, "node", res.Spec.NodeName, "state", report.State)

				return true, false, nil
			}
		}
	}

	return true, true, nil
}

// mapped says whether a replica's report is of a mapping on its node.
func mapped(state blockstoriov1alpha1.ResourceSharedState) bool {
	return state != "" && state != blockstoriov1alpha1.ResourceSharedStateInactive
}
