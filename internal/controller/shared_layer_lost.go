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
	"strings"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
)

// lostLayerRecheck is how often a deleted layer of a lost space is looked
// at while a node still lists a device of it.
const lostLayerRecheck = 10 * time.Second

// lostSpace reads the layer's space and says whether it is marked lost.
// A space whose object is not there is not taken for lost, as for the
// volumes (lostRelease): the mark is the operator's statement, and a
// lost space's object stays while a layer names it.
func lostSpace(ctx context.Context, cli client.Client, spaceID string) (*blockstoriov1alpha1.SharedSpace, bool, error) {
	var space blockstoriov1alpha1.SharedSpace

	err := cli.Get(ctx, client.ObjectKey{Name: spaceID}, &space)
	if err != nil {
		if client.IgnoreNotFound(err) == nil {
			return nil, false, nil
		}

		return nil, false, fmt.Errorf("read shared space %s: %w", spaceID, err)
	}

	if space.Spec.Lost == nil {
		return nil, false, nil
	}

	return &space, true, nil
}

// lostLayerMapped says whether a node of the lost space still lists a
// device of the layer among its leftovers (docs/shared-lun-snapshots.md,
// the lost space). The layer's LV device carries LVM-<vguuid><lvuuid>;
// with the LV's UUID unknown, any LV device of the space counts.
func lostLayerMapped(space *blockstoriov1alpha1.SharedSpace, item *blockstoriov1alpha1.SharedLayer) bool {
	prefix := "LVM-" + strings.ReplaceAll(space.Status.VGUUID, "-", "") + strings.ReplaceAll(item.Status.LVUUID, "-", "")

	for i := range space.Status.LostLeftovers {
		for _, dev := range space.Status.LostLeftovers[i].Devices {
			if strings.HasPrefix(dev, prefix) {
				return true
			}
		}
	}

	return false
}

// releaseLost drops the finalizer of a deleted layer of a lost space
// without the LV's removal, which no coordinator runs there, once no
// node lists a device of it.
func (r *SharedLayerReconciler) releaseLost(ctx context.Context, item *blockstoriov1alpha1.SharedLayer,
	space *blockstoriov1alpha1.SharedSpace,
) (bool, error) {
	if lostLayerMapped(space, item) {
		logf.FromContext(ctx).V(1).Info("a node still lists a device of a layer of a lost space", "layer", item.Name)

		return false, nil
	}

	return true, r.dropFinalizer(ctx, item)
}
