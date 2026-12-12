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

package attacher

import (
	"context"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
)

// maxCutMessage is the longest message a cut's report carries.
const maxCutMessage = 1024

// cutSpec is the cut the volume's switch is put into; nil switches
// alone.
func (a *Attacher) cutSpec(ctx context.Context, vol *crdv1alpha1.SharedVolume) (*supervisor.CutSpec, error) {
	spec, inCut, err := a.cutOf(ctx, vol)
	if err != nil || !inCut {
		return nil, err
	}

	return &spec, nil
}

// cutOf is the cut the writer puts vol's switch into
// (docs/shared-lun-snapshots.md S24): the volume's spec.cut, on this
// node, before its deadline, with the cut's volumes named as the pod
// names them. It reports false when the volume switches alone: no cut,
// a cut of another node, one past its deadline, or one with a volume
// gone, which could never take.
func (a *Attacher) cutOf(ctx context.Context, vol *crdv1alpha1.SharedVolume) (supervisor.CutSpec, bool, error) {
	cut := vol.Spec.Cut
	if cut == nil || !naming.Same(cut.Node, a.Node) || !a.now().Before(cut.Deadline.Time) {
		return supervisor.CutSpec{}, false, nil
	}

	names := make([]string, 0, len(cut.Volumes))

	for _, name := range cut.Volumes {
		var member crdv1alpha1.SharedVolume

		err := a.Client.Get(ctx, client.ObjectKey{Name: name}, &member)
		if apierrors.IsNotFound(err) {
			return supervisor.CutSpec{}, false, nil
		}

		if err != nil {
			return supervisor.CutSpec{}, false, fmt.Errorf("read shared volume %s of the cut %s: %w", name, cut.ID, err)
		}

		names = append(names, thin.VDUSEName(member.Spec.ResourceDefinition, member.Spec.VolumeNumber))
	}

	return supervisor.CutSpec{ID: cut.ID, Volumes: names, Expires: cut.Deadline.Time}, true, nil
}

func (a *Attacher) now() time.Time {
	if a.Now != nil {
		return a.Now()
	}

	return time.Now()
}

// cutReport is the writer's report of how the cut of vol's spec ended;
// nil while it has not, or when the volume has no cut.
func cutReport(vol *crdv1alpha1.SharedVolume, status *supervisor.CutStatus) *crdv1alpha1.ResourceSharedCut {
	if vol.Spec.Cut == nil || status == nil || status.ID != vol.Spec.Cut.ID || status.Result == "" {
		return nil
	}

	result := crdv1alpha1.ResourceSharedCutFailed
	if status.Result == supervisor.CutTaken {
		result = crdv1alpha1.ResourceSharedCutTaken
	}

	message := status.Message
	if len(message) > maxCutMessage {
		message = message[:maxCutMessage]
	}

	return &crdv1alpha1.ResourceSharedCut{ID: status.ID, Result: result, Message: message}
}
