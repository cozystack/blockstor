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

package controllers

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/validate"
)

// errLayerStackNotPinned reports an RD that leaves its layer stack to its
// resource group, which the controller has not yet written onto it.
var errLayerStackNotPinned = errors.New("the resource definition's layer stack comes from its group and is not pinned yet")

// errLayerStackRefused reports a stack the satellite will not build: one
// the layer-stack validator refuses, in the definition or in the group it
// would be pinned from.
var errLayerStackRefused = errors.New("layer stack refused")

// layerStackRefusedReason is the Event reason for a replica left unbuilt
// because its stack is one the satellite cannot build as written.
const layerStackRefusedReason = "LayerStackRefused"

// layerStackPinRequeue is how soon a replica waiting on the pin is tried
// again; the controller pins on the definition's own reconcile.
const layerStackPinRequeue = 2 * time.Second

// checkLayerStackPinned refuses an RD whose layer stack is empty while
// its resource group sets one.
//
// Every reader on the data path (the intent, the DRBD gate, the LUKS
// passphrase) reads rd.Spec.LayerStack, and an empty one there means the
// default stack, which has no LUKS. An RD created without a stack, by
// kubectl or GitOps or a door that does not copy the group's, would then
// go to disk unencrypted while the gates that resolve through the group
// called it encrypted. The stack is fixed once, by the controller, which
// knows whether the definition already holds data under the default stack
// (ResourceDefinitionReconciler.pinLayerStack); the satellite waits for
// that rather than resolve it a second time and disagree.
//
// A group that is gone, or sets no stack, leaves the default in force, as
// before. A group that cannot be read fails closed.
//
// A stack the layer-stack validator refuses, on the definition or on the
// group, is reported as errLayerStackRefused (refuseUnbuildableStack).
func (r *ResourceReconciler) checkLayerStackPinned(ctx context.Context, rd *blockstoriov1alpha1.ResourceDefinition) error {
	if len(rd.Spec.LayerStack) > 0 {
		return refuseUnbuildableStack(rd.Spec.LayerStack, "resource definition "+rd.Name)
	}

	if rd.Spec.ResourceGroupName == "" {
		return nil
	}

	var rg blockstoriov1alpha1.ResourceGroup

	// The RD keeps the group's name as the operator spelled it; the CR is
	// stored under the folded one.
	err := r.Get(ctx, client.ObjectKey{Name: naming.Key(rd.Spec.ResourceGroupName)}, &rg)
	if apierrors.IsNotFound(err) {
		return nil
	}

	if err != nil {
		return errors.Wrapf(err, "read resource group %q for the layer stack of %q", rd.Spec.ResourceGroupName, rd.Name)
	}

	if len(rg.Spec.SelectFilter.LayerStack) == 0 {
		return nil
	}

	// The controller does not pin a stack the validator refuses, so a
	// definition in such a group would wait for a pin that never comes.
	err = refuseUnbuildableStack(rg.Spec.SelectFilter.LayerStack, "resource group "+rg.Name)
	if err != nil {
		return err
	}

	return errors.Wrapf(errLayerStackNotPinned, "%q in group %q", rd.Name, rd.Spec.ResourceGroupName)
}

// refuseUnbuildableStack returns errLayerStackRefused for a stack the
// layer-stack validator refuses, naming where the stack came from.
//
// The satellite asks whether a stack contains a layer and applies the
// layers it finds in one fixed order, storage, then LUKS, then DRBD. A
// stack in any other order is not refused by that code, it is rebuilt:
// LUKS,DRBD,STORAGE came up as DRBD,LUKS,STORAGE, with no LUKS on a
// diskless replica, and nobody was told. The REST and CLI doors and CRD
// admission refuse such a stack now, but one written before they did is
// still stored, and building it is the one thing the satellite must not
// do.
func refuseUnbuildableStack(stack []string, owner string) error {
	err := validate.LayerStack(stack)
	if err != nil {
		return fmt.Errorf("%w: the layer stack %s of %s: %w", errLayerStackRefused, strings.Join(stack, ","), owner, err)
	}

	return nil
}

// gateLayerStack decides whether runApply may go on with rd's stack, and
// what the pass returns when it may not. An unpinned stack is waited for.
// A refused one leaves the replica as it is, with a warning Event saying
// why, and is not retried on a timer: nothing but a write to the
// definition or the group can change the answer, and either one
// reconciles the replica again.
func (r *ResourceReconciler) gateLayerStack(
	ctx context.Context, res *blockstoriov1alpha1.Resource, rd *blockstoriov1alpha1.ResourceDefinition, logger logr.Logger,
) (ctrl.Result, bool, error) {
	err := r.checkLayerStackPinned(ctx, rd)

	switch {
	case err == nil:
		return ctrl.Result{}, true, nil
	case errors.Is(err, errLayerStackNotPinned):
		logger.Info("waiting for the controller to pin the layer stack", "rd", rd.Name)

		return ctrl.Result{RequeueAfter: layerStackPinRequeue}, false, nil
	case errors.Is(err, errLayerStackRefused):
		logger.Info("layer stack refused, nothing applied", "rd", rd.Name, "reason", err.Error())

		if r.Config.Recorder != nil {
			r.Config.Recorder.Eventf(res, nil, corev1.EventTypeWarning, layerStackRefusedReason, "Apply", "%s",
				eventNote("nothing applied, the satellite would build another stack than the one stored: "+
					err.Error()+"; set a supported stack on the resource definition"))
		}

		return ctrl.Result{}, false, nil
	default:
		return ctrl.Result{}, false, err
	}
}
