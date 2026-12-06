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

package store

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
)

// The obj_refs keys of a pool report, as upstream spells them.
const (
	reportRefNode     = "Node"
	reportRefStorPool = "StorPool"
)

// sharedPoolWarning is the ret_code of a pool report that warns about the
// shared space's persistent reservation: upstream MASK_WARN with the
// storage-pool subject, so `linstor sp l` renders State as Warning.
const sharedPoolWarning = apiv1.APICallRcMaskWarn | apiv1.APICallRcMaskStorPool

// DecorateSharedPools adds to each pool of a shared space the warnings of
// docs/shared-lun.md 9.6 (D48): the LUN serves no reservation, the target
// does not persist it, the pool's node is fenced, or its key cannot be
// registered. A space that cannot be read adds nothing.
func DecorateSharedPools(ctx context.Context, st Store, pools []apiv1.StoragePool) {
	shared, ok := st.(SharedStore)
	if !ok {
		return
	}

	spaces := map[string]*crdv1alpha1.SharedSpace{}

	for i := range pools {
		spaceID := pools[i].SharedSpaceID
		if spaceID == "" || !apiv1.IsSharedPoolKind(pools[i].ProviderKind) {
			continue
		}

		space, seen := spaces[spaceID]
		if !seen {
			got, err := shared.SharedSpaces().Get(ctx, spaceID)
			if err == nil {
				space = &got
			}

			spaces[spaceID] = space
		}

		if space != nil {
			pools[i].Reports = append(pools[i].Reports, reservationWarnings(space, &pools[i])...)
			spaceCapacity(space, &pools[i])
		}
	}
}

// spaceCapacity puts on pool the capacity of its space as the space's
// coordinator last recorded it (docs/shared-lun.md 4.4). The volume
// group is one for every node, so every node's row shows the same
// number, and a node whose satellite stopped reporting does not show a
// stale one that a scheduler would take. A node that does not see the
// volume group keeps its own row, as does a space that has recorded no
// capacity yet.
func spaceCapacity(space *crdv1alpha1.SharedSpace, pool *apiv1.StoragePool) {
	if pool.PoolMissing || space.Status.TotalCapacity == 0 {
		return
	}

	pool.TotalCapacity = space.Status.TotalCapacity
	pool.FreeCapacity = space.Status.FreeCapacity
}

// reservationWarnings are the warnings of one pool of space.
func reservationWarnings(space *crdv1alpha1.SharedSpace, pool *apiv1.StoragePool) []apiv1.APICallRc {
	refs := map[string]string{reportRefNode: pool.NodeName, reportRefStorPool: pool.StoragePoolName}
	warn := func(message, cause string) apiv1.APICallRc {
		return apiv1.APICallRc{RetCode: sharedPoolWarning, Message: message, Cause: cause, ObjRefs: refs}
	}

	var out []apiv1.APICallRc

	if msg, cause := SpaceReservationWarning(space); msg != "" {
		if pool.ProviderKind == apiv1.StoragePoolKindSharedLVMQcow2 {
			msg += qcow2Untrusted
		}

		out = append(out, warn(msg, cause))
	}

	if msg, cause := nodeReservationWarning(space, pool.NodeName); msg != "" {
		out = append(out, warn(msg, cause))
	}

	return out
}

// nodeReservationWarning is the warning about node on a space whose
// reservation is held or being enabled: fenced (D51, the controller's
// decision), its keys preempted or not yet, its registration checks
// reaching no decision for several passes (m2 of review r5), or its key
// not registered with the reason its satellite gave.
func nodeReservationWarning(space *crdv1alpha1.SharedSpace, node string) (string, string) {
	r := space.Status.Reservations
	if space.Spec.Reservations == crdv1alpha1.SharedSpaceReservationsDisabled ||
		(r.State != crdv1alpha1.SharedSpaceReservationsEnabled && r.State != crdv1alpha1.SharedSpaceReservationsEnabling) {
		return "", ""
	}

	member, ok := attach.Member(space, node)
	seen, _ := attach.Observed(space, node)

	switch {
	case !ok:
		return "", ""
	case attach.Preempted(space, node):
		return fmt.Sprintf("node %s is fenced on shared space %s (reservation key preempted); its volumes are "+
			"stopped", node, space.Name), member.Evidence
	case member.Fenced && r.State == crdv1alpha1.SharedSpaceReservationsEnabled:
		return fmt.Sprintf("node %s is being fenced on shared space %s; its volumes stay where they are until its "+
			"reservation keys are preempted", node, space.Name), member.Evidence
	case !member.Fenced && seen.KeyEpoch == member.KeyEpoch:
		return reportWarning(space.Name, node, &seen)
	default:
		return "", ""
	}
}

// reportWarning is the warning about what node's satellite reported at
// the member's epoch: its registration checks reaching no decision for
// several passes (m2 of review r5), or its key not registered.
func reportWarning(spaceName, node string, seen *crdv1alpha1.SharedSpaceNodeReservation) (string, string) {
	switch {
	case seen.State == crdv1alpha1.SharedSpaceNodeRegistered && seen.CheckFailing != "":
		msg := fmt.Sprintf("node %s cannot check its reservation key on shared space %s; the registration is kept "+
			"and the check repeated", node, spaceName)
		if seen.CheckStuck {
			msg += ", but no new volume of the space is placed on it"
		}

		return msg, seen.CheckFailing
	case seen.State == crdv1alpha1.SharedSpaceNodeUnregistered && seen.Reason != "":
		return fmt.Sprintf("node %s cannot register its reservation key on shared space %s; no volume of the space "+
			"is attached on it", node, spaceName), seen.Reason
	default:
		return "", ""
	}
}

// trustedOnly is what a space without a working reservation means for an
// unreachable node (docs/shared-lun.md 9.2).
const trustedOnly = "the volumes of an unreachable node move to another node only on the out-of-service " +
	"taint or node lost, which are trusted as given without the storage stopping the node"

// qcow2Untrusted is what the same holds for a qcow2 pool
// (docs/shared-lun-qcow2.md 2.5, QN11): a false statement lets a second
// daemon open an image the first still writes.
const qcow2Untrusted = "; on this qcow2 pool such a statement made while the node still runs lets a second " +
	"daemon open an image the first still writes, which can corrupt the image's metadata beyond what " +
	"qemu-img check repairs"

// dmCoordinatorCause says why a space stays without reservations whatever
// its state says: its coordinator cannot send reservation commands
// through its device, and no other member took over (M2 of review r4).
func dmCoordinatorCause(space *crdv1alpha1.SharedSpace) (string, bool) {
	coord := space.Status.Coordinator.Node
	if seen, ok := attach.Observed(space, coord); ok && coord != "" && reservation.DeviceUnsupported(seen.Reason) {
		return fmt.Sprintf("the coordinator, node %s, cannot probe: %s; no other member whose device takes "+
			"reservation commands is ONLINE to take over", coord, seen.Reason), true
	}

	return "", false
}

// unprobedCause says why a space has no reservation state yet: the
// probe is retried with a reason, or has not run.
func unprobedCause(space *crdv1alpha1.SharedSpace) string {
	if c := meta.FindStatusCondition(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionReservations); c != nil &&
		c.Reason == coordinator.ReasonProbeRetrying && c.Message != "" {
		return c.Message
	}

	return "the coordinator has not read the LUN's reservation state yet"
}

// SpaceReservationWarning is the warning about the space as a whole, or
// none when its reservation is held and persists through a power loss.
func SpaceReservationWarning(space *crdv1alpha1.SharedSpace) (string, string) {
	r := space.Status.Reservations
	notEnabled := func(cause string) (string, string) {
		return fmt.Sprintf("shared space %s: persistent reservations are not enabled yet: %s; until they are, %s",
			space.Name, cause, trustedOnly), cause
	}

	if space.Spec.Reservations == crdv1alpha1.SharedSpaceReservationsDisabled {
		return fmt.Sprintf("shared space %s: persistent reservations are disabled; %s", space.Name, trustedOnly),
			"spec.reservations is Disabled"
	}

	// A coordinator on a device-mapper device leaves the state as it
	// found it, Disabled or Enabling included (m1 of review r5).
	if r.State != crdv1alpha1.SharedSpaceReservationsEnabled && r.State != crdv1alpha1.SharedSpaceReservationsUnsupported {
		if cause, ok := dmCoordinatorCause(space); ok {
			return notEnabled(cause)
		}
	}

	switch r.State {
	case crdv1alpha1.SharedSpaceReservationsStateDisabled:
		return notEnabled("spec.reservations is Auto again, and the coordinator has not probed the LUN since")
	case crdv1alpha1.SharedSpaceReservationsUnsupported:
		return fmt.Sprintf("shared space %s: the LUN does not support persistent reservations; %s", space.Name,
			trustedOnly), r.Reason
	case "":
		return notEnabled(unprobedCause(space))
	case crdv1alpha1.SharedSpaceReservationsEnabling:
		return fmt.Sprintf("shared space %s: persistent reservations are being enabled; until they are, %s",
			space.Name, trustedOnly), "waiting for the nodes with volumes mapped to register their keys"
	case crdv1alpha1.SharedSpaceReservationsEnabled:
		if !r.PersistThroughPowerLoss {
			return fmt.Sprintf("shared space %s: the target does not persist reservations through a power loss; "+
				"fences are lost if the target restarts", space.Name), r.Reason
		}
	}

	return "", ""
}
