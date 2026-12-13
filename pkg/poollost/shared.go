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

package poollost

import (
	"context"
	"slices"
	"strings"

	"github.com/cockroachdb/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
)

// decideSpace answers a request on a shared pool: the loss belongs to
// the space, so the whole space and every pool of it are declared lost
// (docs/storage-pool-lost.md 4.2).
func (d *Decider) decideSpace(ctx context.Context, pool *apiv1.StoragePool, req *apiv1.StorageLostRequest) (*apiv1.StorageLostAnswer, error) {
	shared, ok := d.Store.(store.SharedStore)
	if !ok {
		return nil, store.ErrNoSharedStore
	}

	space, err := shared.SharedSpaces().Get(ctx, pool.SharedSpaceID)
	if err != nil {
		return nil, errors.Wrapf(err, "read shared space %s", pool.SharedSpaceID)
	}

	pools, err := spacePools(ctx, d.Store, space.Name)
	if err != nil {
		return nil, err
	}

	// A space lost already is finished and answered so whatever the
	// request's age: an earlier decision may have left pools unmarked.
	if space.Spec.Lost != nil {
		return finishSpaceLost(ctx, d.Store, &space, pools, pool)
	}

	refused := d.expired(req)
	if refused != nil {
		return refusedAnswer(pool, refused), nil
	}

	online, refused := d.spaceMembers(ctx, shared, &space, pools)

	var reports []probeReport

	if refused == nil && len(online) > 0 {
		reports, refused = d.probe(ctx, online)
	}

	if refused == nil {
		refused = refuseShared(&space, reports)
	}

	if refused != nil {
		return refusedAnswer(pool, refused), nil
	}

	lost := lostRecord(pool, req)

	err = markSpaceLost(ctx, d.Store, shared, space.Name, pools, lost)
	if err != nil {
		return nil, err
	}

	d.recordLost(ctx, pools, lost, reports, space.Name)

	return d.declared(ctx, pools, space.Name), nil
}

// markSpaceLost records the loss on the space, then on every pool of it.
func markSpaceLost(
	ctx context.Context, st store.Store, shared store.SharedStore, spaceID string, pools []apiv1.StoragePool, lost *apiv1.StorageLost,
) error {
	err := shared.SharedSpaces().MarkLost(ctx, spaceID, &crdv1alpha1.StorageLost{
		At: metav1.NewTime(lost.At), Requester: lost.Requester, Pool: lost.Pool,
	})
	if err != nil {
		return errors.Wrapf(err, "mark shared space %s lost", spaceID)
	}

	return markPoolsLost(ctx, st, pools, lost)
}

// finishSpaceLost answers a request on a pool of a space that is lost
// already: it only finishes marking the pools an earlier decision may
// have left.
func finishSpaceLost(
	ctx context.Context, st store.Store, space *crdv1alpha1.SharedSpace, pools []apiv1.StoragePool, pool *apiv1.StoragePool,
) (*apiv1.StorageLostAnswer, error) {
	lost := &apiv1.StorageLost{At: space.Spec.Lost.At.Time, Requester: space.Spec.Lost.Requester, Pool: space.Spec.Lost.Pool}

	err := markPoolsLost(ctx, st, pools, lost)
	if err != nil {
		return nil, err
	}

	marked := *pool
	marked.Lost = lost

	return AlreadyLost(&marked), nil
}

// spacePools lists every pool of the space.
func spacePools(ctx context.Context, st store.Store, spaceID string) ([]apiv1.StoragePool, error) {
	all, err := st.StoragePools().List(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "list storage pools")
	}

	var pools []apiv1.StoragePool

	for i := range all {
		if all[i].SharedSpaceID == spaceID {
			pools = append(pools, all[i])
		}
	}

	return pools, nil
}

func markPoolsLost(ctx context.Context, st store.Store, pools []apiv1.StoragePool, lost *apiv1.StorageLost) error {
	for i := range pools {
		err := markPoolLost(ctx, st, &pools[i], lost)
		if err != nil {
			return err
		}
	}

	return nil
}

// spaceMembers returns the pools of the space on ONLINE nodes, which are
// probed. A member that is not ONLINE and not fenced refuses the request
// if it may still map a volume of the space: it may still write (4.4).
func (d *Decider) spaceMembers(
	ctx context.Context, shared store.SharedStore, space *crdv1alpha1.SharedSpace, pools []apiv1.StoragePool,
) ([]apiv1.StoragePool, *refusal) {
	var (
		online  []apiv1.StoragePool
		offline []apiv1.StoragePool
	)

	for i := range pools {
		node, err := d.Store.Nodes().GetUncached(ctx, pools[i].NodeName)
		if err == nil && strings.EqualFold(node.ConnectionStatus, apiv1.NodeTypeOnline) {
			online = append(online, pools[i])

			continue
		}

		if !memberFenced(space, pools[i].NodeName) {
			offline = append(offline, pools[i])
		}
	}

	if len(offline) == 0 {
		return online, nil
	}

	volumes, err := shared.SharedVolumes().List(ctx)
	if err != nil {
		return nil, &refusal{message: "cannot list the volumes of shared space " + space.Name + ": " + err.Error()}
	}

	for i := range offline {
		mapping := memberMapping(space.Name, &offline[i], volumes)
		if mapping == "" {
			continue
		}

		node := offline[i].NodeName

		return nil, &refusal{
			message: "node " + node + " is not ONLINE and not fenced, and its last report shows a mapping of the space: " + mapping,
			cause:   "a member that may still map a volume of the space may still write to it",
			correction: "use `node lost " + node + "` for a node that is gone, or put the node.kubernetes.io/out-of-service " +
				"taint on a node that is powered off; the member is then fenced and no longer counts",
		}
	}

	return online, nil
}

// memberFenced tells whether the space's members fence node.
func memberFenced(space *crdv1alpha1.SharedSpace, node string) bool {
	for i := range space.Spec.Members {
		if naming.Same(space.Spec.Members[i].Node, node) {
			return space.Spec.Members[i].Fenced
		}
	}

	return false
}

// memberMapping names what the last reports show the pool's node maps
// of the space: a volume it is attached to or has not confirmed it let
// go of, or a device its last probe found. Empty when there is none.
func memberMapping(spaceID string, pool *apiv1.StoragePool, volumes []crdv1alpha1.SharedVolume) string {
	var mapped []string

	for i := range volumes {
		vol := &volumes[i]
		if vol.Spec.SharedSpaceID != spaceID || slices.ContainsFunc(vol.Spec.Attach.Fenced, func(f crdv1alpha1.SharedVolumeFence) bool {
			return naming.Same(f.Node, pool.NodeName)
		}) {
			continue
		}

		attached := slices.ContainsFunc(vol.Spec.Attach.Nodes, func(n string) bool { return naming.Same(n, pool.NodeName) })
		releasing := slices.ContainsFunc(vol.Spec.Attach.Releasing, func(r crdv1alpha1.SharedVolumeRelease) bool {
			return naming.Same(r.Node, pool.NodeName)
		})

		if attached || releasing {
			mapped = append(mapped, "volume "+vol.Name)
		}
	}

	if pool.Probe != nil {
		mapped = append(mapped, pool.Probe.Active...)
	}

	return strings.Join(mapped, ", ")
}

// refuseShared decides on the probe answers of the space's ONLINE
// members: none may see the VG with the recorded UUID, and none may be
// unsure (4.4).
func refuseShared(space *crdv1alpha1.SharedSpace, reports []probeReport) *refusal {
	for _, report := range reports {
		switch {
		case hangs(report.probe):
			return hangRefusal("node "+report.node, "the LUN of shared space "+space.Name, report.probe)
		case report.probe.Unknown != "":
			return &refusal{
				message:    "node " + report.node + " could not tell whether it sees the volume group of shared space " + space.Name,
				cause:      report.probe.Unknown,
				correction: "fix what keeps the node's probe from answering, or fence the node, and call again",
			}
		case report.probe.BackingPresent:
			return &refusal{
				message: "node " + report.node + " sees the volume group " + space.Spec.VGName + " of shared space " +
					space.Name + " with its recorded UUID " + space.Status.VGUUID,
				cause:      "a space whose volume group a member sees is not lost",
				correction: "find why the other members do not see it; a path that is broken on some nodes is not a lost LUN",
			}
		}
	}

	return nil
}
