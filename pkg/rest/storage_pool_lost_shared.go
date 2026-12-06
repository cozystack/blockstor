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

package rest

import (
	"context"
	"net/http"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
)

// declareSpaceLost is `sp lost` of a shared pool: the loss belongs to the
// space, so the whole space and every pool of it are declared lost
// (docs/storage-pool-lost.md 4.2).
func (s *Server) declareSpaceLost(w http.ResponseWriter, r *http.Request, pool *apiv1.StoragePool) {
	ctx := r.Context()

	shared, ok := s.Store.(store.SharedStore)
	if !ok {
		writeError(w, http.StatusNotImplemented, store.ErrNoSharedStore.Error())

		return
	}

	space, err := shared.SharedSpaces().Get(ctx, pool.SharedSpaceID)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	pools, err := s.spacePools(ctx, space.Name)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	if space.Spec.Lost != nil {
		s.finishSpaceLost(ctx, w, &space, pools, pool)

		return
	}

	online, refusal := s.spaceMembers(ctx, shared, &space, pools)

	var reports []probeReport

	if refusal == nil && len(online) > 0 {
		reports, refusal = s.probe(ctx, online)
	}

	if refusal == nil {
		refusal = refuseShared(&space, reports)
	}

	if refusal != nil {
		writeLostRefusal(w, pool, refusal)

		return
	}

	lost := s.lostRecord(r, pool)

	err = s.markSpaceLost(ctx, shared, space.Name, pools, lost)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	s.recordLost(ctx, pools, lost, reports, space.Name)
	s.writeLost(ctx, w, pools, space.Name)
}

// markSpaceLost records the loss on the space, then on every pool of it.
func (s *Server) markSpaceLost(ctx context.Context, shared store.SharedStore, spaceID string, pools []apiv1.StoragePool, lost *apiv1.StorageLost) error {
	err := shared.SharedSpaces().MarkLost(ctx, spaceID, &crdv1alpha1.StorageLost{
		At: metav1.NewTime(lost.At), Requester: lost.Requester, Pool: lost.Pool,
	})
	if err != nil {
		return err //nolint:wrapcheck // surfaced via writeStoreError
	}

	return s.markPoolsLost(ctx, pools, lost)
}

// finishSpaceLost answers a second call, or one on another pool of a lost
// space: it only finishes marking the pools a first call may have left.
func (s *Server) finishSpaceLost(ctx context.Context, w http.ResponseWriter, space *crdv1alpha1.SharedSpace, pools []apiv1.StoragePool, pool *apiv1.StoragePool) {
	lost := &apiv1.StorageLost{At: space.Spec.Lost.At.Time, Requester: space.Spec.Lost.Requester, Pool: space.Spec.Lost.Pool}

	err := s.markPoolsLost(ctx, pools, lost)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	pool.Lost = lost
	writeAlreadyLost(w, pool)
}

// spacePools lists every pool of the space.
func (s *Server) spacePools(ctx context.Context, spaceID string) ([]apiv1.StoragePool, error) {
	all, err := s.Store.StoragePools().List(ctx)
	if err != nil {
		return nil, err //nolint:wrapcheck // surfaced via writeStoreError
	}

	var pools []apiv1.StoragePool

	for i := range all {
		if all[i].SharedSpaceID == spaceID {
			pools = append(pools, all[i])
		}
	}

	return pools, nil
}

func (s *Server) markPoolsLost(ctx context.Context, pools []apiv1.StoragePool, lost *apiv1.StorageLost) error {
	for i := range pools {
		err := s.markPoolLost(ctx, &pools[i], lost)
		if err != nil {
			return err
		}
	}

	return nil
}

// spaceMembers returns the pools of the space on ONLINE nodes, which are
// probed. A member that is not ONLINE and not fenced refuses the call if
// it may still map a volume of the space: it may still write (4.4).
func (s *Server) spaceMembers(ctx context.Context, shared store.SharedStore, space *crdv1alpha1.SharedSpace, pools []apiv1.StoragePool) ([]apiv1.StoragePool, *lostRefusal) {
	var (
		online  []apiv1.StoragePool
		offline []apiv1.StoragePool
	)

	for i := range pools {
		node, err := s.Store.Nodes().GetUncached(ctx, pools[i].NodeName)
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
		return nil, &lostRefusal{message: "cannot list the volumes of shared space " + space.Name + ": " + err.Error()}
	}

	for i := range offline {
		mapping := memberMapping(space.Name, &offline[i], volumes)
		if mapping == "" {
			continue
		}

		node := offline[i].NodeName

		return nil, &lostRefusal{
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
func refuseShared(space *crdv1alpha1.SharedSpace, reports []probeReport) *lostRefusal {
	for _, report := range reports {
		switch {
		case hangs(report.probe):
			return hangRefusal("node "+report.node, "the LUN of shared space "+space.Name, report.probe)
		case report.probe.Unknown != "":
			return &lostRefusal{
				message:    "node " + report.node + " could not tell whether it sees the volume group of shared space " + space.Name,
				cause:      report.probe.Unknown,
				correction: "fix what keeps the node's probe from answering, or fence the node, and call again",
			}
		case report.probe.BackingPresent:
			return &lostRefusal{
				message: "node " + report.node + " sees the volume group " + space.Spec.VGName + " of shared space " +
					space.Name + " with its recorded UUID " + space.Status.VGUUID,
				cause:      "a space whose volume group a member sees is not lost",
				correction: "find why the other members do not see it; a path that is broken on some nodes is not a lost LUN",
			}
		}
	}

	return nil
}
