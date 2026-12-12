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
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
)

// Refusals of the doors that create a shared pool (docs/shared-lun.md 4.3).
var (
	// ErrSharedSpaceID: the id names a Kubernetes object, the space's.
	ErrSharedSpaceID = errors.New("a shared space id must be a lowercase DNS-1123 subdomain")
	// ErrSharedKindNotServed: the node's satellite has not reported the
	// kind, so it is older than the shared kinds (11).
	ErrSharedKindNotServed = errors.New("the node's satellite does not serve this pool kind; upgrade it first")
	// ErrSharedVGName: the space's volume group is another one.
	ErrSharedVGName = errors.New("the shared space has another volume group")
	// ErrSharedVGInvalid: the pool names no plain volume group.
	ErrSharedVGInvalid = errors.New("a shared pool names a volume group, without a thin pool")
	// ErrNoSharedStore: the store does not keep shared objects.
	ErrNoSharedStore = errors.New("this store does not keep shared spaces")
	// ErrSharedSpaceLost refuses a pool of a space whose storage was
	// declared lost (docs/storage-pool-lost.md 4.2): a new LUN is a new
	// space.
	ErrSharedSpaceLost = errors.New("the shared space was declared lost; create the pool with a new shared_space id")
	// ErrLostLeftovers refuses a new space whose volume group has the
	// name of a lost space's while nodes still report devices of it
	// (docs/storage-pool-lost.md 4.2): the new space's devices would
	// collide with them or be taken for them.
	ErrLostLeftovers = errors.New("nodes still have devices of a lost shared space with this volume group name")
	// ErrSharedSpaceRemoving: the space is being removed, its last pool
	// gone (docs/shared-lun.md D61); a pool is created again once it is
	// gone, and adopts the volume group anew.
	ErrSharedSpaceRemoving = errors.New("the shared space is being removed; create the pool again once it is gone, " +
		"which adopts the volume group anew")
)

// propLvmVG is where a pool's volume group is named.
const propLvmVG = "StorDriver/LvmVg"

// sharedNodePropValue is the value of the property of D26.
const sharedNodePropValue = "true"

// RegisterSharedPool is the door of 4.3 (D55): it registers a
// node's pool of a shared space, and gives the node the property of D26 in
// the same call. A pool of a shared kind on a node without the property
// is never placed on (10.4), so the pool is created first; when the
// property cannot be written the pool is removed again.
//
// When the space does not exist yet, the space is created for the node's
// satellite to adopt the volume group it sees under the pool's name; the
// caller's beforeAdopt runs first and may refuse.
func RegisterSharedPool(ctx context.Context, st Store, node *apiv1.Node, pool *apiv1.StoragePool, beforeAdopt func() error) error {
	shared, ok := st.(SharedStore)
	if !ok {
		return ErrNoSharedStore
	}

	vgName := pool.Props[propLvmVG]

	err := checkSharedNames(pool.SharedSpaceID, vgName)
	if err != nil {
		return err
	}

	if !node.SatelliteServes(pool.ProviderKind) {
		return fmt.Errorf("%w: %s on %s", ErrSharedKindNotServed, pool.ProviderKind, node.Name)
	}

	err = ensureSharedSpace(ctx, st, shared, node.Name, pool.SharedSpaceID, vgName, beforeAdopt)
	if err != nil {
		return err
	}

	err = st.StoragePools().Create(ctx, pool)
	if err != nil {
		return err //nolint:wrapcheck // the caller maps the store's errors
	}

	// D61: the controller removes a space whose last pool is gone, and
	// starts its teardown only after a direct read past its delete finds
	// no pool. A pool created after that read sees the delete here and is
	// taken back; one created before it holds the teardown off.
	err = refuseRemoving(ctx, shared, pool.SharedSpaceID)
	if err != nil {
		rollback := st.StoragePools().Delete(ctx, pool.NodeName, pool.StoragePoolName)

		return errors.Join(err, rollback)
	}

	err = markSharedNode(ctx, st, node.Name, pool.SharedSpaceID)
	if err != nil {
		rollback := st.StoragePools().Delete(ctx, pool.NodeName, pool.StoragePoolName)

		return errors.Join(fmt.Errorf("mark %s a node of shared space %s: %w", node.Name, pool.SharedSpaceID, err), rollback)
	}

	return nil
}

// ensureSharedSpace checks that the space exists with the pool's volume
// group, or creates it for adoption from node.
func ensureSharedSpace(ctx context.Context, st Store, shared SharedStore, node, spaceID, vgName string, beforeAdopt func() error) error {
	space, err := shared.SharedSpaces().Get(ctx, spaceID)
	if err == nil {
		if space.Spec.Lost != nil {
			return fmt.Errorf("%w: %s, at %s", ErrSharedSpaceLost, spaceID, space.Spec.Lost.At.UTC().Format(time.RFC3339))
		}

		if !space.DeletionTimestamp.IsZero() {
			return fmt.Errorf("%w: %s", ErrSharedSpaceRemoving, spaceID)
		}

		if space.Spec.VGName != vgName {
			return fmt.Errorf("%w: %s holds %s, the pool names %s", ErrSharedVGName, spaceID, space.Spec.VGName, vgName)
		}

		return nil
	}

	if !errors.Is(err, ErrNotFound) {
		return fmt.Errorf("get shared space %s: %w", spaceID, err)
	}

	err = refuseLostLeftovers(ctx, st, shared, vgName)
	if err != nil {
		return err
	}

	err = refuseRemovingVG(ctx, shared, vgName)
	if err != nil {
		return err
	}

	if beforeAdopt != nil {
		err = beforeAdopt()
		if err != nil {
			return err
		}
	}

	err = shared.SharedSpaces().Create(ctx, &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: spaceID, Annotations: map[string]string{
			crdv1alpha1.SharedSpaceAdoptNodeAnnotation: node,
		}},
		Spec: crdv1alpha1.SharedSpaceSpec{VGName: vgName},
	})
	if errors.Is(err, ErrAlreadyExists) {
		// Another door won the race; its space decides.
		return ensureSharedSpace(ctx, st, shared, node, spaceID, vgName, nil)
	}

	if err != nil {
		return fmt.Errorf("create shared space %s for adoption: %w", spaceID, err)
	}

	return nil
}

// refuseLostLeftovers refuses a new space with vgName while a lost space
// of that volume group name has nodes that report devices of it.
func refuseLostLeftovers(ctx context.Context, st Store, shared SharedStore, vgName string) error {
	spaces, err := shared.SharedSpaces().List(ctx)
	if err != nil {
		return fmt.Errorf("list shared spaces: %w", err)
	}

	for i := range spaces {
		space := &spaces[i]
		if space.Spec.Lost == nil || space.Spec.VGName != vgName || len(space.Status.LostLeftovers) == 0 {
			continue
		}

		nodes, err := leftoverNodes(ctx, st, space)
		if err != nil {
			return err
		}

		if len(nodes) > 0 {
			return fmt.Errorf("%w: %s on %s", ErrLostLeftovers, space.Name, strings.Join(nodes, ", "))
		}
	}

	return nil
}

// leftoverNodes are the nodes of space's leftover entries that still
// exist: a node removed without `node lost` blocks nothing either.
func leftoverNodes(ctx context.Context, st Store, space *crdv1alpha1.SharedSpace) ([]string, error) {
	var nodes []string

	for _, left := range space.Status.LostLeftovers {
		_, err := st.Nodes().Get(ctx, left.Node)
		if errors.Is(err, ErrNotFound) {
			continue
		}

		if err != nil {
			return nil, fmt.Errorf("get node %s: %w", left.Node, err)
		}

		nodes = append(nodes, left.Node)
	}

	return nodes, nil
}

// DropLostLeftovers removes node's entries from the leftovers of the lost
// spaces: a node declared lost has nothing left to report.
func DropLostLeftovers(ctx context.Context, st Store, node string) error {
	shared, ok := st.(SharedStore)
	if !ok {
		return nil
	}

	spaces, err := shared.SharedSpaces().List(ctx)
	if err != nil {
		return fmt.Errorf("list shared spaces: %w", err)
	}

	for i := range spaces {
		mine := func(left crdv1alpha1.SharedSpaceLeftover) bool { return naming.Same(left.Node, node) }
		if !slices.ContainsFunc(spaces[i].Status.LostLeftovers, mine) {
			continue
		}

		err = shared.SharedSpaces().PatchStatus(ctx, spaces[i].Name, func(status *crdv1alpha1.SharedSpaceStatus) {
			status.LostLeftovers = slices.DeleteFunc(status.LostLeftovers, mine)
		})
		if err != nil && !errors.Is(err, ErrNotFound) {
			return fmt.Errorf("drop the leftovers of %s on shared space %s: %w", node, spaces[i].Name, err)
		}
	}

	return nil
}

// SharedVolumesOfLastPool lists the volumes and the frozen layers of the
// shared space of node's pool when that pool is the space's last live
// one (D61). Its `sp d` would end the space while an LV is still on the
// LUN, and only a coordinator, which needs a pool, removes an LV: the
// delete is refused as for a pool whose volumes are still there. Nil for
// any other pool.
func SharedVolumesOfLastPool(ctx context.Context, st Store, node, poolName string) ([]string, error) {
	shared, ok := st.(SharedStore)
	if !ok {
		return nil, nil
	}

	pools, err := st.StoragePools().List(ctx)
	if err != nil {
		return nil, fmt.Errorf("list storage pools: %w", err)
	}

	i := slices.IndexFunc(pools, func(p apiv1.StoragePool) bool {
		return naming.Same(p.NodeName, node) && naming.Same(p.StoragePoolName, poolName)
	})
	if i < 0 || !apiv1.IsSharedPoolKind(pools[i].ProviderKind) || pools[i].SharedSpaceID == "" {
		return nil, nil
	}

	spaceID := pools[i].SharedSpaceID

	for j := range pools {
		if j != i && pools[j].SharedSpaceID == spaceID && apiv1.IsSharedPoolKind(pools[j].ProviderKind) && !pools[j].Deleting {
			return nil, nil
		}
	}

	return spaceLVOwners(ctx, shared, spaceID)
}

// spaceLVOwners names what holds an LV of the space: its volumes, and the
// frozen layers of its snapshots (docs/shared-lun-snapshots.md), which
// only a coordinator removes as well.
func spaceLVOwners(ctx context.Context, shared SharedStore, spaceID string) ([]string, error) {
	vols, err := shared.SharedVolumes().List(ctx)
	if err != nil {
		return nil, fmt.Errorf("list shared volumes: %w", err)
	}

	var out []string

	for j := range vols {
		if vols[j].Spec.SharedSpaceID == spaceID {
			out = append(out, vols[j].Spec.ResourceDefinition+"/"+strconv.Itoa(int(vols[j].Spec.VolumeNumber)))
		}
	}

	layers, err := shared.SharedLayers().List(ctx)
	if err != nil {
		return nil, fmt.Errorf("list shared layers: %w", err)
	}

	for j := range layers {
		if layers[j].Spec.SharedSpaceID == spaceID {
			out = append(out, "layer "+layers[j].Name)
		}
	}

	return out, nil
}

// refuseRemoving refuses a pool of a space being removed, on a read past
// the cache.
func refuseRemoving(ctx context.Context, shared SharedStore, spaceID string) error {
	space, err := shared.SharedSpaces().GetDirect(ctx, spaceID)
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%w: %s", ErrSharedSpaceRemoving, spaceID)
	}

	if err != nil {
		return fmt.Errorf("read shared space %s: %w", spaceID, err)
	}

	if !space.DeletionTimestamp.IsZero() {
		return fmt.Errorf("%w: %s", ErrSharedSpaceRemoving, spaceID)
	}

	return nil
}

// refuseRemovingVG refuses a new space on the volume group of a space
// that is still being removed: the removal unregisters its members' keys,
// which are per node and not per space, so it would take the new space's
// registrations with it.
func refuseRemovingVG(ctx context.Context, shared SharedStore, vgName string) error {
	spaces, err := shared.SharedSpaces().List(ctx)
	if err != nil {
		return fmt.Errorf("list shared spaces: %w", err)
	}

	for i := range spaces {
		if spaces[i].Spec.VGName == vgName && !spaces[i].DeletionTimestamp.IsZero() {
			return fmt.Errorf("%w: %s, which has volume group %s", ErrSharedSpaceRemoving, spaces[i].Name, vgName)
		}
	}

	return nil
}

// UnregisterSharedPool removes the property of D26 from a node whose last
// pool of the space was deleted. A pool whose object is still terminating,
// held by its satellite's finalizer, is already deleted for this count:
// the REST delete calls here right after asking for the deletion.
func UnregisterSharedPool(ctx context.Context, st Store, node, spaceID string) error {
	if spaceID == "" {
		return nil
	}

	pools, err := st.StoragePools().List(ctx)
	if err != nil {
		return fmt.Errorf("list storage pools: %w", err)
	}

	for i := range pools {
		if naming.Same(pools[i].NodeName, node) && apiv1.IsSharedPoolKind(pools[i].ProviderKind) &&
			pools[i].SharedSpaceID == spaceID && !pools[i].Deleting {
			return nil
		}
	}

	err = st.Nodes().PatchProps(ctx, node, func(props map[string]string) error {
		dropSharedNodeProps(props, spaceID, "")

		return nil
	})
	if err != nil && !errors.Is(err, ErrNotFound) {
		return fmt.Errorf("unmark %s as a node of shared space %s: %w", node, spaceID, err)
	}

	return nil
}

// markSharedNode gives node the property of D26 for spaceID under the
// namespace in use, and removes the property of the space under any other
// namespace: linstor-csi sees only the one under its own namespace, and a
// key under another one, Aux before D53 or a namespace since changed,
// would read as a different and invalid topology key.
func markSharedNode(ctx context.Context, st Store, node, spaceID string) error {
	key := apiv1.SharedSpaceNodeProp(spaceID)

	return st.Nodes().PatchProps(ctx, node, func(props map[string]string) error { //nolint:wrapcheck // callers wrap
		dropSharedNodeProps(props, spaceID, key)
		props[key] = sharedNodePropValue

		return nil
	})
}

// dropSharedNodeProps deletes the properties of spaceID under every
// namespace but keep's.
func dropSharedNodeProps(props map[string]string, spaceID, keep string) {
	for key := range props {
		if key != keep && apiv1.IsSharedSpaceNodeProp(key, spaceID) {
			delete(props, key)
		}
	}
}

// SyncSharedSpaceNodeProps writes the property of D26 under the namespace
// in use on every node with a pool of a shared space whose property is not
// there yet, removing it under any other namespace. It runs once when the
// REST server starts, so nodes registered before D53 or before the
// namespace was changed get the key linstor-csi reads without their pools
// being created again. A node's csi-node pod reads the key when it
// registers, so it still needs a restart to report it.
func SyncSharedSpaceNodeProps(ctx context.Context, st Store) error {
	pools, err := st.StoragePools().List(ctx)
	if err != nil {
		return fmt.Errorf("list storage pools: %w", err)
	}

	var errs []error

	done := map[[2]string]bool{}

	for i := range pools {
		pool := &pools[i]
		if !apiv1.IsSharedPoolKind(pool.ProviderKind) || pool.SharedSpaceID == "" || pool.Deleting {
			continue
		}

		id := [2]string{naming.Key(pool.NodeName), pool.SharedSpaceID}
		if done[id] {
			continue
		}

		done[id] = true

		node, err := st.Nodes().Get(ctx, pool.NodeName)
		if err != nil {
			errs = append(errs, fmt.Errorf("node %s: %w", pool.NodeName, err))

			continue
		}

		if sharedNodeCurrent(node.Props, pool.SharedSpaceID) {
			continue
		}

		err = markSharedNode(ctx, st, pool.NodeName, pool.SharedSpaceID)
		if err != nil {
			errs = append(errs, fmt.Errorf("mark %s a node of shared space %s: %w", pool.NodeName, pool.SharedSpaceID, err))
		}
	}

	return errors.Join(errs...)
}

// SharedSpaceNodePropSync runs SyncSharedSpaceNodeProps once when the
// manager has started; a failure is logged, not fatal: the nodes it could
// not fix keep the property they had.
type SharedSpaceNodePropSync struct {
	Store Store
	Log   logr.Logger
}

// Start implements manager.Runnable.
func (s *SharedSpaceNodePropSync) Start(ctx context.Context) error {
	err := SyncSharedSpaceNodeProps(ctx, s.Store)
	if err != nil {
		s.Log.Error(err, "move the shared-space node properties under the CSI topology namespace",
			"namespace", apiv1.SharedSpaceTopologyNamespace())
	}

	return nil
}

// sharedNodeCurrent reports whether props carry the property of spaceID
// under the namespace in use and under no other.
func sharedNodeCurrent(props map[string]string, spaceID string) bool {
	key := apiv1.SharedSpaceNodeProp(spaceID)
	for k := range props {
		if k != key && apiv1.IsSharedSpaceNodeProp(k, spaceID) {
			return false
		}
	}

	return props[key] == sharedNodePropValue
}

func checkSharedNames(spaceID, vgName string) error {
	if len(validation.IsDNS1123Subdomain(spaceID)) > 0 {
		return fmt.Errorf("%w: %q", ErrSharedSpaceID, spaceID)
	}

	if vgName == "" || strings.ContainsAny(vgName, "/ ") {
		return fmt.Errorf("%w: %q", ErrSharedVGInvalid, vgName)
	}

	return nil
}
