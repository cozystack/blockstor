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
	"crypto/rand"
	"errors"
	"fmt"
	"math/big"
	"strings"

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
)

// propLvmVG is where a pool's volume group is named.
const propLvmVG = "StorDriver/LvmVg"

// sharedNodePropValue is the value of the property of D26.
const sharedNodePropValue = "true"

// SharedClaim is what `ps cdp` with a shared space records: the node
// allowed to initialise the LUN and the device it names there.
type SharedClaim struct {
	SpaceID string
	VGName  string
	Node    string
	Device  string
}

// ClaimSharedSpace is the first door of 4.3: it creates the space with the
// one node allowed to initialise it and the PV UUID it will write.
// Creating the object is the claim; it reports false when the space
// already existed, and then changes nothing.
func ClaimSharedSpace(ctx context.Context, st Store, claim SharedClaim) (bool, error) {
	shared, ok := st.(SharedStore)
	if !ok {
		return false, ErrNoSharedStore
	}

	err := checkSharedNames(claim.SpaceID, claim.VGName)
	if err != nil {
		return false, err
	}

	space := &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: claim.SpaceID, Annotations: map[string]string{
			crdv1alpha1.SharedSpaceInitNodeAnnotation:   claim.Node,
			crdv1alpha1.SharedSpaceInitDeviceAnnotation: claim.Device,
		}},
		Spec:   crdv1alpha1.SharedSpaceSpec{VGName: claim.VGName},
		Status: crdv1alpha1.SharedSpaceStatus{PVUUIDs: []string{NewPVUUID()}},
	}

	err = shared.SharedSpaces().Create(ctx, space)
	if errors.Is(err, ErrAlreadyExists) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("claim shared space %s: %w", claim.SpaceID, err)
	}

	return true, nil
}

// CreateSharedDevicePool is `ps cdp` with a shared space: the claim of
// ClaimSharedSpace and the node's pool of RegisterSharedPool. A claim this
// call made is withdrawn when the pool cannot be registered, so a refused
// call leaves no space behind that names a node and device for an
// initialisation nothing will ask for. Until a pool of the space exists no
// satellite stands for it (5.1), so nothing was written to the LUN yet.
func CreateSharedDevicePool(ctx context.Context, st Store, claim SharedClaim, node *apiv1.Node, pool *apiv1.StoragePool) error {
	claimed, err := ClaimSharedSpace(ctx, st, claim)
	if err != nil {
		return err
	}

	err = RegisterSharedPool(ctx, st, node, pool, nil)
	if err == nil || !claimed {
		return err
	}

	return errors.Join(err, withdrawClaim(ctx, st, claim))
}

// withdrawClaim deletes the space claim made, unless it was initialised or
// another pool of it was registered meanwhile.
func withdrawClaim(ctx context.Context, st Store, claim SharedClaim) error {
	shared, _ := st.(SharedStore)

	space, err := shared.SharedSpaces().Get(ctx, claim.SpaceID)
	if err != nil {
		return nil //nolint:nilerr // gone already, nothing to withdraw
	}

	if space.Status.VGUUID != "" || !strings.EqualFold(space.Annotations[crdv1alpha1.SharedSpaceInitNodeAnnotation], claim.Node) {
		return nil
	}

	pools, err := st.StoragePools().List(ctx)
	if err != nil {
		return fmt.Errorf("list storage pools: %w", err)
	}

	for i := range pools {
		if pools[i].SharedSpaceID == claim.SpaceID && apiv1.IsSharedPoolKind(pools[i].ProviderKind) {
			return nil
		}
	}

	err = shared.SharedSpaces().Delete(ctx, claim.SpaceID)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return fmt.Errorf("withdraw the claim of shared space %s: %w", claim.SpaceID, err)
	}

	return nil
}

// RegisterSharedPool is the second and third door of 4.3: it registers a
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

	err = ensureSharedSpace(ctx, shared, node.Name, pool.SharedSpaceID, vgName, beforeAdopt)
	if err != nil {
		return err
	}

	err = st.StoragePools().Create(ctx, pool)
	if err != nil {
		return err //nolint:wrapcheck // the caller maps the store's errors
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
func ensureSharedSpace(ctx context.Context, shared SharedStore, node, spaceID, vgName string, beforeAdopt func() error) error {
	space, err := shared.SharedSpaces().Get(ctx, spaceID)
	if err == nil {
		if space.Spec.VGName != vgName {
			return fmt.Errorf("%w: %s holds %s, the pool names %s", ErrSharedVGName, spaceID, space.Spec.VGName, vgName)
		}

		return nil
	}

	if !errors.Is(err, ErrNotFound) {
		return fmt.Errorf("get shared space %s: %w", spaceID, err)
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
		return ensureSharedSpace(ctx, shared, node, spaceID, vgName, nil)
	}

	if err != nil {
		return fmt.Errorf("create shared space %s for adoption: %w", spaceID, err)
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
// key under another one, Aux before D51 or a namespace since changed,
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
// REST server starts, so nodes registered before D51 or before the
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

// NewPVUUID returns a random UUID in LVM's form: 32 characters of
// [0-9A-Za-z] in groups of 6-4-4-4-4-4-6.
func NewPVUUID() string {
	const alphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"

	groups := []int{6, 4, 4, 4, 4, 4, 6}

	var out strings.Builder

	limit := big.NewInt(int64(len(alphabet)))

	for i, size := range groups {
		if i > 0 {
			out.WriteByte('-')
		}

		for range size {
			n, err := rand.Int(rand.Reader, limit)
			if err != nil {
				panic(fmt.Sprintf("read random: %v", err))
			}

			out.WriteByte(alphabet[n.Int64()])
		}
	}

	return out.String()
}
