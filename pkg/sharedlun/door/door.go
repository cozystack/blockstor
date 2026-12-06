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

// Package door is where make-available, unmake-available, resource
// activate and resource deactivate on a definition in a shared pool meet
// the attach gate (docs/shared-lun.md 6.1, 8.1). The REST server and the
// native CLI both call it, so every door that can grant a mapping leads
// to the same rules and the same write.
package door

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/validate"
)

// Errors of a door that has nothing to do with the gate's rules.
var (
	// ErrNotShared: the definition is not in a shared pool; the caller
	// takes its usual path.
	ErrNotShared = errors.New("the definition is not in a shared pool")
	// ErrNoPool: the node has no pool of the definition's shared space,
	// or is not a member of it yet (D26). No replica is created.
	ErrNoPool = errors.New("the node has no usable pool of the shared space")
	// ErrNoSharedStore: the store keeps no shared objects.
	ErrNoSharedStore = errors.New("the store keeps no shared-LUN objects")
	// ErrQSDFault: the node's qcow2 pool is Faulty because its qsd pod
	// cannot serve qcow2 volumes (docs/shared-lun-qcow2.md 5.3); the
	// attach is refused before anything is written.
	ErrQSDFault = errors.New("the node's qsd pod cannot serve qcow2 volumes")
)

// Definition is what a door reads about a definition in a shared pool.
type Definition struct {
	Name string
	// Pool is a pool of the definition: its kind and space.
	Pool     apiv1.StoragePool
	Replicas []apiv1.Resource
	Pools    []apiv1.StoragePool
	// Volumes are the definition's SharedVolumes, by volume number.
	Volumes []crdv1alpha1.SharedVolume
}

// Load reads rdName. It answers ErrNotShared when the definition has no
// replica in a shared pool and the pool its replica on node would get is
// not a shared one either.
func Load(ctx context.Context, st store.Store, rdName, node string) (Definition, error) {
	out := Definition{Name: rdName}

	replicas, err := st.Resources().ListByDefinition(ctx, rdName)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return out, fmt.Errorf("list resources of %s: %w", rdName, err)
	}

	pools, err := st.StoragePools().List(ctx)
	if err != nil {
		return out, fmt.Errorf("list storage pools: %w", err)
	}

	out.Replicas, out.Pools = replicas, pools

	pool, ok := validate.DefinitionSharedPool(replicas, pools)
	if !ok {
		rd, rdErr := st.ResourceDefinitions().Get(ctx, rdName)
		if rdErr == nil {
			pool, ok = validate.PoolNamed(pools, node, rd.Props[apiv1.KeyStorPoolName])
			ok = ok && apiv1.IsSharedPoolKind(pool.ProviderKind)
		}
	}

	if !ok {
		return out, ErrNotShared
	}

	out.Pool = pool

	shared, isShared := st.(store.SharedStore)
	if !isShared {
		return out, ErrNoSharedStore
	}

	vols, err := shared.SharedVolumes().List(ctx)
	if err != nil {
		return out, fmt.Errorf("list shared volumes: %w", err)
	}

	for i := range vols {
		if naming.Same(vols[i].Spec.ResourceDefinition, rdName) {
			out.Volumes = append(out.Volumes, vols[i])
		}
	}

	sort.Slice(out.Volumes, func(i, j int) bool { return out.Volumes[i].Spec.VolumeNumber < out.Volumes[j].Spec.VolumeNumber })

	return out, nil
}

// NodePool returns node's pool of the definition's space and kind; it is
// refused when there is none or the node is not a member of the space
// yet (D26).
func (d *Definition) NodePool(ctx context.Context, st store.Store, node string) (apiv1.StoragePool, error) {
	for i := range d.Pools {
		pool := &d.Pools[i]
		if !naming.Same(pool.NodeName, node) || pool.SharedSpaceID != d.Pool.SharedSpaceID ||
			pool.ProviderKind != d.Pool.ProviderKind {
			continue
		}

		n, err := st.Nodes().Get(ctx, node)
		if err != nil {
			return apiv1.StoragePool{}, fmt.Errorf("get node %s: %w", node, err)
		}

		err = validate.SharedNodeInSpace(pool, n.Props)
		if err != nil {
			return apiv1.StoragePool{}, fmt.Errorf("%w: %w", ErrNoPool, err)
		}

		return *pool, nil
	}

	return apiv1.StoragePool{}, fmt.Errorf("%w: node %s has no %s pool of shared space %s", ErrNoPool, node,
		d.Pool.ProviderKind, d.Pool.SharedSpaceID)
}

// Replica returns the definition's replica on node.
func (d *Definition) Replica(node string) (apiv1.Resource, bool) {
	for i := range d.Replicas {
		if naming.Same(d.Replicas[i].NodeName, node) {
			return d.Replicas[i], true
		}
	}

	return apiv1.Resource{}, false
}

// servable refuses an attach on a node whose pool of the definition's
// space and kind reports that its qsd pod cannot serve qcow2 volumes.
// Only a qcow2 pool carries that fault, so a raw definition, even on
// the same space, is not concerned.
func (d *Definition) servable(node string) error {
	for i := range d.Pools {
		pool := &d.Pools[i]
		if naming.Same(pool.NodeName, node) && pool.SharedSpaceID == d.Pool.SharedSpaceID &&
			pool.ProviderKind == d.Pool.ProviderKind && pool.QSDFault != "" {
			return fmt.Errorf("%w: pool %s on node %s is Faulty, condition QSD %s", ErrQSDFault,
				pool.StoragePoolName, node, pool.QSDFault)
		}
	}

	return nil
}

// Reports builds the gate's reports for vol: every replica of the
// definition, and every node the attach value names without one.
func Reports(ctx context.Context, st store.Store, replicas []apiv1.Resource, vol *crdv1alpha1.SharedVolume) attach.Reports {
	out := attach.Reports{}
	nodes := map[string]*apiv1.Node{}
	unconfirmed := mayStillWrite(ctx, st, vol)

	lookup := func(name string) (*apiv1.Node, bool) {
		key := naming.Key(name)
		if n, ok := nodes[key]; ok {
			return n, n != nil
		}

		n, err := st.Nodes().Get(ctx, name)
		if err != nil {
			nodes[key] = nil

			// Only a positive "not found" says the Node is gone.
			return nil, !errors.Is(err, store.ErrNotFound)
		}

		nodes[key] = &n

		return &n, true
	}

	for i := range replicas {
		res := &replicas[i]
		n, exists := lookup(res.NodeName)
		out[res.NodeName] = attach.Report{
			Node: res.NodeName, Present: true, NodeExists: exists,
			Online:      n != nil && strings.EqualFold(n.ConnectionStatus, apiv1.NodeTypeOnline),
			Deleting:    slices.Contains(res.Flags, apiv1.ResourceFlagDelete),
			InUse:       res.State.InUse != nil && *res.State.InUse,
			Shared:      SharedStatus(res, vol.Spec.VolumeNumber),
			Unconfirmed: unconfirmed(res.NodeName),
		}
	}

	names := attach.Holders(&vol.Spec.Attach)
	for _, f := range vol.Spec.Attach.Fenced {
		names = append(names, f.Node)
	}

	for _, name := range names {
		if _, ok := out.Lookup(name); ok {
			continue
		}

		n, exists := lookup(name)
		out[name] = attach.Report{
			Node: name, NodeExists: exists,
			Online:      n != nil && strings.EqualFold(n.ConnectionStatus, apiv1.NodeTypeOnline),
			Unconfirmed: unconfirmed(name),
		}
	}

	return out
}

// registered is the gate of D50 for the space of the definition's volumes.
func registered(ctx context.Context, shared store.SharedStore, spaceID, node string) error {
	space, err := shared.SharedSpaces().Get(ctx, spaceID)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("get shared space %s: %w", spaceID, err)
	}

	return attach.Registered(&space, node) //nolint:wrapcheck // the gate's refusal is the answer
}

// mayStillWrite answers, for the volume's space, whether a node may still
// write to the LUN (attach.MayStillWrite). A space that cannot be read
// counts every node as one that may.
func mayStillWrite(ctx context.Context, st store.Store, vol *crdv1alpha1.SharedVolume) func(string) bool {
	shared, ok := st.(store.SharedStore)
	if !ok {
		return func(string) bool { return false }
	}

	space, err := shared.SharedSpaces().Get(ctx, vol.Spec.SharedSpaceID)
	if errors.Is(err, store.ErrNotFound) {
		return func(string) bool { return false }
	}

	if err != nil {
		return func(string) bool { return true }
	}

	return func(node string) bool { return attach.MayStillWrite(&space, node) }
}

// SharedStatus converts a replica's report about volume vn back to the
// CRD's shape; nil when it has written none.
func SharedStatus(res *apiv1.Resource, vn int32) *crdv1alpha1.ResourceSharedStatus {
	for i := range res.Shared {
		report := &res.Shared[i]
		if report.VolumeNumber != vn {
			continue
		}

		return &crdv1alpha1.ResourceSharedStatus{
			VolumeNumber: report.VolumeNumber, ObservedEpoch: report.ObservedEpoch,
			State: crdv1alpha1.ResourceSharedState(report.State), ReleasedEpoch: report.ReleasedEpoch,
			ImageOpenEpoch: report.ImageOpenEpoch, ForwardStoppedEpoch: report.ForwardStoppedEpoch,
			RefreshedSizeKib: report.RefreshedSizeKib, RequestedPhysicalSizeKib: report.RequestedPhysicalSizeKib,
			ForwardEndpoint: report.ForwardEndpoint, Waiting: report.Waiting,
			Holder: crdv1alpha1.ResourceSharedHolder(report.Holder), TopID: report.TopID,
			Cut: sharedCut(report.Cut), Layers: sharedLayers(report.Layers), Merge: sharedMerge(report.Merge),
		}
	}

	return nil
}

// sharedLayers is a report's layers in the CRD's terms.
func sharedLayers(in []apiv1.SharedLayerReport) []crdv1alpha1.ResourceSharedLayerStatus {
	if len(in) == 0 {
		return nil
	}

	out := make([]crdv1alpha1.ResourceSharedLayerStatus, 0, len(in))
	for _, l := range in {
		out = append(out, crdv1alpha1.ResourceSharedLayerStatus{
			ID: l.ID, RequestedPhysicalSizeKib: l.RequestedPhysicalSizeKib, AllocatedKib: l.AllocatedKib,
			RefreshedSizeKib: l.RefreshedSizeKib,
		})
	}

	return out
}

// sharedMerge is a report's merge job in the CRD's terms.
func sharedMerge(in *apiv1.SharedMerge) *crdv1alpha1.ResourceSharedMerge {
	if in == nil {
		return nil
	}

	return &crdv1alpha1.ResourceSharedMerge{
		Kind: crdv1alpha1.SharedVolumeMergeKind(in.Kind), Layer: in.Layer, Into: in.Into,
		State: crdv1alpha1.ResourceSharedMergeState(in.State), Message: in.Message,
	}
}

// sharedCut is the CRD's form of a report's cut.
func sharedCut(in *apiv1.SharedCut) *crdv1alpha1.ResourceSharedCut {
	if in == nil {
		return nil
	}

	return &crdv1alpha1.ResourceSharedCut{ID: in.ID, Result: crdv1alpha1.ResourceSharedCutResult(in.Result), Message: in.Message}
}

// Granted is the attach epoch a make-available wrote, or found, per
// volume number: the node's device is ready once it reports Active under
// it.
type Granted map[int32]int64

// Activate is make-available and resource activate on node (8.1): the
// node gets a replica with its pool of the space when it has none, born
// inactive (D32), then every volume of the definition gets the gate's
// write. It stops at the first refusal; the volumes written before it
// stay written, each safe on its own (6.1). A move of a qcow2 volume
// waits for the active node's fresh report until observeBy at most
// (zero: ObserveWait from now).
func Activate(ctx context.Context, st store.Store, rdName, node string, opts attach.Options,
	observeBy time.Time,
) (Granted, bool, error) {
	def, err := Load(ctx, st, rdName, node)
	if err != nil {
		return nil, false, err
	}

	err = def.servable(node)
	if err != nil {
		return nil, false, err
	}

	created, err := ensureReplica(ctx, st, &def, node)
	if err != nil {
		return nil, false, err
	}

	if len(def.Volumes) == 0 {
		return nil, created, fmt.Errorf("%w: definition %s has no shared volume yet", attach.ErrNotReady, rdName)
	}

	vols, _ := st.(store.SharedStore)
	granted := Granted{}

	err = registered(ctx, vols, def.Volumes[0].Spec.SharedSpaceID, node)
	if err != nil {
		return nil, created, err
	}

	for i := range def.Volumes {
		vol := &def.Volumes[i]
		reports := Reports(ctx, st, def.Replicas, vol)
		volOpts := opts

		volOpts.ObservedSince, reports, err = askReport(ctx, st, vols, vol, node, reports, observeBy)
		if err != nil {
			return granted, created, err
		}

		err = beforeGrant(ctx, vols, vol, node, reports, volOpts, observeBy)
		if err != nil {
			return granted, created, err
		}

		written, err := vols.SharedVolumes().UpdateAttach(ctx, vol.Name,
			func(fresh *crdv1alpha1.SharedVolume) (crdv1alpha1.SharedVolumeAttach, bool, error) {
				change, err := attach.MakeAvailable(fresh, node, reports, volOpts)

				return change.Attach, change.Changed, err //nolint:wrapcheck // the gate's refusal is the answer
			})
		if err != nil {
			return granted, created, fmt.Errorf("shared volume %s: %w", vol.Name, err)
		}

		granted[vol.Spec.VolumeNumber] = written.Spec.Attach.Epoch
	}

	return granted, created, nil
}

// beforeGrant is what a grant of vol on node waits for or is refused by
// before the gate's write: no merge when the grant would leave two
// nodes, then a chain without a layer left writable. The cancel comes
// first: a merge's layer stays writable until the coordinator lowers it
// after the records are gone, and is returned before a new grant (S5).
func beforeGrant(ctx context.Context, vols store.SharedStore, vol *crdv1alpha1.SharedVolume, node string,
	reports attach.Reports, opts attach.Options, observeBy time.Time,
) error {
	err := cancelForJoin(ctx, vols, vol, node, reports, opts, mergeCancelBy(observeBy))
	if err != nil {
		return err
	}

	return grantable(ctx, vols, vol)
}

// grantable refuses a grant of a volume whose chain holds a layer the
// coordinator left writable outside a merge (docs/shared-lun-snapshots.md
// S5), on a direct read of the layers.
func grantable(ctx context.Context, vols store.SharedStore, vol *crdv1alpha1.SharedVolume) error {
	if len(vol.Spec.Chain) == 0 {
		return nil
	}

	layers := map[string]crdv1alpha1.SharedLayer{}

	for _, entry := range vol.Spec.Chain {
		read, err := vols.SharedLayers().GetDirect(ctx, entry.Layer)
		if errors.Is(err, store.ErrNotFound) {
			continue
		}

		if err != nil {
			return fmt.Errorf("shared volume %s: read layer %s: %w", vol.Name, entry.Layer, err)
		}

		layers[entry.Layer] = read
	}

	err := layer.CheckGrant(vol.Spec.Chain, layers)
	if err != nil {
		return fmt.Errorf("%w: shared volume %s: %w", attach.ErrNotReady, vol.Name, err)
	}

	return firstGrantable(ctx, vols, vol)
}

// firstGrantable runs the reference check of S22 on the chain of a
// volume whose top was never granted a writer, a restore's among them:
// one whose check was refused, and whose take-back failed, is not
// attached on the strength of its record alone, also after an offline
// snapshot raised its epoch. The first grant after each offline
// snapshot checks again, as its new top is unwritten too (review r4
// MINOR 7): extra reads, and a layer not Ready answers ErrNotReady.
func firstGrantable(ctx context.Context, vols store.SharedStore, vol *crdv1alpha1.SharedVolume) error {
	if !attach.Unwritten(vol) {
		return nil
	}

	err := layer.CheckReferences(ctx, vols, &layer.Check{Chain: vol.Spec.Chain, Volume: vol.Name})
	if errors.Is(err, layer.ErrReferenceRefused) {
		return fmt.Errorf("%w: shared volume %s: %w", attach.ErrNotReady, vol.Name, err)
	}

	if err != nil {
		return fmt.Errorf("shared volume %s: %w", vol.Name, err)
	}

	return nil
}

// MergeCancelWait bounds the wait of a join for the cancel of the
// volume's merge when the caller gives no time of its own: the writer's
// report at the cancel's epoch, the close of the base's growth and the
// clear of the records (docs/shared-lun-snapshots.md S25).
const MergeCancelWait = 8 * time.Second

func mergeCancelBy(observeBy time.Time) time.Time {
	if observeBy.IsZero() {
		return time.Now().Add(MergeCancelWait)
	}

	return observeBy
}

// cancelForJoin serves a make-available that would attach vol on a
// second node while a merge holds it (S25, join without a refusal): it
// cancels the merge and waits, bounded by deadline, until the merge's
// records are gone; the grant is written after it in the same call. A
// call that would not leave two nodes cancels nothing.
func cancelForJoin(ctx context.Context, vols store.SharedStore, vol *crdv1alpha1.SharedVolume, node string,
	reports attach.Reports, opts attach.Options, deadline time.Time,
) error {
	// A refused or unchanged call answers the current nodes, which never
	// number two while a merge is set (S3); the gate's own call answers a
	// refusal.
	change, _ := attach.MakeAvailable(vol, node, reports, opts)
	if len(change.Attach.Nodes) < 2 {
		return nil
	}

	for {
		merging, err := layer.CancelFor(ctx, vols, vol.Name, layer.MergeHoldJoinPending, time.Now())
		if err != nil {
			return fmt.Errorf("shared volume %s: cancel its merge for the join of %s: %w", vol.Name, node, err)
		}

		if !merging {
			return nil
		}

		if !time.Now().Before(deadline) {
			return fmt.Errorf("%w: shared volume %s: its merge is being cancelled for the join of %s; retry",
				attach.ErrNotReady, vol.Name, node)
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("shared volume %s: wait for the cancel of its merge: %w", vol.Name, ctx.Err())
		case <-time.After(observePoll):
		}
	}
}

// ObserveWait bounds the wait for the report a move asked for when the
// caller gives no time of its own: the satellite acts on the epoch at
// once through its watch, and at the latest on its next pass
// (attacher.Poll).
const ObserveWait = 6 * time.Second

// observePoll is how often the wait re-reads the active node's replica.
const observePoll = 100 * time.Millisecond

// askReport serves a make-available that would move a qcow2 volume (D59):
// it asks the active node for a report made after the call and waits for
// it, bounded, then answers the epoch it asked under and the reports read
// afresh. A call that would not move answers zero and reports as given.
// The ask stays written whatever the gate then decides.
func askReport(ctx context.Context, st store.Store, vols store.SharedStore, vol *crdv1alpha1.SharedVolume, node string,
	reports attach.Reports, observeBy time.Time,
) (int64, attach.Reports, error) {
	if !attach.MoveShaped(vol, node, reports) {
		return 0, reports, nil
	}

	other := vol.Spec.Attach.Nodes[0]
	asked := false

	written, err := vols.SharedVolumes().UpdateAttach(ctx, vol.Name,
		func(fresh *crdv1alpha1.SharedVolume) (crdv1alpha1.SharedVolumeAttach, bool, error) {
			asked = attach.MoveShaped(fresh, node, reports)
			if !asked {
				return fresh.Spec.Attach, false, nil
			}

			change := attach.AskReport(fresh)

			return change.Attach, change.Changed, nil
		})
	if err != nil {
		return 0, reports, fmt.Errorf("shared volume %s: ask %s for a report: %w", vol.Name, other, err)
	}

	if !asked {
		return 0, reports, nil
	}

	since := written.Spec.Attach.Epoch
	awaitReport(ctx, st, vol.Spec.ResourceDefinition, other, vol.Spec.VolumeNumber, since, observeBy)

	replicas, err := st.Resources().ListByDefinition(ctx, vol.Spec.ResourceDefinition)
	if err != nil {
		return since, reports, fmt.Errorf("list resources of %s: %w", vol.Spec.ResourceDefinition, err)
	}

	return since, Reports(ctx, st, replicas, &written), nil
}

// awaitReport waits until node reports volume vn under epoch since or
// later, until deadline at most (zero: ObserveWait from now).
func awaitReport(ctx context.Context, st store.Store, rdName, node string, vn int32, since int64, deadline time.Time) {
	if deadline.IsZero() {
		deadline = time.Now().Add(ObserveWait)
	}

	for {
		res, err := st.Resources().Get(ctx, rdName, node)
		if err == nil {
			if report := SharedStatus(&res, vn); report != nil && report.ObservedEpoch >= since {
				return
			}
		}

		if !time.Now().Add(observePoll).Before(deadline) || ctx.Err() != nil {
			return
		}

		time.Sleep(observePoll)
	}
}

// ensureReplica creates node's replica with its pool of the space when it
// has none, and reports whether it did.
func ensureReplica(ctx context.Context, st store.Store, def *Definition, node string) (bool, error) {
	if res, ok := def.Replica(node); ok {
		if slices.Contains(res.Flags, apiv1.ResourceFlagDelete) {
			return false, fmt.Errorf("%w: the replica of %s on %s is being deleted", attach.ErrStillReleasing, def.Name, node)
		}

		return false, nil
	}

	pool, err := def.NodePool(ctx, st, node)
	if err != nil {
		return false, err
	}

	res := apiv1.Resource{
		Name: def.Name, NodeName: node,
		Props: map[string]string{apiv1.KeyStorPoolName: pool.StoragePoolName},
		Flags: []string{apiv1.ResourceFlagInactive},
	}

	err = st.Resources().Create(ctx, &res)
	if err != nil && !errors.Is(err, store.ErrAlreadyExists) {
		return false, fmt.Errorf("create the attachment of %s on %s: %w", def.Name, node, err)
	}

	def.Replicas = append(def.Replicas, res)

	return err == nil, nil
}

// Deactivate is unmake-available and resource deactivate on node (8.1):
// the node leaves attach.nodes of every volume for releasing. The replica
// stays (D13).
func Deactivate(ctx context.Context, st store.Store, rdName, node string) error {
	def, err := Load(ctx, st, rdName, node)
	if err != nil {
		return err
	}

	vols, _ := st.(store.SharedStore)

	for i := range def.Volumes {
		vol := &def.Volumes[i]
		reports := Reports(ctx, st, def.Replicas, vol)

		_, err = vols.SharedVolumes().UpdateAttach(ctx, vol.Name,
			func(fresh *crdv1alpha1.SharedVolume) (crdv1alpha1.SharedVolumeAttach, bool, error) {
				change, err := attach.UnmakeAvailable(fresh, node, reports)

				return change.Attach, change.Changed, err //nolint:wrapcheck // the gate's refusal is the answer
			})
		if err != nil {
			return fmt.Errorf("shared volume %s: %w", vol.Name, err)
		}
	}

	return nil
}

// Ready reports whether res, the replica a make-available granted,
// reports every granted volume Active under its epoch with a device path.
func Ready(res *apiv1.Resource, granted Granted) bool {
	for vn, epoch := range granted {
		report := SharedStatus(res, vn)
		if report == nil || report.ObservedEpoch < epoch || report.State != crdv1alpha1.ResourceSharedStateActive {
			return false
		}

		if !slices.ContainsFunc(res.Volumes, func(v apiv1.Volume) bool { return v.VolumeNumber == vn && v.DevicePath != "" }) {
			return false
		}
	}

	return true
}
