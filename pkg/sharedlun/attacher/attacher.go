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

// Package attacher is the satellite's side of the attach gate
// (docs/shared-lun.md 6.1, 6.2, D23): it maps and unmaps this node's LVs
// of a shared space as SharedVolume.spec.attach permits, and reports
// what it did, epoch by epoch, in the node's Resource status.
//
// It never trusts its cache for a permission: before it maps it writes
// its intent, waits for the write to be acknowledged, and reads the
// SharedVolume and the definition's other attachments directly from the
// API server.
package attacher

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
	"github.com/cozystack/blockstor/pkg/store"
)

// Poll is how often a replica in a shared pool is looked at again: the
// open count and an extended LV change without any object changing.
const Poll = 5 * time.Second

// ErrNotSharedPool is returned for a replica whose pool is not of a
// shared kind.
var ErrNotSharedPool = errors.New("not a shared pool")

// errThinNotServed refuses to map a thin volume on a node whose
// satellite has no thin data path configured.
var errThinNotServed = errors.New("thin volumes are not served on this node")

// errNotPermitted is the direct read's answer when the attach value no
// longer permits the mapping the node wrote its intent for.
var errNotPermitted = errors.New("not permitted")

// Attacher maps and unmaps this node's LVs of the shared spaces.
type Attacher struct {
	// Node is this node's name.
	Node string
	// Client reads through the cache and writes the Resource status.
	Client client.Client
	// Reader reads directly from the API server.
	Reader client.Reader
	// LVM runs the commands, with the accept list of D8.
	LVM vg.LVM
	// Devices resolves the space's PVs to this node's device paths.
	Devices coordinator.DeviceResolver
	// Exec runs blkid and mkfs for the first activation of a filesystem
	// volume (format). Nil formats nothing.
	Exec Runner
	// Thin is the thin data path of this node; nil means thin volumes
	// are not served here and are never mapped.
	Thin Thin
	// DM is this node's device-mapper, which the teardown of a lost
	// space works on (TearDownLost); nil looks at no device.
	DM Mapper
	// DrainAfter bounds how long a request may wait on a standby device
	// without asking for the image (attach.DrainsWait); DefaultDrainAfter
	// when zero.
	DrainAfter time.Duration
	// Guards order the orphan sweep of a space against this node's
	// syncs of that space (D23); nil orders nothing.
	Guards *Guards
	// SyncTimeout bounds the reads and calls of a sync's pass;
	// DefaultSyncTimeout when zero. See DefaultSyncTimeout for what it
	// does not bound.
	SyncTimeout time.Duration
	// SweepWait bounds how long a sweep waits for the running syncs of
	// its space to leave, new ones held behind it; DefaultSweepWait when
	// zero.
	SweepWait time.Duration
	// Now is the clock; time.Now when nil.
	Now func() time.Time
	// Log is the logger.
	Log logr.Logger
}

// DefaultDrainAfter is how long a request may wait on a standby device
// without asking for the image before it is failed: well below udev's
// 180 s worker timeout, well above a switchover (docs/shared-lun-qcow2.md
// 9.2).
const DefaultDrainAfter = 30 * time.Second

// DefaultSweepWait is how long a sweep waits for the running syncs of its
// space: a pass of a sync takes seconds, so only a sync that hangs on its
// LUN outlasts it.
const DefaultSweepWait = 20 * time.Second

// ErrSweepSkipped is a sweep's pass that did not run, the syncs of its
// space having outlasted SweepWait: the space is not swept, so nothing
// that waits for its sweep may go on.
var ErrSweepSkipped = errors.New("the sweep's pass was skipped")

// DefaultSyncTimeout bounds the reads and calls of a sync's pass: past
// it they are cancelled, and the next pass starts again. A command that
// changes a mapping or a device is not cancelled with its pass (lvm): it
// runs to its own bound, and a command stuck in the kernel (D state) is
// waited for whatever the bound, so neither bounds how long a pass holds
// its space's guard. The sweep's wait (SweepWait) is what bounds the cost
// of such a pass to the sweep.
const DefaultSyncTimeout = 2 * time.Minute

// Thin is the writer node's data path of a thin volume (pkg/sharedlun/thin).
type Thin interface {
	Attach(ctx context.Context, vol *thin.Volume) (string, error)
	Standby(ctx context.Context, vol *thin.Volume) (string, error)
	Observe(ctx context.Context, rdName string, vn int32) (thin.Usage, error)
	Device(ctx context.Context, rdName string, vn int32) (thin.Device, error)
	Detach(ctx context.Context, rdName string, vn int32) error
	Kill(ctx context.Context, rdName string, vn int32) (bool, error)
	Refuse(ctx context.Context, rdName string, vn int32) error
	Purge(ctx context.Context, rdName string, vn int32) (bool, error)
	Records(ctx context.Context) (thin.Records, error)
	Allocation(ctx context.Context, image string) (int64, error)
}

// Result says what the caller does next.
type Result struct {
	// Released is true once nothing of the replica is mapped and its
	// node is in no volume's attach.nodes or attach.releasing: a replica
	// being deleted may then drop its finalizer. Its release is drained
	// from attach.releasing only on its report, so the replica stays
	// until the controller has read it.
	Released bool
	// Requeue is when to look again: Poll, or thin.Poll while a thin
	// volume is mapped here and its writes need watching (6.3).
	Requeue time.Duration
}

// space is what the commands need about the replica's shared space.
type space struct {
	shared    *crdv1alpha1.SharedSpace
	vgName    string
	vgUUID    string
	devs      []string
	extentKib int64
	// lvs are the space's LVs as this pass found them.
	lvs map[string]vg.LVInfo
}

// Sync brings this node's mappings of res's volumes in line with the
// attach values, and reports.
func (a *Attacher) Sync(ctx context.Context, res *crdv1alpha1.Resource) (Result, error) {
	sp, err := a.spaceOf(ctx, res)
	if err != nil {
		return Result{}, err
	}

	ctx, release, err := a.pass(ctx, sp.shared.Name)
	if err != nil {
		return Result{}, err
	}

	defer release()

	lvs, err := a.LVM.LVs(ctx, sp.vgName, sp.devs)
	if err != nil {
		return Result{}, fmt.Errorf("list the LVs of %s: %w", sp.vgName, err)
	}

	sp.lvs = map[string]vg.LVInfo{}
	for i := range lvs {
		sp.lvs[lvs[i].Name] = lvs[i]
	}

	numbers, err := a.volumeNumbers(ctx, res)
	if err != nil {
		return Result{}, err
	}

	result := Result{Released: true, Requeue: Poll}
	// inUse is the open count of any of the replica's devices (6.1).
	open := false

	for _, vn := range numbers {
		state, err := a.syncVolume(ctx, res, &sp, vn)
		if err != nil {
			return Result{}, err
		}

		result.Released = result.Released && state.released
		open = open || state.open

		if state.thinMapped {
			result.Requeue = thin.Poll
		}
	}

	if res.Status.InUse != open {
		next := res.DeepCopy()
		next.Status.InUse = open

		err = a.Client.Status().Update(ctx, next)
		if err != nil {
			return Result{}, fmt.Errorf("report inUse of %s: %w", res.Name, err)
		}

		*res = *next
	}

	return result, nil
}

// volumeState is what one volume's pass found.
type volumeState struct {
	// released: nothing of it is mapped here and the node is out of
	// its attach.nodes.
	released bool
	// open: the consumer's device is open.
	open bool
	// thinMapped: a thin volume is mapped here.
	thinMapped bool
}

// Sweep kills the mappings of space's LVs on this node that no object
// permits and no Resource of this node accounts for (D23): left by a
// node whose Resource was deleted while it was away, or by a crash
// between a map and its report. It must run only after the informers
// synced; every decision rests on a direct read, made once a pass, and
// no sync of the space runs between it and the kills. A pass whose syncs
// of the space did not leave within SweepWait is skipped with
// ErrSweepSkipped: the space is not swept, and the next pass tries again.
func (a *Attacher) Sweep(ctx context.Context, spaceID string) error {
	wait := a.SweepWait
	if wait <= 0 {
		wait = DefaultSweepWait
	}

	release, ok := a.Guards.take(ctx, spaceID, wait)
	if !ok {
		return fmt.Errorf("%w: %s", ErrSweepSkipped, spaceID)
	}

	defer release()

	// The pass holds the guard alone: its reads are bounded like a
	// sync's, so a read that hangs on the LUN gives the guard back
	// (review r4 MINOR 1). Its kills run detached from it.
	ctx, cancel := context.WithTimeout(ctx, a.passTimeout())
	defer cancel()

	var shared crdv1alpha1.SharedSpace

	err := a.Client.Get(ctx, client.ObjectKey{Name: spaceID}, &shared)
	if err != nil {
		return fmt.Errorf("get shared space %s: %w", spaceID, err)
	}

	// docs/storage-pool-lost.md 4.2: nothing is read of a lost space's
	// LUN; its mappings go by TearDownLost.
	if shared.Spec.Lost != nil {
		return nil
	}

	devs, err := a.Devices.Resolve(ctx, shared.Status.PVUUIDs)
	if err != nil {
		return fmt.Errorf("resolve the PVs of %s: %w", spaceID, err)
	}

	lvs, err := a.LVM.LVs(ctx, shared.Spec.VGName, devs)
	if err != nil {
		return fmt.Errorf("list the LVs of %s: %w", shared.Spec.VGName, err)
	}

	sp := space{shared: &shared, vgName: shared.Spec.VGName, devs: devs}

	return a.sweepLVs(ctx, &sp, lvs)
}

// sweepLVs sweeps the active mappings of lvs. Past the pass's deadline
// nothing more is decided: the rest waits for the next sweep, and this
// one does not count as run (review r5 MINOR 2).
func (a *Attacher) sweepLVs(ctx context.Context, sp *space, lvs []vg.LVInfo) error {
	// held is read once, at the first frozen layer that needs it.
	var held map[string]bool

	var errs []error

	for i := range lvs {
		err := ctx.Err()
		if err != nil {
			return errors.Join(append(errs, fmt.Errorf("sweep %s: %w", sp.shared.Name, err))...)
		}

		if !lvs[i].Active {
			continue
		}

		if held == nil && hasTagPrefix(&lvs[i], layer.TagLayerPrefix) {
			held, err = a.heldLayers(ctx, sp, "")
			if err != nil {
				return err
			}
		}

		errs = append(errs, a.sweepLV(ctx, sp, &lvs[i], held))
	}

	return errors.Join(errs...)
}

// sweepLV kills one active mapping that nothing permits, and unmaps a
// killed frozen layer that nothing holds open, whoever lists it: the
// chain maps it again read-only (D23).
func (a *Attacher) sweepLV(ctx context.Context, sp *space, logical *vg.LVInfo, held map[string]bool) error {
	vgName, devs := sp.vgName, sp.devs

	if logical.Killed && !logical.Open && hasTagPrefix(logical, layer.TagLayerPrefix) {
		err := a.lvm().LVDeactivate(ctx, vgName, devs, logical.Name)
		if err != nil {
			return fmt.Errorf("deactivate the killed layer %s/%s: %w", vgName, logical.Name, err)
		}

		return nil
	}

	kill, err := a.orphan(ctx, logical, held)
	if err != nil || !kill {
		return err
	}

	a.Log.Info("killing a mapping no object permits", "lv", logical.Name)

	if rdName, vn, ok := logical.Owner(); ok && a.Thin != nil && logical.HasTag(vg.TagQcow2) {
		_, err = a.Thin.Kill(ctx, rdName, vn)
		if err != nil {
			return fmt.Errorf("kill the thin export of %s: %w", logical.Name, err)
		}
	}

	err = a.lvm().LVKill(ctx, vgName, devs, logical.Name)
	if err != nil {
		return fmt.Errorf("kill %s/%s: %w", vgName, logical.Name, err)
	}

	return nil
}

// orphan reports whether an active LV is mapped here without permission
// and without a Resource of this node to account for it. A frozen layer
// is one when held, the layers of the chains this node holds and of the
// graphs its supervisor recorded, lacks it (C4).
func (a *Attacher) orphan(ctx context.Context, logical *vg.LVInfo, held map[string]bool) (bool, error) {
	if hasTagPrefix(logical, layer.TagLayerPrefix) {
		return !held[logical.Name], nil
	}

	rdName, vn, ok := logical.Owner()
	if !ok {
		return false, nil
	}

	var res crdv1alpha1.Resource

	err := a.Reader.Get(ctx, client.ObjectKey{Name: naming.Key(rdName + "." + a.Node)}, &res)
	if err == nil {
		return false, nil // Sync handles it.
	}

	if !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("read the resource of %s on %s: %w", rdName, a.Node, err)
	}

	vol, found, err := a.volume(ctx, rdName, vn)
	if err != nil {
		return false, err
	}

	if !found {
		return true, nil
	}

	if logical.HasTag(vg.TagCreating) && naming.Same(vol.Status.CreatingNode, a.Node) {
		return false, nil
	}

	return attach.Decide(vol, a.Node, attach.Local{Mapped: true, Open: logical.Open}) == attach.Kill, nil
}

// raiseInUse writes inUse true before the pass reports anything when the
// device is open and the replica does not say so yet; Sync lowers it only
// after every report. A report under a new epoch then never stands next
// to an inUse read before it: a move of a qcow2 volume trusts an idle
// report only when it was made after the call (D59), and inUse is part
// of it.
func (a *Attacher) raiseInUse(ctx context.Context, res *crdv1alpha1.Resource, open bool) error {
	if !open || res.Status.InUse {
		return nil
	}

	next := res.DeepCopy()
	next.Status.InUse = true

	err := a.Client.Status().Update(ctx, next)
	if err != nil {
		return fmt.Errorf("report inUse of %s: %w", res.Name, err)
	}

	*res = *next

	return nil
}

// settleAndRaise settles a killed mapping, then raises inUse for what is
// open after it, before the pass reports the volume.
func (a *Attacher) settleAndRaise(ctx context.Context, res *crdv1alpha1.Resource, sp *space, logical *vg.LVInfo,
	vn int32, epoch int64, isThin, killed bool, have attach.Local,
) (attach.Local, bool, error) {
	have, stop, err := a.settleKilledMapping(ctx, res, sp, logical, vn, epoch, isThin, killed, have)
	if err != nil || stop {
		return have, stop, err
	}

	return have, false, a.raiseInUse(ctx, res, have.Open)
}

// syncVolume handles one volume.
func (a *Attacher) syncVolume(ctx context.Context, res *crdv1alpha1.Resource, sp *space, vn int32,
) (volumeState, error) {
	rdName := res.Spec.ResourceDefinitionName

	vol, found, err := a.volume(ctx, rdName, vn)
	if err != nil {
		return volumeState{}, err
	}

	lvName := topLV(vol, found, sp, rdName, vn)
	logical := sp.lvs[lvName]

	isThin := thinVolume(vol, found, &logical)

	have, killed, err := a.local(ctx, rdName, vn, &logical, isThin)
	if err != nil {
		return volumeState{}, err
	}

	state := volumeState{open: have.Open, thinMapped: isThin && have.Mapped}

	if !found {
		return a.syncNoVolume(ctx, res, sp, lvName, vn, have, isThin, state)
	}

	epoch := vol.Spec.Attach.Epoch
	state.released = outOf(&vol.Spec.Attach, a.Node)

	// The coordinator of the space maps an LV it creates; on its own
	// node that mapping is its work, not an attachment (D23).
	if logical.HasTag(vg.TagCreating) && naming.Same(vol.Status.CreatingNode, a.Node) {
		return state, nil
	}

	have, stop, err := a.settleAndRaise(ctx, res, sp, &logical, vn, epoch, isThin, killed, have)
	if err != nil || stop {
		// A killed mapping still held is not released (review r5 MINOR 1).
		return volumeState{released: false, open: state.open, thinMapped: state.thinMapped}, err
	}

	state.open = have.Open

	// confirmed: the node's release is confirmed, nothing the volume
	// dropped still mapped here (review r3 M2).
	var confirmed bool

	switch attach.Decide(vol, a.Node, have) {
	case attach.Activate:
		state.thinMapped = isThin

		return state, a.activate(ctx, res, sp, logical, vn)
	case attach.Release:
		confirmed, err = a.release(ctx, res, sp, vol, lvName, vn, epoch, isThin)
	case attach.Kill:
		confirmed, err = a.kill(ctx, res, sp, vol, lvName, vn, epoch, isThin)
	case attach.Standby:
		return a.syncStandby(ctx, res, sp, vol, logical, vn, state)
	case attach.Keep, attach.Wait:
		return a.syncKept(ctx, res, sp, vol, logical, vn, have.Mapped, state)
	}

	state.released = state.released && confirmed

	return state, err
}

// syncKept keeps what the node maps of a volume, or reports it idle.
func (a *Attacher) syncKept(ctx context.Context, res *crdv1alpha1.Resource, sp *space, vol *crdv1alpha1.SharedVolume,
	logical vg.LVInfo, vn int32, mapped bool, state volumeState,
) (volumeState, error) {
	if mapped {
		// A mapping kept, or waiting to be let go, is not released.
		state.released = false

		return state, a.keep(ctx, res, sp, vol, logical, vn)
	}

	// A node out of attach.nodes confirms its release; one still in
	// attach.releasing does not count as released until that entry
	// drained, so state.released does not tell membership (D36).
	member := attach.InNodes(&vol.Spec.Attach, a.Node)

	confirmed, err := a.reportIdle(ctx, res, sp, vol, vn, member)
	state.released = state.released && confirmed

	return state, err
}

// outOf reports whether node is in neither attach.nodes nor
// attach.releasing. A node in attach.releasing is out of nodes, but its
// entry drains only on the release its replica reports; a replica that
// went before the controller read that report would take it along, and
// on a space with persistent reservations nothing else drains the
// entry, so the LV would stay forever (D36).
func outOf(cur *crdv1alpha1.SharedVolumeAttach, node string) bool {
	return !attach.InNodes(cur, node) && !attach.Releasing(cur, node)
}

// syncNoVolume handles a mapping no SharedVolume permits: the direct
// read confirmed that the object is gone.
func (a *Attacher) syncNoVolume(ctx context.Context, res *crdv1alpha1.Resource, sp *space, lvName string, vn int32,
	have attach.Local, isThin bool, state volumeState,
) (volumeState, error) {
	if have.Mapped {
		_, err := a.kill(ctx, res, sp, nil, lvName, vn, 0, isThin)

		return state, err
	}

	state.released = true

	return state, a.report(ctx, res, vn, inactive(0, 0), nil)
}

// settleKilledMapping settles a killed mapping (B1 of review r3): it is
// no attachment, whatever the node's permission. While its device is
// open the node reports Deactivating without a device and the sync
// stops (true); once closed, a permitted node maps the volume again
// through the activation of 6.1, with its checks. It returns what is
// mapped here after that.
func (a *Attacher) settleKilledMapping(ctx context.Context, res *crdv1alpha1.Resource, sp *space, logical *vg.LVInfo,
	vn int32, epoch int64, isThin, killed bool, have attach.Local,
) (attach.Local, bool, error) {
	if isThin {
		return a.settleKilledThin(ctx, res, sp, logical, vn, epoch, killed, have)
	}

	stop, err := a.settleKilled(ctx, res, sp, logical, vn, epoch)
	if err != nil || stop {
		return have, true, err
	}

	return attach.Local{Mapped: logical.Active, Open: logical.Open}, false, nil
}

// settleKilledThin settles a killed qcow2 mapping (8.4): the pod tears
// the volume down behind a drain daemon (killed), or the LV's table was
// wiped under a daemon that still runs, as the registrar's kill before
// a fresh registration does. A daemon that still runs is killed, the
// LV is deactivated, and the volume is reported Deactivating without a
// device and with the image closed, until the consumer closes the
// drain daemon's device and the pod forgets the volume. The next pass
// has nothing mapped here, and a writer attaches again through 6.1,
// never by keeping a report that says the image is open.
func (a *Attacher) settleKilledThin(ctx context.Context, res *crdv1alpha1.Resource, sp *space, logical *vg.LVInfo,
	vn int32, epoch int64, killed bool, have attach.Local,
) (attach.Local, bool, error) {
	wiped := logical.Active && logical.Killed
	if !killed && !wiped {
		return have, false, nil
	}

	if !killed && a.Thin != nil {
		_, err := a.Thin.Kill(ctx, res.Spec.ResourceDefinitionName, vn)
		if err != nil {
			return have, true, fmt.Errorf("kill the export of %s/%s: %w", sp.vgName, logical.Name, err)
		}
	}

	if logical.Active {
		err := a.lvm().LVKill(ctx, sp.vgName, sp.devs, logical.Name)
		if err != nil && !errors.Is(err, vg.ErrKilledButActive) {
			return have, true, fmt.Errorf("deactivate the killed %s/%s: %w", sp.vgName, logical.Name, err)
		}
	}

	return have, true, a.reportKilled(ctx, res, vn, epoch)
}

// syncStandby is a member of a qcow2 volume that is not the writer: a
// standby device (9.1). Without a thin data path nothing is served, and
// a mapping is killed as before.
func (a *Attacher) syncStandby(ctx context.Context, res *crdv1alpha1.Resource, sp *space, vol *crdv1alpha1.SharedVolume,
	logical vg.LVInfo, vn int32, state volumeState,
) (volumeState, error) {
	if a.Thin != nil {
		state.thinMapped = true

		return state, a.standby(ctx, res, sp, vol, logical, vn)
	}

	if state.thinMapped {
		_, err := a.kill(ctx, res, sp, vol, logical.Name, vn, vol.Spec.Attach.Epoch, true)

		return state, err
	}

	_, err := a.reportIdle(ctx, res, sp, vol, vn, true)

	return state, err
}

// reportIdle reports a volume this node does not map; a node out of
// attach.nodes has released it under the volume's epoch. A release or a
// kill cut short after the top went leaves the chain to this pass: its
// layers are unmapped before the release is confirmed (review r3 M2).
// The bool says whether a node out of attach.nodes confirmed it.
func (a *Attacher) reportIdle(ctx context.Context, res *crdv1alpha1.Resource, sp *space, vol *crdv1alpha1.SharedVolume,
	vn int32, member bool,
) (bool, error) {
	prev := sharedOf(res, vn)
	epoch := vol.Spec.Attach.Epoch

	if member {
		return false, a.report(ctx, res, vn, inactive(epoch, prev.ReleasedEpoch), nil)
	}

	if prev.ReleasedEpoch >= epoch {
		return true, a.report(ctx, res, vn, inactive(epoch, prev.ReleasedEpoch), nil)
	}

	// A node whose last release was confirmed has nothing of the volume
	// to let go: it confirms the epoch without reading the chain (review
	// r4 MINOR 3). One with no report yet may have mapped before it
	// could write one, and lets go once. A layer of the chain still
	// active was mapped since, by a standby whose report did not land,
	// and is let go (review r5 MINOR 3).
	if prev.State == crdv1alpha1.ResourceSharedStateInactive && prev.ObservedEpoch <= prev.ReleasedEpoch &&
		!chainActive(sp, vol) {
		return true, a.report(ctx, res, vn, inactive(epoch, epoch), nil)
	}

	return a.letGo(ctx, res, sp, vol, vn, epoch)
}

// letGo unmaps what the release of the volume left of its chain and
// reports it inactive, the release confirmed under epoch unless a layer
// the volume dropped stays mapped (review r3 M2, MINOR 1). The bool
// says whether it confirmed.
func (a *Attacher) letGo(ctx context.Context, res *crdv1alpha1.Resource, sp *space, vol *crdv1alpha1.SharedVolume,
	vn int32, epoch int64,
) (bool, error) {
	prev := sharedOf(res, vn)

	stays, err := a.unmapChain(ctx, sp, vol)
	if err != nil {
		return false, err
	}

	if len(stays) > 0 {
		a.Log.Info("not confirming the release: a layer the volume dropped stays mapped",
			"resource", res.Spec.ResourceDefinitionName, "volume", vn, "epoch", epoch, "layers", stays)

		return false, a.report(ctx, res, vn, inactive(epoch, prev.ReleasedEpoch), nil)
	}

	return true, a.report(ctx, res, vn, inactive(epoch, max(prev.ReleasedEpoch, epoch)), nil)
}

// thinVolume reports whether a volume is thin: by its object, or by
// its LV's tag when the object is gone.
func thinVolume(vol *crdv1alpha1.SharedVolume, found bool, logical *vg.LVInfo) bool {
	if found {
		return vol.Spec.Format == crdv1alpha1.SharedVolumeFormatQcow2
	}

	return logical.HasTag(vg.TagQcow2)
}

// local is what this node holds of a volume. A thin volume is mapped
// while its LV is active or its consumer device exists, and open while
// that device is: its LV is always open, by the daemon. The second
// result says that the pod tears the thin volume down after a kill.
func (a *Attacher) local(ctx context.Context, rdName string, vn int32, logical *vg.LVInfo, isThin bool,
) (attach.Local, bool, error) {
	if !isThin || a.Thin == nil {
		return attach.Local{Mapped: logical.Active, Open: logical.Open}, false, nil
	}

	dev, err := a.Thin.Device(ctx, rdName, vn)
	if err != nil {
		return attach.Local{}, false, fmt.Errorf("inspect the device of %s/%d: %w", rdName, vn, err)
	}

	return attach.Local{Mapped: logical.Active || dev.Exists, Open: dev.Open}, dev.Killed, nil
}

// activate is the intent-before-action sequence of 6.1.
func (a *Attacher) activate(ctx context.Context, res *crdv1alpha1.Resource, sp *space, logical vg.LVInfo, vn int32) error {
	rdName := res.Spec.ResourceDefinitionName

	vol, found, err := a.volume(ctx, rdName, vn)
	if err != nil || !found {
		return err
	}

	epoch := vol.Spec.Attach.Epoch
	prev := sharedOf(res, vn)
	isThin := vol.Spec.Format == crdv1alpha1.SharedVolumeFormatQcow2

	if isThin && a.Thin == nil {
		a.Log.Info("not mapping", "resource", rdName, "volume", vn, "reason", errThinNotServed.Error())

		return a.report(ctx, res, vn, inactive(epoch, prev.ReleasedEpoch), nil)
	}

	intent := crdv1alpha1.ResourceSharedStatus{
		VolumeNumber: vn, ObservedEpoch: epoch, State: crdv1alpha1.ResourceSharedStateActivating,
		ReleasedEpoch: prev.ReleasedEpoch, RefreshedSizeKib: prev.RefreshedSizeKib,
	}

	// A writer records that it opens the image before it starts the
	// daemon, so the field never shows less than the truth (6.1).
	if isThin {
		intent.ImageOpenEpoch = &epoch
	}

	err = a.report(ctx, res, vn, &intent, nil)
	if err != nil {
		return err
	}

	// The intent is acknowledged; now the direct read.
	vol, found, err = a.volume(ctx, rdName, vn)
	if err != nil {
		return err
	}

	refusal := a.mayMap(ctx, vol, found, epoch)
	if refusal != nil {
		a.Log.Info("not mapping", "resource", rdName, "volume", vn, "reason", refusal.Error())

		return a.report(ctx, res, vn, inactive(epoch, prev.ReleasedEpoch), nil)
	}

	err = a.mapImage(ctx, sp, vol, topLV(vol, true, sp, rdName, vn))
	if err != nil {
		return err
	}

	// The LV of a thin volume holds its qcow2 image, never a
	// filesystem: the thin path takes over and formats the consumer's
	// device once the daemon serves it (formatThin).
	if isThin {
		return a.keepThin(ctx, res, sp, vol, logical, vn)
	}

	// The device is reported only once it carries its filesystem; a
	// failed format leaves the intent in place and keep retries it.
	err = a.format(ctx, res, sp, vol, logical, vn)
	if err != nil {
		return err
	}

	return a.reportActive(ctx, res, sp, logical, vn, epoch, prev.ReleasedEpoch)
}

// mayMap checks, on a direct read made after the intent was acknowledged,
// that this node may still map at epoch and nobody else holds the volume.
func (a *Attacher) mayMap(ctx context.Context, vol *crdv1alpha1.SharedVolume, found bool, epoch int64) error {
	if !found {
		return fmt.Errorf("%w: the SharedVolume is gone", errNotPermitted)
	}

	if vol.Spec.Attach.Epoch != epoch {
		return fmt.Errorf("%w: the attach moved from epoch %d to %d", errNotPermitted, epoch, vol.Spec.Attach.Epoch)
	}

	if attach.Decide(vol, a.Node, attach.Local{}) != attach.Activate {
		return fmt.Errorf("%w: epoch %d does not let this node map", errNotPermitted, epoch)
	}

	var shared crdv1alpha1.SharedSpace

	err := a.Reader.Get(ctx, client.ObjectKey{Name: vol.Spec.SharedSpaceID}, &shared)
	if err != nil {
		return fmt.Errorf("%w: read shared space %s: %w", errNotPermitted, vol.Spec.SharedSpaceID, err)
	}

	err = attach.Registered(&shared, a.Node)
	if err != nil {
		return fmt.Errorf("%w: %w", errNotPermitted, err)
	}

	reports, err := a.reports(ctx, vol)
	if err != nil {
		return err
	}

	return attach.NobodyElse(vol, a.Node, reports) //nolint:wrapcheck // the refusal is logged as is
}

// keep reports a mapping this node may keep, refreshing it first when
// the LV grew (6.2).
func (a *Attacher) keep(ctx context.Context, res *crdv1alpha1.Resource, sp *space, vol *crdv1alpha1.SharedVolume,
	logical vg.LVInfo, vn int32,
) error {
	if vol.Spec.Format == crdv1alpha1.SharedVolumeFormatQcow2 && a.Thin != nil {
		return a.keepWriter(ctx, res, sp, vol, logical, vn)
	}

	if sharedOf(res, vn).State != crdv1alpha1.ResourceSharedStateActive {
		err := a.format(ctx, res, sp, vol, logical, vn)
		if err != nil {
			return err
		}
	}

	return a.reportActive(ctx, res, sp, logical, vn, vol.Spec.Attach.Epoch, sharedOf(res, vn).ReleasedEpoch)
}

// keepWriter is the writer of a qcow2 volume that has its device (9.2).
// It gives the image up when the other member asks for it or when its
// own QEMU dropped the write lock (attach.GivesUp), and the controller
// then makes the other member the writer. A writer whose device stands
// by takes the image as at a first attach: the intent, the direct read
// that nobody else has the image open, then the LV and the daemon, so
// that a crash between any two steps repeats the check. One that gave
// the image up at this epoch takes it back only as attach.Retakes says.
func (a *Attacher) keepWriter(ctx context.Context, res *crdv1alpha1.Resource, sp *space, vol *crdv1alpha1.SharedVolume,
	logical vg.LVInfo, vn int32,
) error {
	reports, err := a.reports(ctx, vol)
	if err != nil {
		return err
	}

	usage, err := a.Thin.Observe(ctx, res.Spec.ResourceDefinitionName, vn)
	if err != nil {
		return fmt.Errorf("watch %s/%s: %w", sp.vgName, logical.Name, err)
	}

	// Kept while not a member: in releasing, with the device still open.
	if usage.Standby && !attach.InNodes(&vol.Spec.Attach, a.Node) {
		return a.releaseStandby(ctx, res, vol, vn, &usage)
	}

	if attach.GivesUp(vol, a.Node, usage.Holder, reports) {
		return a.standby(ctx, res, sp, vol, logical, vn)
	}

	prev := sharedOf(res, vn)
	given := gaveUp(&prev, vol.Spec.Attach.Epoch)

	if given && !attach.Retakes(vol, a.Node, usage.Holder, usage.Waiting, reports) {
		return a.standby(ctx, res, sp, vol, logical, vn)
	}

	// Serving goes on without a check only while the report says the
	// image is open here. A writer that gave the image up, or never
	// reported it open, takes it through the intent and the direct
	// read, even if the pod has lost its record of the standby (m5).
	if !usage.Standby && !given && prev.State == crdv1alpha1.ResourceSharedStateActive && prev.ImageOpenEpoch != nil {
		return a.keepThin(ctx, res, sp, vol, logical, vn)
	}

	return a.activate(ctx, res, sp, logical, vn)
}

// releaseStandby is a node in releasing whose standby device is still
// open (8.3, 9.2). Such a node never gets the image back: it is not
// made available again before it let go (attach.MakeAvailable), so a
// request that waits on its device asks for nothing, and while it waits
// it keeps its opener, and with it the device, the release and the next
// writer's activation waiting for ever. What waits is failed at once by
// a refuse, which the pod declines while a holder has QEMU's write lock
// (R4): that device stays armed and the wait is reported. The node
// reports Deactivating meanwhile, never the image open, and the release
// follows once the device is closed (Decide).
func (a *Attacher) releaseStandby(ctx context.Context, res *crdv1alpha1.Resource, vol *crdv1alpha1.SharedVolume,
	vn int32, usage *thin.Usage,
) error {
	rdName := res.Spec.ResourceDefinitionName
	epoch := vol.Spec.Attach.Epoch
	waiting := usage.Waiting

	if waiting {
		err := a.Thin.Refuse(ctx, rdName, vn)

		switch {
		case errors.Is(err, thin.ErrNotRefused):
			a.Log.Info("letting go, but the device is held with the write lock: it stays armed", "resource", rdName,
				"volume", vn, "epoch", epoch)
		case err != nil:
			return fmt.Errorf("refuse on %s/%d: %w", rdName, vn, err)
		default:
			a.Log.Info("failing requests that wait on a device this node lets go", "resource", rdName, "volume", vn,
				"epoch", epoch, "since", usage.WaitingSince, "holder", usage.Holder)

			waiting = false
		}
	}

	prev := sharedOf(res, vn)

	return a.report(ctx, res, vn, &crdv1alpha1.ResourceSharedStatus{
		VolumeNumber: vn, ObservedEpoch: epoch, State: crdv1alpha1.ResourceSharedStateDeactivating,
		ReleasedEpoch: prev.ReleasedEpoch, Waiting: waiting, Holder: usage.Holder,
	}, nil)
}

// gaveUp reports whether prev says that the node gave the image up at
// epoch: Active there with the image closed. A new writer has no such
// report at the epoch that made it the writer, so it takes the image.
func gaveUp(prev *crdv1alpha1.ResourceSharedStatus, epoch int64) bool {
	return prev.ObservedEpoch == epoch && prev.State == crdv1alpha1.ResourceSharedStateActive && prev.ImageOpenEpoch == nil
}

// drain fails what waits on the standby device of vol when it has waited
// longer than DrainAfter without asking for the image (attach.DrainsWait).
// It reports whether it did.
func (a *Attacher) drain(ctx context.Context, rdName string, vn int32, vol *crdv1alpha1.SharedVolume,
	usage *thin.Usage,
) (bool, error) {
	after := a.DrainAfter
	if after <= 0 {
		after = DefaultDrainAfter
	}

	now := time.Now
	if a.Now != nil {
		now = a.Now
	}

	if !usage.Waiting || usage.WaitingSince.IsZero() || now().Sub(usage.WaitingSince) < after {
		return false, nil
	}

	writerHolder := usage.Holder

	if !naming.Same(vol.Spec.Attach.WriterNode, a.Node) {
		reports, err := a.reports(ctx, vol)
		if err != nil {
			return false, err
		}

		writerHolder = ""

		if rep, ok := reports.Lookup(vol.Spec.Attach.WriterNode); ok && rep.Shared != nil {
			// A writer that gave the image up takes nothing from
			// anybody: the requests ask for the image (inc1).
			if gaveUp(rep.Shared, vol.Spec.Attach.Epoch) {
				return false, nil
			}

			writerHolder = rep.Shared.Holder
		}
	}

	if !attach.DrainsWait(usage.Holder, writerHolder) {
		return false, nil
	}

	a.Log.Info("failing requests that waited without asking for the image", "resource", rdName, "volume", vn,
		"since", usage.WaitingSince, "holder", usage.Holder, "writerHolder", writerHolder)

	err := a.Thin.Refuse(ctx, rdName, vn)
	if errors.Is(err, thin.ErrNotRefused) {
		a.Log.Info("the requests are a guest's: the device stays armed", "resource", rdName, "volume", vn)

		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("refuse on %s/%d: %w", rdName, vn, err)
	}

	return true, nil
}

// standby gives this node the consumer's device without the image, and
// gives the image up if it had it (9.2, step 2): the permit is removed
// and the daemon quits, then the LV is deactivated, and only then does
// the report say that the image is not open. A deactivation that is
// refused ends the step before that report, so the image is never
// reported closed while anything here can still write it. The chain's
// frozen layers are mapped read-only before the report and stay mapped
// (S19): a takeover then activates only the top.
func (a *Attacher) standby(ctx context.Context, res *crdv1alpha1.Resource, sp *space, vol *crdv1alpha1.SharedVolume,
	logical vg.LVInfo, vn int32,
) error {
	rdName := res.Spec.ResourceDefinitionName
	prev := sharedOf(res, vn)

	path, err := a.Thin.Standby(ctx, &thin.Volume{
		Definition: rdName, Number: vn, Image: "/dev/" + sp.vgName + "/" + topLV(vol, true, sp, rdName, vn),
		VirtualBytes: vol.Spec.VirtualSizeKib * kib, Policy: policy(sp, vol), Allocated: prev.AllocatedKib * kib,
		Backing: backing(sp, vol), DMUUID: consumerUUID(sp.vgUUID, vol),
	})
	if err != nil {
		err = fmt.Errorf("stand by %s/%s: %w", sp.vgName, logical.Name, err)

		return errors.Join(err, a.reportWaiting(ctx, res, vol, logical, vn))
	}

	if logical.Active {
		err = a.lvm().LVDeactivate(ctx, sp.vgName, sp.devs, logical.Name)
		if err != nil {
			return fmt.Errorf("deactivate %s/%s: %w", sp.vgName, logical.Name, err)
		}
	}

	err = a.mapChain(ctx, sp, vol)
	if err != nil {
		return err
	}

	// The standby's record names the new chain: what it dropped goes
	// (7.2).
	_, err = a.unmapDropped(ctx, sp, vol)
	if err != nil {
		return err
	}

	usage, err := a.Thin.Observe(ctx, rdName, vn)
	if err != nil {
		return fmt.Errorf("watch %s/%s: %w", sp.vgName, logical.Name, err)
	}

	drained, err := a.drain(ctx, rdName, vn, vol, &usage)
	if err != nil {
		return err
	}

	report := crdv1alpha1.ResourceSharedStatus{
		VolumeNumber: vn, ObservedEpoch: vol.Spec.Attach.Epoch, State: crdv1alpha1.ResourceSharedStateActive,
		ReleasedEpoch: prev.ReleasedEpoch, Waiting: usage.Waiting && !drained, Holder: usage.Holder,
	}

	a.logStandby(rdName, vn, vol, &prev, &report)

	return a.report(ctx, res, vn, &report, &crdv1alpha1.ResourceVolumeStatus{
		VolumeNumber: vn, StoragePool: res.Spec.StoragePool, DevicePath: path,
		AppliedSizeKib: vol.Spec.VirtualSizeKib, AllocatedKib: logical.SizeKib,
	})
}

// logStandby logs a standby device whose report changes: the image
// given up here, or what waits on the device and what its holders
// hold. A takeover is decided on these, and a handover that hangs is
// read from them (inc1).
func (a *Attacher) logStandby(rdName string, vn int32, vol *crdv1alpha1.SharedVolume,
	prev, next *crdv1alpha1.ResourceSharedStatus,
) {
	if prev.ImageOpenEpoch != nil {
		a.Log.Info("gave the image up", "resource", rdName, "volume", vn, "epoch", vol.Spec.Attach.Epoch,
			"holder", next.Holder, "writer", vol.Spec.Attach.WriterNode)
	}

	if prev.ObservedEpoch == next.ObservedEpoch && prev.Waiting == next.Waiting && prev.Holder == next.Holder {
		return
	}

	a.Log.Info("standing by", "resource", rdName, "volume", vn, "epoch", vol.Spec.Attach.Epoch,
		"waiting", next.Waiting, "holder", next.Holder, "writer", vol.Spec.Attach.WriterNode)
}

// reportWaiting reports what waits on the standby device of volume vn
// and what its holders hold when the pod did not answer the standby
// (Q5). The controller decides a takeover on that report, and a call to
// the pod that fails or hangs must not hide a member that asks for the
// image. The report says that the image is not open here, which holds
// while the LV is not active on this node: no daemon has it open then.
// It is written when the report says so already at this epoch, or when
// requests wait on the device, which then exists; the volume's device
// entry stays as it was.
func (a *Attacher) reportWaiting(ctx context.Context, res *crdv1alpha1.Resource, vol *crdv1alpha1.SharedVolume,
	logical vg.LVInfo, vn int32,
) error {
	if logical.Active {
		return nil
	}

	rdName := res.Spec.ResourceDefinitionName
	prev := sharedOf(res, vn)
	epoch := vol.Spec.Attach.Epoch

	usage, err := a.Thin.Observe(ctx, rdName, vn)
	if err != nil {
		return fmt.Errorf("watch volume %d of %s: %w", vn, rdName, err)
	}

	standing := prev.ObservedEpoch == epoch && prev.State == crdv1alpha1.ResourceSharedStateActive &&
		prev.ImageOpenEpoch == nil
	if !standing && !usage.Waiting {
		return nil
	}

	report := crdv1alpha1.ResourceSharedStatus{
		VolumeNumber: vn, ObservedEpoch: epoch, State: crdv1alpha1.ResourceSharedStateActive,
		ReleasedEpoch: prev.ReleasedEpoch, Waiting: usage.Waiting, Holder: usage.Holder,
	}

	var device *crdv1alpha1.ResourceVolumeStatus

	idx := slices.IndexFunc(res.Status.Volumes, func(v crdv1alpha1.ResourceVolumeStatus) bool {
		return v.VolumeNumber == vn
	})
	if idx >= 0 {
		kept := res.Status.Volumes[idx]
		device = &kept
	}

	return a.report(ctx, res, vn, &report, device)
}

// mapOrRefresh maps the image's chain when the LV is not active, or
// refreshes the LV when the coordinator extended it since the last
// report.
func (a *Attacher) mapOrRefresh(ctx context.Context, sp *space, vol *crdv1alpha1.SharedVolume, logical *vg.LVInfo,
	prev *crdv1alpha1.ResourceSharedStatus,
) error {
	if !logical.Active {
		return a.mapImage(ctx, sp, vol, logical.Name)
	}

	if prev.RefreshedSizeKib != 0 && logical.SizeKib > prev.RefreshedSizeKib {
		err := a.lvm().LVRefresh(ctx, sp.vgName, sp.devs, logical.Name)
		if err != nil {
			return fmt.Errorf("refresh %s/%s: %w", sp.vgName, logical.Name, err)
		}
	}

	return nil
}

// activeReport is the writer's report at the volume's epoch: the image
// open since the epoch it was first opened at, and the growth request
// carried over only from a report on the same top (S21).
func activeReport(prev *crdv1alpha1.ResourceSharedStatus, vol *crdv1alpha1.SharedVolume, vn int32, lvKib int64,
	usage *thin.Usage, allocatedKib int64,
) crdv1alpha1.ResourceSharedStatus {
	epoch := vol.Spec.Attach.Epoch

	opened := prev.ImageOpenEpoch
	if opened == nil {
		opened = &epoch
	}

	requested := prev.RequestedPhysicalSizeKib
	if prev.TopID != topID(vol) {
		requested = 0
	}

	return crdv1alpha1.ResourceSharedStatus{
		VolumeNumber: vn, ObservedEpoch: epoch, State: crdv1alpha1.ResourceSharedStateActive,
		ReleasedEpoch: prev.ReleasedEpoch, ImageOpenEpoch: opened, RefreshedSizeKib: lvKib,
		RequestedPhysicalSizeKib: max(requested, ceilKib(usage.Requested)),
		AllocatedKib:             max(allocatedKib, ceilKib(usage.Allocated)),
		Holder:                   usage.Holder,
		TopID:                    topID(vol),
		Cut:                      cutReport(vol, usage.Cut),
		Merge:                    mergeReport(vol, usage.Merge),
	}
}

// keepThin brings the writer's data path up or keeps it (7.3): the LV
// is refreshed when the coordinator extended it, the daemon and the
// consumer device exist at the volume's virtual size, and the growth
// policy runs on the highest written offset (6.3). It reports Active
// with the device, the image open under the epoch, and the size the
// writer asks for.
func (a *Attacher) keepThin(ctx context.Context, res *crdv1alpha1.Resource, sp *space, vol *crdv1alpha1.SharedVolume,
	logical vg.LVInfo, vn int32,
) error {
	rdName := res.Spec.ResourceDefinitionName
	prev := sharedOf(res, vn)

	err := a.mapOrRefresh(ctx, sp, vol, &logical, &prev)
	if err != nil {
		return err
	}

	plan, refreshed, err := a.prepareMerge(ctx, sp, vol, &prev)
	if err != nil {
		return err
	}

	allocatedKib, err := a.allocated(ctx, vol)
	if err != nil {
		return err
	}

	cut, err := a.cutSpec(ctx, vol)
	if err != nil {
		return err
	}

	// The permit and the request to serve follow the activation (8.2):
	// the pod opens the image only while the permit exists.
	path, err := a.Thin.Attach(ctx, &thin.Volume{
		Definition: rdName, Number: vn, Image: "/dev/" + sp.vgName + "/" + logical.Name,
		VirtualBytes: vol.Spec.VirtualSizeKib * kib, Policy: policy(sp, vol), Allocated: allocatedKib * kib,
		Backing: backing(sp, vol), DMUUID: consumerUUID(sp.vgUUID, vol), Cut: cut, Generations: a.generations(ctx, vol, plan),
		Merge: plan.supervisorSpec(), MergeAllocated: layerOf(&prev, plan.base()).AllocatedKib * kib,
	})
	if err != nil {
		return fmt.Errorf("serve %s/%s: %w", sp.vgName, logical.Name, err)
	}

	usage, err := a.Thin.Observe(ctx, rdName, vn)
	if err != nil {
		return fmt.Errorf("watch %s/%s: %w", sp.vgName, logical.Name, err)
	}

	if usage.Blocked != "" {
		a.Log.Info("the qsd pod does not run the image", "resource", rdName, "volume", vn, "reason", usage.Blocked)
	}

	ready, held, err := a.readyToReport(ctx, res, sp, vol, &usage, &prev, logical.Name, path, vn)
	if !ready || err != nil {
		return err
	}

	report := activeReport(&prev, vol, vn, logical.SizeKib, &usage, allocatedKib)
	if held {
		// Only the epoch waits: the growth, the cut and the merge's
		// progress go out under the epoch already confirmed (review r3
		// M3).
		report.ObservedEpoch, report.ImageOpenEpoch = prev.ObservedEpoch, prev.ImageOpenEpoch
	}
	// The job's reports, or before the job the base's estimate: one of
	// them is empty.
	report.Layers = append(layerReports(plan, &prev, &usage, refreshed), a.baseEstimate(ctx, sp, vol, &prev)...)

	// Reported as a local STORAGE-only volume, as for raw (D38): the
	// device and the size the consumer sees, no DRBD disk state, and as
	// allocated the LV's size, what the pool has given up (10).
	return a.report(ctx, res, vn, &report, &crdv1alpha1.ResourceVolumeStatus{
		VolumeNumber: vn, StoragePool: res.Spec.StoragePool, DevicePath: path,
		AppliedSizeKib: vol.Spec.VirtualSizeKib, AllocatedKib: logical.SizeKib,
	})
}

// readyToReport says whether the writer's Active report may go out: the
// daemon runs the recorded graph (runsTheGraph), and a report whose epoch
// is held back goes out only over an earlier Active one. A filesystem
// volume's device is formatted then, before its first report, so that the
// filesystem goes into the image the report names (formatThin). The
// second result is runsTheGraph's.
func (a *Attacher) readyToReport(ctx context.Context, res *crdv1alpha1.Resource, sp *space,
	vol *crdv1alpha1.SharedVolume, usage *thin.Usage, prev *crdv1alpha1.ResourceSharedStatus, lvName, device string,
	vn int32,
) (bool, bool, error) {
	runs, held, err := a.runsTheGraph(ctx, sp, vol, usage, prev, "/dev/"+sp.vgName+"/"+lvName,
		res.Spec.ResourceDefinitionName, vn)
	if !runs || err != nil || (held && prev.State != crdv1alpha1.ResourceSharedStateActive) {
		return false, held, err
	}

	return true, held, a.formatThin(ctx, res, vol, vn, device, usage)
}

// runsTheGraph says whether the writer's daemon runs the volume's
// recorded graph, so that its report may go out; once it does, the
// layers the new graph dropped are unmapped before that report (7.2,
// C17). The second result holds the report's epoch back while a layer
// the volume itself dropped stays mapped: naming the epoch would confirm
// the drop (review r2 MINOR 2, r3 M3).
func (a *Attacher) runsTheGraph(ctx context.Context, sp *space, vol *crdv1alpha1.SharedVolume,
	usage *thin.Usage, prev *crdv1alpha1.ResourceSharedStatus, image, rdName string, vn int32,
) (bool, bool, error) {
	behind := graphBehind(usage, prev, image, topID(vol), mergedAhead(vol, usage))
	if behind != "" {
		a.Log.Info("not reporting the epoch: the daemon does not run the recorded graph", "resource", rdName,
			"volume", vn, "epoch", vol.Spec.Attach.Epoch, "reason", behind)

		return false, false, nil
	}

	kept, err := a.unmapDropped(ctx, sp, vol)
	if err != nil {
		return false, false, err
	}

	stays, err := a.ownDrops(ctx, sp, vol, kept)
	if err != nil || len(stays) == 0 {
		return err == nil, false, err
	}

	a.Log.Info("not reporting the epoch: a layer the chain dropped stays mapped", "resource", rdName,
		"volume", vn, "epoch", vol.Spec.Attach.Epoch, "layers", stays)

	return true, true, nil
}

// graphBehind says why the writer's report must not name the volume's
// epoch yet, empty when it may: a report says what runs (S23), so it
// waits while the daemon writes another top than the recorded image, or
// runs the recorded one unconfirmed. A daemon whose job of the volume's
// spec.merge completed runs the record less the merged layer, which is
// what that record asks for, until the controller writes the result
// (8.2): it is ahead, not behind, and its report, the job's Done in it,
// goes out, so that the controller records the result. A daemon that
// does not run is started from the record, and the report is the
// intent's, unless the pod's record starts it on another top: a switch
// staged for a cut that a restart interrupted (S24). A pod that does not
// say what runs is believed only while the top its last Active report
// served is still the recorded one: an activation's report left no
// daemon on another top.
func graphBehind(usage *thin.Usage, prev *crdv1alpha1.ResourceSharedStatus, image, top string, ahead bool) string {
	graph := usage.Graph
	if graph == nil {
		if prev.State == crdv1alpha1.ResourceSharedStateActive && prev.TopID != top {
			return "the qsd pod does not report its graph and the top changed; upgrade the pod"
		}

		return ""
	}

	switch {
	case graph.Top == "" && graph.Start != "" && graph.Start != image:
		return "no daemon runs, and one would start on " + graph.Start + ", not " + image
	case graph.Top == "":
		return ""
	case graph.Top != image:
		return "the daemon writes " + graph.Top + ", not " + image
	case !graph.Live && !ahead:
		return "the daemon's graph is not confirmed"
	}

	return ""
}

// mergedAhead reports whether the pod says the job of the volume's
// spec.merge completed: the supervisor dropped the merged layer from the
// running graph, read the graph back, and keeps the daemon running ahead
// of the record until the controller records the result (8.2). A failed
// or cancelled job left the graph as recorded, which the pod confirms.
func mergedAhead(vol *crdv1alpha1.SharedVolume, usage *thin.Usage) bool {
	report := mergeReport(vol, usage.Merge)

	return report != nil && report.State == crdv1alpha1.ResourceSharedMergeDone
}

// ceilKib is bytes in KiB, rounded up.
func ceilKib(bytes int64) int64 { return (bytes + kib - 1) / kib }

// allocated is the largest allocation any node has reported for the
// volume: the seed of the growth loop after a reboot or a change of
// writer (7.4, 9.2).
func (a *Attacher) allocated(ctx context.Context, vol *crdv1alpha1.SharedVolume) (int64, error) {
	reports, err := a.reports(ctx, vol)
	if err != nil {
		return 0, err
	}

	var out int64

	for _, report := range reports {
		if report.Shared != nil && report.Shared.TopID == topID(vol) {
			out = max(out, report.Shared.AllocatedKib)
		}
	}

	return out, nil
}

// kib is a kibibyte in bytes.
const kib = int64(1) << 10

// policy is the growth policy of vol in the space sp: its spec.qcow2
// (docs/shared-lun-qcow2.md 7).
func policy(sp *space, vol *crdv1alpha1.SharedVolume) supervisor.Policy {
	pol := thin.PolicyOf(&sp.shared.Spec.Qcow2, vol.Spec.MaxPhysicalSizeKib*kib, sp.extentKib*kib)
	if pol.MaxPhysical <= 0 {
		pol.MaxPhysical = thin.Cap(vol.Spec.VirtualSizeKib*kib, pol.Extent, pol.SuspendBelow)
	}

	maxPhysical := pol.MaxPhysical
	pol.FullImage = min(thin.Measure(vol.Spec.VirtualSizeKib*kib), maxPhysical)

	return pol
}

// reportActive refreshes the mapping when the LV is larger than what the
// node last reported, then reports Active with the device.
func (a *Attacher) reportActive(ctx context.Context, res *crdv1alpha1.Resource, sp *space, logical vg.LVInfo, vn int32,
	epoch, releasedEpoch int64,
) error {
	prev := sharedOf(res, vn)
	refreshed := prev.RefreshedSizeKib

	if refreshed != 0 && logical.SizeKib > refreshed {
		err := a.lvm().LVRefresh(ctx, sp.vgName, sp.devs, logical.Name)
		if err != nil {
			return fmt.Errorf("refresh %s/%s: %w", sp.vgName, logical.Name, err)
		}
	}

	report := crdv1alpha1.ResourceSharedStatus{
		VolumeNumber: vn, ObservedEpoch: epoch, State: crdv1alpha1.ResourceSharedStateActive,
		ReleasedEpoch: releasedEpoch, RefreshedSizeKib: logical.SizeKib,
	}

	// The volume is reported as the satellite reports a local
	// STORAGE-only one (stampVolumeStatus): a device and the size it
	// applied, no DRBD disk state, so `linstor r l` shows it Created.
	return a.report(ctx, res, vn, &report, &crdv1alpha1.ResourceVolumeStatus{
		VolumeNumber: vn, StoragePool: res.Spec.StoragePool, DevicePath: "/dev/" + sp.vgName + "/" + logical.Name,
		AppliedSizeKib: logical.SizeKib,
	})
}

// settleKilled handles a killed mapping: open, it is reported
// Deactivating and the sync stops (true); closed, it is deactivated and
// logical says so.
func (a *Attacher) settleKilled(ctx context.Context, res *crdv1alpha1.Resource, sp *space, logical *vg.LVInfo,
	vn int32, epoch int64,
) (bool, error) {
	if !logical.Active || !logical.Killed {
		return false, nil
	}

	if logical.Open {
		return true, a.reportKilled(ctx, res, vn, epoch)
	}

	err := a.lvm().LVDeactivate(ctx, sp.vgName, sp.devs, logical.Name)
	if err != nil {
		return false, fmt.Errorf("deactivate the killed %s/%s: %w", sp.vgName, logical.Name, err)
	}

	logical.Active, logical.Killed = false, false

	return false, nil
}

// reportKilled reports a killed mapping whose device is still open:
// Deactivating, without a device path.
func (a *Attacher) reportKilled(ctx context.Context, res *crdv1alpha1.Resource, vn int32, epoch int64) error {
	prev := sharedOf(res, vn)

	return a.report(ctx, res, vn, &crdv1alpha1.ResourceSharedStatus{
		VolumeNumber: vn, ObservedEpoch: epoch, State: crdv1alpha1.ResourceSharedStateDeactivating,
		ReleasedEpoch: prev.ReleasedEpoch,
	}, nil)
}

// release closes gracefully: the node is in releasing and the device is
// not open. The layers of the volume's chain that nothing else here
// needs are unmapped after the top and before the report (C17).
func (a *Attacher) release(ctx context.Context, res *crdv1alpha1.Resource, sp *space, vol *crdv1alpha1.SharedVolume,
	lvName string, vn int32, epoch int64, isThin bool,
) (bool, error) {
	// Thin: the device goes, then the daemon flushes, closes the image
	// and exits (7.3); only then may the LV go and imageOpenEpoch with
	// it.
	if isThin && a.Thin != nil {
		err := a.Thin.Detach(ctx, res.Spec.ResourceDefinitionName, vn)
		if err != nil {
			return false, fmt.Errorf("detach %s/%s: %w", sp.vgName, lvName, err)
		}
	}

	err := a.lvm().LVDeactivate(ctx, sp.vgName, sp.devs, lvName)
	if err != nil {
		return false, fmt.Errorf("deactivate %s/%s: %w", sp.vgName, lvName, err)
	}

	return a.letGo(ctx, res, sp, vol, vn, epoch)
}

// kill takes the mapping away from a node that was overruled (D23). An
// open device keeps the LV active with the error target until its holder
// closes it; the node reports Deactivating meanwhile. vol, nil when the
// object is gone, names the chain unmapped with the top (C4, C17). The
// bool says whether the release is confirmed: never while the LV is
// still held or the kill failed (review r4 MINOR 9).
func (a *Attacher) kill(ctx context.Context, res *crdv1alpha1.Resource, sp *space, vol *crdv1alpha1.SharedVolume,
	lvName string, vn int32, epoch int64, isThin bool,
) (bool, error) {
	prev := sharedOf(res, vn)

	a.Log.Info("killing a mapping this node is not permitted", "resource", res.Spec.ResourceDefinitionName,
		"volume", vn, "epoch", epoch)

	// Thin: the consumer's I/O fails and the daemon dies without a
	// flush before the LV goes (D23). The daemon is gone after this
	// even while the error device is still held open.
	stillOpen := false

	if isThin && a.Thin != nil {
		var err error

		stillOpen, err = a.Thin.Kill(ctx, res.Spec.ResourceDefinitionName, vn)
		if err != nil {
			report := crdv1alpha1.ResourceSharedStatus{
				VolumeNumber: vn, ObservedEpoch: epoch, State: crdv1alpha1.ResourceSharedStateDeactivating,
				ReleasedEpoch: prev.ReleasedEpoch, ImageOpenEpoch: prev.ImageOpenEpoch,
			}

			reportErr := a.report(ctx, res, vn, &report, nil)

			return false, errors.Join(fmt.Errorf("kill the export of %s/%s: %w", sp.vgName, lvName, err), reportErr)
		}
	}

	err := a.lvm().LVKill(ctx, sp.vgName, sp.devs, lvName)
	if err == nil && stillOpen {
		report := crdv1alpha1.ResourceSharedStatus{
			VolumeNumber: vn, ObservedEpoch: epoch, State: crdv1alpha1.ResourceSharedStateDeactivating,
			ReleasedEpoch: prev.ReleasedEpoch,
		}

		return false, a.report(ctx, res, vn, &report, nil)
	}

	if err != nil {
		report := crdv1alpha1.ResourceSharedStatus{
			VolumeNumber: vn, ObservedEpoch: epoch, State: crdv1alpha1.ResourceSharedStateDeactivating,
			ReleasedEpoch: prev.ReleasedEpoch,
		}

		reportErr := a.report(ctx, res, vn, &report, nil)

		return false, errors.Join(fmt.Errorf("kill %s/%s: %w", sp.vgName, lvName, err), reportErr)
	}

	return a.letGo(ctx, res, sp, vol, vn, epoch)
}

func inactive(epoch, releasedEpoch int64) *crdv1alpha1.ResourceSharedStatus {
	return &crdv1alpha1.ResourceSharedStatus{
		ObservedEpoch: epoch, State: crdv1alpha1.ResourceSharedStateInactive, ReleasedEpoch: releasedEpoch,
	}
}

// report writes the volume's report, its device (nil: none) and inUse,
// when they changed. A successful return is the acknowledgement 6.1 waits
// for.
func (a *Attacher) report(ctx context.Context, res *crdv1alpha1.Resource, vn int32, report *crdv1alpha1.ResourceSharedStatus,
	device *crdv1alpha1.ResourceVolumeStatus,
) error {
	shared := *report
	shared.VolumeNumber = vn
	// The image's allocation outlives the attachment: a later writer
	// seeds its growth loop from it. It is the allocation of one top
	// (S21): a report that names none keeps the top of the last one,
	// and one of another top starts from its own.
	prev := sharedOf(res, vn)
	if shared.TopID == "" {
		shared.TopID = prev.TopID
	}

	if shared.TopID == prev.TopID {
		shared.AllocatedKib = max(shared.AllocatedKib, prev.AllocatedKib)
	}

	next := res.DeepCopy()

	idx := slices.IndexFunc(next.Status.Shared, func(s crdv1alpha1.ResourceSharedStatus) bool { return s.VolumeNumber == vn })
	if idx < 0 {
		next.Status.Shared = append(next.Status.Shared, shared)
	} else {
		next.Status.Shared[idx] = shared
	}

	next.Status.Volumes = slices.DeleteFunc(next.Status.Volumes, func(v crdv1alpha1.ResourceVolumeStatus) bool {
		return v.VolumeNumber == vn
	})
	if device != nil {
		next.Status.Volumes = append(next.Status.Volumes, *device)
		slices.SortFunc(next.Status.Volumes, func(x, y crdv1alpha1.ResourceVolumeStatus) int {
			return int(x.VolumeNumber - y.VolumeNumber)
		})
	}

	if equality.Semantic.DeepEqual(next.Status, res.Status) {
		return nil
	}

	err := a.Client.Status().Update(ctx, next)
	if err != nil {
		return fmt.Errorf("report volume %d of %s: %w", vn, res.Name, err)
	}

	*res = *next

	return nil
}

// spaceOf finds the shared space of the replica's pool on this node.
func (a *Attacher) spaceOf(ctx context.Context, res *crdv1alpha1.Resource) (space, error) {
	pool, err := a.poolOf(ctx, res)
	if err != nil {
		return space{}, err
	}

	var sp crdv1alpha1.SharedSpace

	err = a.Client.Get(ctx, client.ObjectKey{Name: pool.Spec.SharedSpaceID}, &sp)
	if err != nil {
		return space{}, fmt.Errorf("get shared space %s: %w", pool.Spec.SharedSpaceID, err)
	}

	devs, err := a.Devices.Resolve(ctx, sp.Status.PVUUIDs)
	if err != nil {
		return space{}, fmt.Errorf("resolve the PVs of %s: %w", sp.Name, err)
	}

	return space{
		shared: &sp, vgName: sp.Spec.VGName, vgUUID: sp.Status.VGUUID, devs: devs, extentKib: sp.Status.ExtentSizeKib,
	}, nil
}

// poolOf finds the replica's pool on this node, a pool of a shared space.
func (a *Attacher) poolOf(ctx context.Context, res *crdv1alpha1.Resource) (*crdv1alpha1.StoragePool, error) {
	var pools crdv1alpha1.StoragePoolList

	err := a.Client.List(ctx, &pools)
	if err != nil {
		return nil, fmt.Errorf("list storage pools: %w", err)
	}

	idx := slices.IndexFunc(pools.Items, func(p crdv1alpha1.StoragePool) bool {
		return naming.Same(p.Spec.NodeName, a.Node) && naming.Same(p.Spec.PoolName, res.Spec.StoragePool)
	})
	if idx < 0 || pools.Items[idx].Spec.SharedSpaceID == "" {
		return nil, fmt.Errorf("%w: %s on %s", ErrNotSharedPool, res.Spec.StoragePool, a.Node)
	}

	return &pools.Items[idx], nil
}

// consumerUUID is the dm UUID of vol's consumer device: the space's VG
// and the volume's identity, fixed for the volume's life so that a
// snapshot, which moves the image to a new top LV, leaves it as it was
// (docs/storage-pool-lost.md 4.2, docs/shared-lun-snapshots.md 5.2). The
// identity is the UUID of the volume's own LV for a volume created
// without a top, and the object's UID for one created with a top, whose
// first top is frozen at its first snapshot.
func consumerUUID(vgUUID string, vol *crdv1alpha1.SharedVolume) string {
	id := vol.Status.LVUUID
	if id == "" {
		id = string(vol.UID)
	}

	return supervisor.ConsumerUUID(vgUUID, id)
}

// volumeNumbers are the definition's volumes, read directly, and every
// volume the replica has reported on, so a volume whose definition went
// is still unmapped.
func (a *Attacher) volumeNumbers(ctx context.Context, res *crdv1alpha1.Resource) ([]int32, error) {
	var out []int32

	var rd crdv1alpha1.ResourceDefinition

	err := a.Reader.Get(ctx, client.ObjectKey{Name: naming.Key(res.Spec.ResourceDefinitionName)}, &rd)
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("get definition %s: %w", res.Spec.ResourceDefinitionName, err)
	}

	for i := range rd.Spec.VolumeDefinitions {
		out = append(out, rd.Spec.VolumeDefinitions[i].VolumeNumber)
	}

	for i := range res.Status.Shared {
		out = append(out, res.Status.Shared[i].VolumeNumber)
	}

	slices.Sort(out)

	return slices.Compact(out), nil
}

// volume reads a SharedVolume directly.
func (a *Attacher) volume(ctx context.Context, rdName string, vn int32) (*crdv1alpha1.SharedVolume, bool, error) {
	var vol crdv1alpha1.SharedVolume

	err := a.Reader.Get(ctx, client.ObjectKey{Name: store.SharedVolumeName(rdName, vn)}, &vol)
	if apierrors.IsNotFound(err) {
		return nil, false, nil
	}

	if err != nil {
		return nil, false, fmt.Errorf("read shared volume %s: %w", store.SharedVolumeName(rdName, vn), err)
	}

	return &vol, true, nil
}

// reports lists the definition's attachments directly. Node liveness is
// not needed for NobodyElse.
func (a *Attacher) reports(ctx context.Context, vol *crdv1alpha1.SharedVolume) (attach.Reports, error) {
	var list crdv1alpha1.ResourceList

	err := a.Reader.List(ctx, &list)
	if err != nil {
		return nil, fmt.Errorf("list resources: %w", err)
	}

	out := attach.Reports{}

	for i := range list.Items {
		res := &list.Items[i]
		if !naming.Same(res.Spec.ResourceDefinitionName, vol.Spec.ResourceDefinition) {
			continue
		}

		report := attach.Report{
			Node: res.Spec.NodeName, Present: true, NodeExists: true, Online: true,
			Deleting: !res.DeletionTimestamp.IsZero(), InUse: res.Status.InUse,
		}

		for j := range res.Status.Shared {
			if res.Status.Shared[j].VolumeNumber == vol.Spec.VolumeNumber {
				report.Shared = &res.Status.Shared[j]
			}
		}

		out[res.Spec.NodeName] = report
	}

	return out, nil
}

func sharedOf(res *crdv1alpha1.Resource, vn int32) crdv1alpha1.ResourceSharedStatus {
	for i := range res.Status.Shared {
		if res.Status.Shared[i].VolumeNumber == vn {
			return res.Status.Shared[i]
		}
	}

	return crdv1alpha1.ResourceSharedStatus{VolumeNumber: vn}
}
