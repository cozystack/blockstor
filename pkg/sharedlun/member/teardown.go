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

package member

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
)

// JanitorInterval is how often a satellite looks for the metadata copies
// of spaces that are gone (D61): a node that was offline while its space
// was removed finds its directory on its return.
const JanitorInterval = 5 * time.Minute

// errTermRunning: this node's coordinator term of the space has not
// returned yet; the teardown waits for its step-down and Lease release.
var errTermRunning = errors.New("this node's coordinator term of the space is still stepping down")

// removing lists the spaces being removed (D61) of which this node is a
// member and has not reported its part done: the controller found them
// without pools and volumes and set status.teardown.since.
func (r *Runner) removing(ctx context.Context) (map[string]bool, error) {
	var list crdv1alpha1.SharedSpaceList

	err := r.Client.List(ctx, &list)
	if err != nil {
		return nil, fmt.Errorf("list shared spaces: %w", err)
	}

	out := map[string]bool{}

	for i := range list.Items {
		space := &list.Items[i]
		if tearingDown(space) && r.owesTeardown(space) {
			out[space.Name] = true
		}
	}

	return out, nil
}

// tearingDown: the space is deleted and the controller started its
// teardown.
func tearingDown(space *crdv1alpha1.SharedSpace) bool {
	return !space.DeletionTimestamp.IsZero() && space.Status.Teardown.Since != nil
}

// owesTeardown: this node is a member of space and has not reported its
// teardown done.
func (r *Runner) owesTeardown(space *crdv1alpha1.SharedSpace) bool {
	if _, ok := attach.Member(space, r.Node); !ok {
		return false
	}

	i := slices.IndexFunc(space.Status.Teardown.Nodes, func(n crdv1alpha1.SharedSpaceTeardownNode) bool {
		return naming.Same(n.Node, r.Node)
	})

	return i < 0 || !space.Status.Teardown.Nodes[i].Done
}

// teardown is this node's part in the removal of a space (D61), on a
// direct read. In order: its candidacy for the coordinator stopped and its
// term returned, which steps down and releases the Lease in D30's order;
// no LVM command of the space alive on the host and coordinator.node no
// longer naming this node (ReleaseStale); nothing of the space's qcow2
// volumes left in the node's qsd pod; its keys gone from the LUN, the
// reservation released first; its metadata copies and pending note
// removed. A step that fails is reported as the reason and repeated on the
// next pass; once all ran, the node reports done, with what it could not
// remove.
func (r *Runner) teardown(ctx context.Context, spaceID string) {
	var space crdv1alpha1.SharedSpace

	err := r.reader().Get(ctx, client.ObjectKey{Name: spaceID}, &space)
	if err != nil || !tearingDown(&space) || !r.owesTeardown(&space) {
		return
	}

	member, _ := attach.Member(&space, r.Node)

	left, err := r.teardownSteps(ctx, &space, member)
	if err != nil {
		r.Log.Info("removal of the shared space: this node's part is not done yet", "space", spaceID, "err", err)
		r.reportTeardown(ctx, spaceID, false, "", err.Error())

		return
	}

	r.forget(spaceID)
	r.Log.Info("removal of the shared space: this node's part is done", "space", spaceID, "leftBehind", left)
	r.reportTeardown(ctx, spaceID, true, left, "")
}

func (r *Runner) teardownSteps(ctx context.Context, space *crdv1alpha1.SharedSpace,
	member crdv1alpha1.SharedSpaceMember,
) (string, error) {
	r.stopCandidate(space.Name)

	if r.termRunning(space.Name) {
		return "", errTermRunning
	}

	cfg := r.config(space.Name)

	err := coordinator.ReleaseStale(ctx, &cfg, r.Processes)
	if err != nil {
		return "", fmt.Errorf("release this node's coordinator state: %w", err)
	}

	// docs/storage-pool-lost.md 4.2: nothing goes to a lost space's LUN,
	// no reservation command and no stop of a qcow2 daemon, which flushes
	// its image; what the node still has of it is its leftovers, which
	// the controller waits for.
	var left string

	if space.Spec.Lost == nil {
		err = r.clearThin(ctx, space)
		if err != nil {
			return "", err
		}

		left, err = r.unregisterAll(ctx, space, member)
		if err != nil {
			return "", err
		}
	}

	err = os.RemoveAll(r.recordDir(space.Name))
	if err != nil {
		return "", fmt.Errorf("remove the metadata copies: %w", err)
	}

	return left, nil
}

// ThinSpace is the node's qsd pod as the removal of a space sees it
// (pkg/sharedlun/thin.Exporter.ClearSpace): what it keeps of the
// volumes of a volume group, their permits and recorded daemons.
type ThinSpace interface {
	ClearSpace(ctx context.Context, vgName string, live map[string]bool) error
}

// clearThin removes what the node's qsd pod keeps of the space: the
// permits and recorded daemons of its qcow2 volumes, which a satellite
// that was away when a volume went may have left, and with them their
// growth loops. live, the daemon names of the volumes that exist, is read
// past the cache after the pod's state: a volume is recorded only after
// its SharedVolume exists.
func (r *Runner) clearThin(ctx context.Context, space *crdv1alpha1.SharedSpace) error {
	if r.ThinState == nil {
		return nil
	}

	var vols crdv1alpha1.SharedVolumeList

	err := r.reader().List(ctx, &vols)
	if err != nil {
		return fmt.Errorf("list shared volumes: %w", err)
	}

	live := make(map[string]bool, len(vols.Items))
	for i := range vols.Items {
		live[naming.Key(thin.VDUSEName(vols.Items[i].Spec.ResourceDefinition, vols.Items[i].Spec.VolumeNumber))] = true
	}

	err = r.ThinState.ClearSpace(ctx, space.Spec.VGName, live)
	if err != nil {
		return fmt.Errorf("clear the qsd pod's volumes of the space: %w", err)
	}

	return nil
}

// stopCandidate cancels this node's candidacy for spaceID, if it runs.
func (r *Runner) stopCandidate(spaceID string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if cancel, ok := r.running[spaceID]; ok {
		cancel()
		delete(r.running, spaceID)
	}
}

// termRunning reports whether this node's candidate of spaceID, once
// started, has not returned yet.
func (r *Runner) termRunning(spaceID string) bool {
	r.mu.Lock()
	done, ok := r.terms[spaceID]
	r.mu.Unlock()

	if !ok {
		return false
	}

	select {
	case <-done:
		return false
	default:
		return true
	}
}

// unregisterAll removes this node's keys from the LUN of space: the
// reservation released first, under a key this node's nexus holds, then
// every other key of this node's prefix preempted from that nexus, then
// the held key unregistered on every live path (a register to zero). A
// fenced member sends nothing (D44): its keys were preempted, or are the
// coordinator's to preempt, and it may not act on the LUN. It answers
// what is left: keys of the prefix held by nexuses the node no longer
// uses, which it cannot remove, and a reservation it could not release.
func (r *Runner) unregisterAll(ctx context.Context, space *crdv1alpha1.SharedSpace,
	member crdv1alpha1.SharedSpaceMember,
) (string, error) {
	if r.Reservations == nil || member.Fenced || len(space.Status.PVUUIDs) != 1 {
		return "", nil
	}

	devs, err := r.Devices.Resolve(ctx, space.Status.PVUUIDs)
	if err != nil || len(devs) != 1 {
		return "", fmt.Errorf("resolve the PV of %s: %w", space.Name, err)
	}

	dev, err := r.Reservations.Open(devs[0])
	if errors.Is(err, reservation.ErrDeviceMapper) {
		return "this node's device takes no reservation commands (" + reservation.DeviceReason(err) +
			"); keys of this node, if any, were not looked at", nil
	}

	if err != nil {
		return "", fmt.Errorf("open %s: %w", devs[0], err)
	}

	defer func() { _ = dev.Close() }()

	keys, err := dev.ReadKeys()
	if errors.Is(err, reservation.ErrNotSupported) {
		return "", nil
	}

	if err != nil {
		return "", fmt.Errorf("read keys: %w", err)
	}

	own := r.ownKeys(keys)
	if len(own) == 0 {
		return r.leftOn(dev, nil)
	}

	held, err := heldKey(dev, own)
	if err != nil {
		return "", err
	}

	if held != 0 {
		err = r.removeHeld(dev, held, own)
		if err != nil {
			return "", err
		}
	}

	return r.leftOn(dev, &held)
}

// ownKeys are the keys of this node's prefix among keys, the newest epoch
// first.
func (r *Runner) ownKeys(keys []uint64) []uint64 {
	hash := r.hash()(r.Node)

	var own []uint64

	for _, k := range keys {
		if reservation.Ours(k) && reservation.KeyHash(k) == hash {
			own = append(own, k)
		}
	}

	sort.Slice(own, func(i, j int) bool { return reservation.KeyEpoch(own[i]) > reservation.KeyEpoch(own[j]) })

	return slices.Compact(own)
}

// heldKey is the key of own that this node's nexus holds, by a register
// of the key over itself (on a multipath map, held by any live path); zero
// when it holds none of them.
func heldKey(dev reservation.Device, own []uint64) (uint64, error) {
	for _, key := range own {
		err := dev.Register(key, key)

		switch {
		case err == nil || errors.Is(err, reservation.ErrPartial):
			return key, nil
		case errors.Is(err, reservation.ErrConflict):
			continue
		default:
			return 0, fmt.Errorf("check key %s: %w", reservation.FormatKey(key), err)
		}
	}

	return 0, nil
}

// removeHeld releases the reservation, preempts the node's other keys and
// unregisters held, every step from the nexus that holds it. No volume of
// the space exists any more, so nothing of this node writes the LUN.
func (r *Runner) removeHeld(dev reservation.Device, held uint64, own []uint64) error {
	rsv, err := dev.ReadReservation()
	if err != nil {
		return fmt.Errorf("read the reservation: %w", err)
	}

	if rsv.Held {
		err = dev.Release(held)
		if err != nil && !errors.Is(err, reservation.ErrConflict) {
			return fmt.Errorf("release the reservation under %s: %w", reservation.FormatKey(held), err)
		}

		r.Log.Info("released the shared space's reservation for its removal", "node", r.Node,
			"key", reservation.FormatKey(held), "err", err)
	}

	for _, key := range own {
		if key == held {
			continue
		}

		err = dev.PreemptAbort(held, key)
		if err != nil && !errors.Is(err, reservation.ErrConflict) {
			return fmt.Errorf("preempt this node's key %s: %w", reservation.FormatKey(key), err)
		}
	}

	err = dev.Register(held, 0)
	if err != nil && !errors.Is(err, reservation.ErrConflict) {
		return fmt.Errorf("unregister %s: %w", reservation.FormatKey(held), err)
	}

	r.Log.Info("unregistered this node's key for the removal of its shared space", "node", r.Node,
		"key", reservation.FormatKey(held))

	return nil
}

// leftOn reads what this node leaves on the LUN after its removal: keys
// of its prefix, and the reservation when no key of this node's nexus
// could release it (held is nil or zero).
func (r *Runner) leftOn(dev reservation.Device, held *uint64) (string, error) {
	keys, err := dev.ReadKeys()
	if err != nil {
		return "", fmt.Errorf("read keys after the removal: %w", err)
	}

	var parts []string

	if own := r.ownKeys(keys); len(own) > 0 {
		names := make([]string, 0, len(own))
		for _, k := range own {
			names = append(names, reservation.FormatKey(k))
		}

		parts = append(parts, "keys "+strings.Join(names, ", ")+" of this node are held by nexuses it no longer uses")
	}

	if held == nil || *held == 0 {
		rsv, err := dev.ReadReservation()
		if err != nil {
			return "", fmt.Errorf("read the reservation after the removal: %w", err)
		}

		if rsv.Held {
			parts = append(parts, "the reservation is held and this node holds no key to release it")
		}
	}

	return strings.Join(parts, "; "), nil
}

// recordDir is this node's directory of the space's metadata copies.
func (r *Runner) recordDir(spaceID string) string {
	root := r.BackupDir
	if root == "" {
		root = coordinator.DefaultBackupDir
	}

	return filepath.Join(root, spaceID)
}

// forget drops what the runner keeps per space.
func (r *Runner) forget(spaceID string) {
	r.devMu.Lock()
	delete(r.devices, spaceID)
	r.devMu.Unlock()

	r.checkMu.Lock()
	delete(r.checkStreak, spaceID)
	delete(r.registerWait, spaceID)
	r.checkMu.Unlock()
}

// reportTeardown writes this node's entry in status.teardown.nodes.
func (r *Runner) reportTeardown(ctx context.Context, spaceID string, done bool, left, reason string) {
	next := crdv1alpha1.SharedSpaceTeardownNode{Node: r.Node, Done: done, LeftBehind: clip(left), Reason: clip(reason)}

	err := r.updateSpace(ctx, spaceID, func(s *crdv1alpha1.SharedSpaceStatus) {
		nodes := s.Teardown.Nodes

		i := slices.IndexFunc(nodes, func(n crdv1alpha1.SharedSpaceTeardownNode) bool { return naming.Same(n.Node, r.Node) })
		if i >= 0 {
			next.Node = nodes[i].Node
			nodes[i] = next

			return
		}

		nodes = append(nodes, next)
		sort.Slice(nodes, func(a, b int) bool { return nodes[a].Node < nodes[b].Node })
		s.Teardown.Nodes = nodes
	})
	if err != nil && !apierrors.IsNotFound(err) {
		r.Log.Info("report the removal of the shared space", "space", spaceID, "err", err)
	}
}

// clipAt is the length of the CRD's text fields.
const clipAt = 1024

func clip(s string) string {
	if len(s) <= clipAt {
		return s
	}

	return s[:clipAt-3] + "..."
}

// janitor removes the metadata copies of spaces that are gone, at most
// every JanitorInterval: a node that was offline while its space was
// removed (D61) still has them. It removes only a directory it can tell
// is blockstor's record of a space (ownRecords), and only when a direct
// read finds no space of its name: the copies of a live space are the
// source of a restore (5.2), and a cache that has not synced lists none.
// Anything else under the root, such as an operator's renamed copy, is
// left alone and logged once. The directories of the spaces in keep get
// the marker, so that those written before it are told apart later.
func (r *Runner) janitor(ctx context.Context, keep map[string]bool) {
	now := r.clock()

	r.mu.Lock()

	due := now.Sub(r.janitorRan) >= JanitorInterval
	if due {
		r.janitorRan = now
	}
	r.mu.Unlock()

	if !due {
		return
	}

	root := r.BackupDir
	if root == "" {
		root = coordinator.DefaultBackupDir
	}

	entries, err := os.ReadDir(root)
	if err != nil {
		return
	}

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}

		dir := filepath.Join(root, entry.Name())

		if keep[entry.Name()] {
			r.markLive(dir, entry.Name())

			continue
		}

		why := ownRecords(dir, entry.Name())
		if why != "" {
			r.leaveAlone(entry.Name(), why)

			continue
		}

		var space crdv1alpha1.SharedSpace

		err = r.reader().Get(ctx, client.ObjectKey{Name: entry.Name()}, &space)
		if !apierrors.IsNotFound(err) {
			continue
		}

		err = os.RemoveAll(dir)
		if err != nil {
			r.Log.Info("remove the metadata copies of a removed shared space", "space", entry.Name(), "err", err)

			continue
		}

		r.Log.Info("removed the metadata copies of a shared space that is gone", "space", entry.Name())
	}
}

// ownRecords answers why dir, under the backup root, is not blockstor's
// record of the space name, or "" when it is. A directory with the marker
// is when the marker names name; one written before the marker existed
// is when name is a space id with no dot (a DNS-1123 label, which an
// operator's name.old or name.bak is not). Either way it holds only the
// files the coordinator writes, and at least one.
func ownRecords(dir, name string) string {
	id, marked := coordinator.RecordDirID(dir)

	switch {
	case marked && id != name:
		return "its marker names the shared space " + id
	case !marked && len(validation.IsDNS1123Label(name)) > 0:
		return "it has no marker and its name is not a shared space id blockstor writes"
	}

	n, err := coordinator.OnlyRecords(dir)
	if err != nil {
		return err.Error()
	}

	if n == 0 {
		return "it is empty"
	}

	return ""
}

// markLive writes the marker into the directory of a space this node
// serves, when it lacks one.
func (r *Runner) markLive(dir, spaceID string) {
	if _, ok := coordinator.RecordDirID(dir); ok {
		return
	}

	err := coordinator.MarkRecordDir(dir, spaceID)
	if err != nil {
		r.Log.Info("mark the metadata copies of the shared space", "space", spaceID, "err", err)
	}
}

// leaveAlone logs, once per name, a directory under the backup root the
// janitor does not remove.
func (r *Runner) leaveAlone(name, why string) {
	r.mu.Lock()

	if r.janitorLeft == nil {
		r.janitorLeft = map[string]bool{}
	}

	logged := r.janitorLeft[name]
	r.janitorLeft[name] = true
	r.mu.Unlock()

	if !logged {
		r.Log.Info("a directory under the metadata copy root is not blockstor's record of a shared space; "+
			"it is left alone", "dir", name, "why", why)
	}
}
