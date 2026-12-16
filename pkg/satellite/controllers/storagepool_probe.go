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
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/drbd"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/satellite"
)

// ProbeWait bounds one probe of a pool's backing. The REST handler of
// `sp lost` waits 30 s for the answers (docs/storage-pool-lost.md 4.4);
// a probe that has not finished by then answers unknown, which refuses.
const ProbeWait = 25 * time.Second

// KernelStatusReader reads every DRBD resource the kernel holds.
type KernelStatusReader interface {
	KernelStatus(ctx context.Context) ([]drbd.KernelResource, error)
}

// FreshScanner reads the PV label of every candidate device now, with
// the devices whose read did not return (vg.SysfsDevices.ScanFresh).
type FreshScanner interface {
	ScanFresh(ctx context.Context) (map[string][]string, []string, error)
}

// answerProbe answers a probe request on the pool, when one is pending:
// it looks at the backing afresh and writes status.probe with the
// request's token (docs/storage-pool-lost.md 4.4). Reports whether it
// wrote the status.
func (r *StoragePoolReconciler) answerProbe(ctx context.Context, pool *blockstoriov1alpha1.StoragePool) bool {
	token := pool.Annotations[blockstoriov1alpha1.AnnotationProbeRequested]
	if token == "" || pool.Status.Probe != nil && pool.Status.Probe.Token == token {
		return false
	}

	key, what := pool.Name, "the pool"
	if apiv1.IsSharedPoolKind(pool.Spec.ProviderKind) {
		// Every pool of a space on this node reads the same LUN: one
		// probe of it that hangs answers the others at once, instead
		// of each waiting its own bound in turn on the pool worker.
		key = "shared space " + pool.Spec.SharedSpaceID
		what = key
	}

	probe := r.probes.run(ctx, key, what, r.probeWait(), func(ctx context.Context) blockstoriov1alpha1.PoolProbe {
		if apiv1.IsSharedPoolKind(pool.Spec.ProviderKind) {
			return r.probeShared(ctx, pool)
		}

		return r.probeLocal(ctx, pool)
	})

	probe.Token = token
	probe.ObservedAt = metav1.Now()
	pool.Status.Probe = &probe

	err := r.Status().Update(ctx, pool)
	if err != nil {
		log.FromContext(ctx).Info("Status.Update for a probe", "storagepool", pool.Name, "err", err)

		return false
	}

	return true
}

func (r *StoragePoolReconciler) probeWait() time.Duration {
	if r.Config.ProbeWait > 0 {
		return r.Config.ProbeWait
	}

	return ProbeWait
}

// probeRuns bounds the probes of the node's pools. A probe runs on its
// own and is waited for at most its bound: a command that does not
// return even once killed, a `vgs` in uninterruptible sleep on a LUN
// that stopped answering, then holds neither the pool worker nor the
// pool checks behind it, and the probe answers unknown, which refuses
// the call. While it has not returned, no second probe of its key (a
// pool, or a shared space) is started and a new request is answered
// unknown at once: the late answer of the first would be a report taken
// before the request. The zero value is ready to use.
type probeRuns struct {
	mu       sync.Mutex
	inflight map[string]time.Time
}

func (p *probeRuns) run(ctx context.Context, key, what string, wait time.Duration,
	probe func(context.Context) blockstoriov1alpha1.PoolProbe,
) blockstoriov1alpha1.PoolProbe {
	p.mu.Lock()

	if since, busy := p.inflight[key]; busy {
		p.mu.Unlock()

		return blockstoriov1alpha1.PoolProbe{
			Unknown: blockstoriov1alpha1.ProbeHangs + "a probe of " + what + " started at " +
				since.UTC().Format(time.RFC3339) + " has not returned",
		}
	}

	if p.inflight == nil {
		p.inflight = map[string]time.Time{}
	}

	p.inflight[key] = time.Now()
	p.mu.Unlock()

	probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), wait)
	done := make(chan blockstoriov1alpha1.PoolProbe, 1)

	go func() {
		defer cancel()

		answer := probe(probeCtx)

		// Free the key before the answer is taken: the next request,
		// on this pool or another of its space, then probes afresh.
		p.mu.Lock()
		delete(p.inflight, key)
		p.mu.Unlock()

		done <- answer
	}()

	timer := time.NewTimer(wait)
	defer timer.Stop()

	select {
	case answer := <-done:
		return answer
	case <-timer.C:
	case <-ctx.Done():
	}

	return blockstoriov1alpha1.PoolProbe{
		Unknown: blockstoriov1alpha1.ProbeHangs + "the probe has not returned within " + wait.String() +
			" (a command on the backing hangs)",
	}
}

// probeLocal is the probe of a local pool: whether its backing answers,
// its device-mapper devices, zvols and loop devices, and the disk states
// of its DRBD volumes on this node.
func (r *StoragePoolReconciler) probeLocal(ctx context.Context, pool *blockstoriov1alpha1.StoragePool) blockstoriov1alpha1.PoolProbe {
	backing := satellite.ProbeLocalBacking(ctx, pool.Spec.ProviderKind, pool.Spec.Props, r.Config.Exec, r.probeHost())

	attached, err := r.attachedVolumes(ctx, pool)
	if err != nil && backing.Unknown == "" {
		backing.Unknown = err.Error()
	}

	return blockstoriov1alpha1.PoolProbe{
		BackingPresent: backing.Present,
		Active:         append(backing.Active, attached...),
		Unknown:        backing.Unknown,
	}
}

// attachedVolumes names the DRBD volumes of the pool on this node whose
// disk state is neither Diskless nor Failed: a disk still attached is a
// disk still there.
func (r *StoragePoolReconciler) attachedVolumes(ctx context.Context, pool *blockstoriov1alpha1.StoragePool) ([]string, error) {
	var list blockstoriov1alpha1.ResourceList

	err := r.List(ctx, &list)
	if err != nil {
		return nil, errors.Wrap(err, "list resources")
	}

	ofPool := r.poolVolumes(list.Items, pool.Spec.PoolName)
	if len(ofPool) == 0 {
		return nil, nil
	}

	kernel, err := r.kernelStatus().KernelStatus(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "read the DRBD disk states")
	}

	var attached []string

	for i := range kernel {
		res := &kernel[i]

		vols, ok := ofPool[naming.Key(res.Name)]
		if !ok {
			continue
		}

		for _, dev := range res.Devices {
			if vols != nil && !slices.Contains(vols, dev.Volume) {
				continue
			}

			if dev.DiskState != string(drbd.DiskStateDiskless) && dev.DiskState != string(drbd.DiskStateFailed) {
				attached = append(attached, fmt.Sprintf("DRBD volume %s/%d is %s", res.Name, dev.Volume, dev.DiskState))
			}
		}
	}

	return attached, nil
}

// poolVolumes maps each resource of this node in the pool, by the
// naming.Key of its definition, to its volumes in the pool; nil volumes
// means every volume of a resource placed in it as a whole.
func (r *StoragePoolReconciler) poolVolumes(resources []blockstoriov1alpha1.Resource, poolName string) map[string][]int32 {
	ofPool := map[string][]int32{}

	for i := range resources {
		res := &resources[i]
		if !naming.Same(res.Spec.NodeName, r.Config.NodeName) {
			continue
		}

		name := naming.Key(res.Spec.ResourceDefinitionName)

		if naming.Same(res.Spec.StoragePool, poolName) {
			ofPool[name] = nil

			continue
		}

		for j := range res.Status.Volumes {
			if vol := &res.Status.Volumes[j]; naming.Same(vol.StoragePool, poolName) {
				ofPool[name] = append(ofPool[name], vol.VolumeNumber)
			}
		}
	}

	return ofPool
}

// probeShared is the probe of a shared pool: a fresh read of every
// candidate device's PV label, past every remembered device, for the
// space's recorded PVs, the space's volume group on them, and this
// node's device-mapper devices of the space (docs/storage-pool-lost.md
// 4.2, 4.4). A label read that does not return answers unknown.
func (r *StoragePoolReconciler) probeShared(ctx context.Context, pool *blockstoriov1alpha1.StoragePool) blockstoriov1alpha1.PoolProbe {
	var probe blockstoriov1alpha1.PoolProbe

	var space blockstoriov1alpha1.SharedSpace

	err := r.reader().Get(ctx, client.ObjectKey{Name: pool.Spec.SharedSpaceID}, &space)
	if err != nil {
		probe.Unknown = "read shared space " + pool.Spec.SharedSpaceID + ": " + err.Error()

		return probe
	}

	probe.Active, err = spaceDevices(ctx, r.probeHost(), space.Status.VGUUID)
	if err != nil {
		probe.Unknown = err.Error()
	}

	scanner, ok := r.Config.SharedDevices.(FreshScanner)
	if !ok {
		probe.Unknown = "the device resolver of this node cannot read PV labels afresh"

		return probe
	}

	found, stuck, err := scanner.ScanFresh(ctx)

	switch {
	case err != nil:
		probe.Unknown = err.Error()
	case len(stuck) > 0:
		probe.Unknown = blockstoriov1alpha1.ProbeHangs + fmt.Sprintf("the PV label read of %v did not return", stuck)
	default:
		r.readSpaceVG(ctx, &space, found, &probe)
	}

	return probe
}

// readSpaceVG fills probe from the space's volume group on the devices
// that carry its recorded PVs.
func (r *StoragePoolReconciler) readSpaceVG(ctx context.Context, space *blockstoriov1alpha1.SharedSpace, found map[string][]string, probe *blockstoriov1alpha1.PoolProbe) {
	var devs []string

	for _, uuid := range space.Status.PVUUIDs {
		devs = append(devs, found[uuid]...)
	}

	if len(devs) == 0 {
		return
	}

	info, err := r.Config.SharedLVM.ReadVG(ctx, space.Spec.VGName, devs)
	if err != nil {
		// A PV of the space is there and its VG does not read: that is
		// not a VG that is gone.
		probe.Unknown = fmt.Sprintf("a PV of shared space %s is on %v, and its volume group does not read: %v", space.Name, devs, err)

		return
	}

	probe.VGUUID = info.UUID
	probe.BackingPresent = sameUUID(info.UUID, space.Status.VGUUID)
}

// spaceDevices names this node's device-mapper devices of the space: an
// LV's device, whose dm UUID is LVM-<vguuid><lvuuid>, and a qcow2
// consumer's, BSQ-<vguuid>-<lvuuid>, both UUIDs without their dashes.
func spaceDevices(ctx context.Context, host satellite.HostView, vgUUID string) ([]string, error) {
	if vgUUID == "" {
		return nil, nil
	}

	devs, err := host.DMDevices(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "list device-mapper devices")
	}

	var active []string

	for _, dev := range devs {
		if SpaceOwnsDMUUID(dev.UUID, vgUUID) {
			active = append(active, "device-mapper device "+dev.Name)
		}
	}

	return active, nil
}

// SpaceOwnsDMUUID tells whether a device-mapper device with dm UUID
// dmUUID belongs to the space whose VG has UUID vgUUID: an LV's device
// or a qcow2 consumer's (docs/storage-pool-lost.md 4.2). LVM writes the
// UUIDs without their dashes; the comparison removes them first.
func SpaceOwnsDMUUID(dmUUID, vgUUID string) bool {
	vg := dashless(vgUUID)
	if vg == "" {
		return false
	}

	return strings.HasPrefix(dmUUID, "LVM-"+vg) || strings.HasPrefix(dmUUID, "BSQ-"+vg+"-")
}

func dashless(uuid string) string { return strings.ReplaceAll(uuid, "-", "") }

func sameUUID(a, b string) bool { return a != "" && dashless(a) == dashless(b) }

func (r *StoragePoolReconciler) probeHost() satellite.HostView {
	if r.Config.ProbeHost != nil {
		return r.Config.ProbeHost
	}

	return satellite.ExecHostView{Exec: r.Config.Exec, ZVolDir: ""}
}

func (r *StoragePoolReconciler) kernelStatus() KernelStatusReader {
	if r.Config.KernelStatus != nil {
		return r.Config.KernelStatus
	}

	return drbd.NewAdm(r.Config.Exec)
}

// reader is the direct reader when the satellite has one, so a probe
// reads the space as it is now.
func (r *StoragePoolReconciler) reader() client.Reader {
	if r.Config.APIReader != nil {
		return r.Config.APIReader
	}

	return r.Client
}
