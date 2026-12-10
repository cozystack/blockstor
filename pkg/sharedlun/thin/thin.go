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

// Package thin is the satellite's side of a qcow2 volume's data path on
// the node that has its image (docs/shared-lun-qcow2.md 5.3, 8.2-8.4).
// The blockstor-qsd pod of the node owns the daemon, the consumer's
// device and the growth loop; this package writes the permit that lets
// it open the image and drives it over its socket. The order of the
// steps against the volume's lock and the LV's activation is the
// attacher's.
package thin

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/qsd/client"
	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/hostdev"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// Poll is how often an attached qcow2 volume is looked at: the growth
// request and the allocation reach the API through this poll (5.3).
const Poll = time.Second

const devPrefix = hostdev.DMPrefix

// DMName is the consumer device of a volume, bs-<definition>_<number>.
func DMName(rdName string, vn int32) string { return devPrefix + vg.LVName(rdName, vn) }

// DevicePath is the path the consumer opens.
func DevicePath(rdName string, vn int32) string { return supervisor.MapperDir + DMName(rdName, vn) }

// VDUSEName is the name of the volume's daemon, VDUSE device and permit.
// It is the same for every spelling of the definition's name: a
// Resource keeps the spelling its client sent, which need not be the
// SharedVolume's (review r5 MINOR 5).
func VDUSEName(rdName string, vn int32) string {
	return daemon.VDUSEName(daemon.DefaultPrefix, vg.LVName(naming.Key(rdName), vn))
}

// QSD is the blockstor-qsd pod of this node (pkg/qsd/client).
type QSD interface {
	Put(ctx context.Context, spec *supervisor.VolumeSpec) (string, error)
	Standby(ctx context.Context, spec *supervisor.VolumeSpec) (string, error)
	Stop(ctx context.Context, name string) error
	Kill(ctx context.Context, name string) error
	Refuse(ctx context.Context, name string) error
	List(ctx context.Context) ([]supervisor.Status, error)
	Allocation(ctx context.Context, path string) (int64, error)
}

// Permits are the permit files of the pod's state directory
// (pkg/qsd/permit).
type Permits interface {
	Grant(name string) error
	Revoke(name string) error
	List() ([]string, error)
}

// Volume is one qcow2 volume on the node that has its image.
type Volume struct {
	Definition string
	Number     int32
	// Image is the LV's path.
	Image string
	// VirtualBytes is the size the consumer sees (spec.virtualSizeKib).
	VirtualBytes int64
	// Policy is the growth policy, cap included.
	Policy supervisor.Policy
	// Allocated is the allocation last reported, in bytes: the seed of
	// the growth loop after a reboot.
	Allocated int64
	// Backing is the image's frozen layers, bottom to top
	// (docs/shared-lun-snapshots.md S3).
	Backing []daemon.Layer
	// DMUUID is the consumer device's dm UUID, naming the LV it serves
	// (supervisor.ConsumerUUID).
	DMUUID string
	// Cut puts the switch to Image into a cut of a group snapshot
	// (docs/shared-lun-snapshots.md S24); nil switches alone.
	Cut *supervisor.CutSpec
	// Merge is the merge the daemon runs (8.2); nil runs none.
	Merge *supervisor.MergeSpec
	// MergeAllocated is the allocation of a commit's base last
	// reported, in bytes: the seed of its growth loop.
	MergeAllocated int64
	// Generations are the writeGeneration of the chain's frozen layers,
	// by layer id (S25).
	Generations map[string]int64
}

// Device is the state of a volume's consumer device on this node.
type Device struct {
	Exists bool
	Open   bool
	// Killed: the daemon was killed and the pod tears the volume down
	// behind a drain daemon, which fails every request and holds the
	// device until its consumer closes it (8.4).
	Killed bool
}

// Usage is what the growth loop reports of a volume, in bytes.
type Usage struct {
	// Requested is the LV size the image needs; zero when it asks for
	// nothing.
	Requested int64
	// Allocated is how far into the LV the image has written.
	Allocated int64
	// Blocked says why no daemon runs although one is asked for.
	Blocked string
	// Standby: the node has the consumer's device without the image.
	Standby bool
	// Serving: the image daemon runs under the permit behind the
	// consumer's device, which exists, and nothing blocks the volume or
	// holds a call on its device. Only then does a write to the device
	// reach the image. Which image it reaches is Graph's to say: Serving
	// does not confirm that the daemon runs the recorded graph.
	Serving bool
	// Waiting: requests wait on the standby device for the image (9.2).
	Waiting bool
	// WaitingSince is when they started to wait; zero while none do.
	WaitingSince time.Time
	// Holder is what the holders of the consumer's device hold on it
	// by QEMU's image locks (QN8); empty when the pod does not say.
	Holder crdv1alpha1.ResourceSharedHolder
	// Graph is the image daemon's graph against the record
	// (docs/shared-lun-snapshots.md S23); nil when the pod does not say,
	// as a pod older than online snapshots.
	Graph *supervisor.Graph
	// Cut is how the cut of the volume's switch stands (S24); nil when
	// it has none, or the pod does not say.
	Cut *supervisor.CutStatus
	// Merge is the daemon's merge job (8.2); nil without one.
	Merge *supervisor.MergeStatus
	// Layers is the growth of the frozen layers the daemon writes: a
	// commit's base.
	Layers []supervisor.LayerGrowth
}

// Exporter drives this node's qcow2 volumes.
type Exporter struct {
	QSD     QSD
	Permits Permits
}

// Attach writes the volume's permit and asks the pod to serve it, or to
// grow it to a larger virtual size; it returns the consumer's device.
// The node holds the volume's lock and the LV is active (8.2).
func (e *Exporter) Attach(ctx context.Context, vol *Volume) (string, error) {
	name := VDUSEName(vol.Definition, vol.Number)

	err := e.Permits.Grant(name)
	if err != nil {
		return "", fmt.Errorf("grant the permit of %s: %w", vol.Image, err)
	}

	path, err := e.QSD.Put(ctx, spec(vol))
	if err != nil {
		return "", fmt.Errorf("serve %s: %w", vol.Image, err)
	}

	return path, nil
}

// Allocation is how many bytes of a frozen layer's virtual range the
// layer allocates, data and zero clusters alike, read by the pod
// (docs/shared-lun-snapshots.md 8.2, before the job).
func (e *Exporter) Allocation(ctx context.Context, image string) (int64, error) {
	n, err := e.QSD.Allocation(ctx, image)
	if err != nil {
		return 0, fmt.Errorf("read the allocation of %s: %w", image, err)
	}

	return n, nil
}

// Standby gives the node the consumer's device without the image
// (docs/shared-lun-qcow2.md 9.2): the permit goes first, then the pod
// keeps or creates the device and closes the image if it had it open.
// It returns once no daemon of the pod has the image open; the caller
// deactivates the LV after it.
func (e *Exporter) Standby(ctx context.Context, vol *Volume) (string, error) {
	name := VDUSEName(vol.Definition, vol.Number)

	err := e.Permits.Revoke(name)
	if err != nil {
		return "", fmt.Errorf("revoke the permit of %s: %w", name, err)
	}

	path, err := e.QSD.Standby(ctx, spec(vol))
	if err != nil {
		return "", fmt.Errorf("stand by %s: %w", vol.Image, err)
	}

	return path, nil
}

func spec(vol *Volume) *supervisor.VolumeSpec {
	return &supervisor.VolumeSpec{
		Spec: daemon.Spec{
			Name: VDUSEName(vol.Definition, vol.Number), Image: vol.Image, Driver: daemon.DriverHostDevice,
			Size: vol.VirtualBytes, Backing: vol.Backing,
		},
		DMName:    DMName(vol.Definition, vol.Number),
		DMUUID:    vol.DMUUID,
		Policy:    vol.Policy,
		Allocated: vol.Allocated,
		Cut:       vol.Cut,
		Merge:     vol.Merge,

		MergeAllocated: vol.MergeAllocated, Generations: vol.Generations,
	}
}

// Observe reads the volume's growth state from the pod.
func (e *Exporter) Observe(ctx context.Context, rdName string, vn int32) (Usage, error) {
	st, found, err := e.status(ctx, rdName, vn)
	if err != nil || !found {
		return Usage{}, err
	}

	usage := Usage{
		Allocated: st.Highest, Blocked: st.Blocked, Standby: st.Kind == supervisor.KindStandby, Waiting: st.Waiting,
		Serving: st.Kind == supervisor.KindImage && st.Running && st.Permit && st.DevicePath != "" &&
			st.Blocked == "" && st.Stuck == "",
	}
	if st.Requested > st.LVSize {
		usage.Requested = st.Requested
	}

	if st.WaitingSince != nil {
		usage.WaitingSince = *st.WaitingSince
	}

	usage.Holder = crdv1alpha1.ResourceSharedHolder(st.Holder)
	usage.Graph, usage.Cut = st.Graph, st.Cut
	usage.Merge, usage.Layers = st.Merge, st.Layers

	return usage, nil
}

// ErrNotRefused: the pod kept the device armed, because a holder has
// QEMU's write lock on it when the refuse ran.
var ErrNotRefused = errors.New("thin: the device is held with QEMU's write lock and stays armed")

// Refuse turns the volume's armed standby device back to refusing: what
// waits on it fails (9.2). The bound on a request that waits without a
// holder that may write.
func (e *Exporter) Refuse(ctx context.Context, rdName string, vn int32) error {
	name := VDUSEName(rdName, vn)

	err := e.QSD.Refuse(ctx, name)

	var answer *client.Error
	if errors.As(err, &answer) && answer.Status == http.StatusConflict {
		return fmt.Errorf("%w: %s: %s", ErrNotRefused, name, answer.Message)
	}

	if err != nil {
		return fmt.Errorf("refuse on %s: %w", name, err)
	}

	return nil
}

// Device reports whether the consumer device exists and is open.
func (e *Exporter) Device(ctx context.Context, rdName string, vn int32) (Device, error) {
	st, found, err := e.status(ctx, rdName, vn)
	if err != nil || !found || st.DevicePath == "" {
		return Device{}, err
	}

	return Device{Exists: true, Open: st.OpenCount > 0, Killed: st.Kind == supervisor.KindTeardown}, nil
}

// Detach is the orderly close of 8.3: the permit goes, then the pod
// removes the device, flushes and closes the image. The caller checked
// the device is not open and deactivates the LV afterwards.
func (e *Exporter) Detach(ctx context.Context, rdName string, vn int32) error {
	name := VDUSEName(rdName, vn)

	err := e.Permits.Revoke(name)
	if err != nil {
		return fmt.Errorf("revoke the permit of %s: %w", name, err)
	}

	err = e.QSD.Stop(ctx, name)
	if err != nil {
		return fmt.Errorf("stop %s: %w", name, err)
	}

	return nil
}

// Kill takes the image away at once (8.4): the permit goes, the daemon
// is killed without a flush, and the consumer's device fails every
// request until it is closed. It reports whether the device is still
// open; no daemon has the image open either way.
func (e *Exporter) Kill(ctx context.Context, rdName string, vn int32) (bool, error) {
	name := VDUSEName(rdName, vn)

	err := e.Permits.Revoke(name)
	if err != nil {
		return true, fmt.Errorf("revoke the permit of %s: %w", name, err)
	}

	err = e.QSD.Kill(ctx, name)
	if err != nil {
		return true, fmt.Errorf("kill %s: %w", name, err)
	}

	st, found, err := e.status(ctx, rdName, vn)
	if err != nil {
		return true, err
	}

	return found && st.OpenCount > 0, nil
}

// Purge takes away a volume of a lost space (docs/storage-pool-lost.md
// 4.2) as Kill does, and reports whether the pod still has its record.
// The pod drops the record last, once the consumer's and the VDUSE
// devices are gone, so no later pod revives the volume.
func (e *Exporter) Purge(ctx context.Context, rdName string, vn int32) (bool, error) {
	_, err := e.Kill(ctx, rdName, vn)
	if err != nil {
		return true, err
	}

	_, found, err := e.status(ctx, rdName, vn)
	if err != nil {
		return true, err
	}

	return found, nil
}

// Records is what the pod keeps records of.
type Records struct {
	// Volumes names the volumes: their daemons and VDUSE devices.
	Volumes []string
	// Layers is the images of the frozen layers the recorded graphs
	// open (docs/shared-lun-snapshots.md C4, C5): what a revive opens,
	// whether a daemon runs or not.
	Layers map[string]bool
	// ByVolume is Layers by the volume whose graph records them, keyed
	// by naming.Key of its name in Volumes; Of reads it.
	ByVolume map[string]map[string]bool
}

// Of is the images of the frozen layers the recorded graph of the
// volume called name opens.
func (r Records) Of(name string) map[string]bool {
	return r.ByVolume[naming.Key(name)]
}

// Records reads what the pod keeps records of.
func (e *Exporter) Records(ctx context.Context) (Records, error) {
	list, err := e.QSD.List(ctx)
	if err != nil {
		return Records{}, fmt.Errorf("list the volumes of the qsd pod: %w", err)
	}

	out := Records{
		Volumes: make([]string, 0, len(list)), Layers: map[string]bool{},
		ByVolume: make(map[string]map[string]bool, len(list)),
	}

	for i := range list {
		out.Volumes = append(out.Volumes, list[i].Name)
		own := make(map[string]bool, len(list[i].Recorded))

		for _, image := range list[i].Recorded {
			out.Layers[image] = true
			own[image] = true
		}

		out.ByVolume[naming.Key(list[i].Name)] = own
	}

	return out, nil
}

// ErrStillOpen: a consumer still has the device of a volume of a removed
// space open; its image was taken away and the pod removes the rest once
// the device is closed.
var ErrStillOpen = errors.New("thin: the consumer's device is still open")

// ClearSpace removes what this node's qsd pod keeps of a shared space
// being removed (docs/shared-lun.md 4.6, D61), whose volume group is
// vgName: every volume the pod has recorded on an LV of it loses its
// permit and is stopped, which drops it from the recorded set and ends
// its growth loop; a volume whose device a consumer still holds is
// killed instead, so that no daemon keeps the image open, and reported.
// A permit that names neither a volume of the pod nor one of live, the
// daemon names of the cluster's volumes keyed by naming.Key, is revoked:
// it is left from a grant whose volume never reached the pod. live also
// keeps a recorded volume of the space that a volume of the cluster
// still names.
func (e *Exporter) ClearSpace(ctx context.Context, vgName string, live map[string]bool) error {
	list, err := e.QSD.List(ctx)
	if err != nil {
		return fmt.Errorf("list the volumes of the qsd pod: %w", err)
	}

	lvDir := "/dev/" + vgName + "/"
	recorded := make(map[string]bool, len(list))

	var errs []error

	for i := range list {
		recorded[naming.Key(list[i].Name)] = true

		if !strings.HasPrefix(list[i].Image, lvDir) || live[naming.Key(list[i].Name)] {
			continue
		}

		errs = append(errs, e.clear(ctx, list[i].Name))
	}

	names, err := e.Permits.List()
	if err != nil {
		return errors.Join(append(errs, fmt.Errorf("list the permits: %w", err))...)
	}

	for _, name := range names {
		if recorded[naming.Key(name)] || live[naming.Key(name)] {
			continue
		}

		err = e.Permits.Revoke(name)
		if err != nil {
			errs = append(errs, fmt.Errorf("revoke the permit of %s: %w", name, err))
		}
	}

	return errors.Join(errs...)
}

// clear revokes the permit of the volume name and stops it; when the
// stop fails, its consumer's device is open, and the daemon is killed.
func (e *Exporter) clear(ctx context.Context, name string) error {
	err := e.Permits.Revoke(name)
	if err != nil {
		return fmt.Errorf("revoke the permit of %s: %w", name, err)
	}

	stopErr := e.QSD.Stop(ctx, name)
	if stopErr == nil {
		return nil
	}

	err = e.QSD.Kill(ctx, name)
	if err != nil {
		return fmt.Errorf("stop %s: %w; kill it: %w", name, stopErr, err)
	}

	return fmt.Errorf("%w: %s: %w", ErrStillOpen, name, stopErr)
}

func (e *Exporter) status(ctx context.Context, rdName string, vn int32) (supervisor.Status, bool, error) {
	list, err := e.QSD.List(ctx)
	if err != nil {
		return supervisor.Status{}, false, fmt.Errorf("list the volumes of the qsd pod: %w", err)
	}

	name := VDUSEName(rdName, vn)

	idx := slices.IndexFunc(list, func(st supervisor.Status) bool { return st.Name == name })
	if idx < 0 {
		return supervisor.Status{}, false, nil
	}

	return list[idx], true, nil
}
