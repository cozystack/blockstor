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

package attacher_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// fakeThin records the data path's steps and what the API and the VG
// showed at each.
type fakeThin struct {
	e         *env
	dev       thin.Device
	want      int64
	allocated int64
	events    []string
	// imageOpen is the replica's imageOpenEpoch at Attach.
	imageOpen *int64
	// lvActiveAtClose is whether the LV was active at Detach or Kill.
	lvActiveAtClose bool
	got             *thin.Volume
	// standby: the device stands by without the image; waiting: requests
	// wait on it.
	standby, waiting bool
	// lvActiveAtStandby is whether the LV was active when the pod was
	// asked to stand by.
	lvActiveAtStandby bool
	// node is the node the fake serves; self when empty.
	node string
	// holder is what the holders of the device hold (QN8); waitingSince
	// when the requests started to wait.
	holder       crdv1alpha1.ResourceSharedHolder
	waitingSince time.Time
	// refused counts the Refuse calls; keptArmed makes the pod answer
	// that a holder has the write lock.
	refused   int
	keptArmed bool
	// standbyErr is the pod's answer to a standby: a call that failed
	// or timed out.
	standbyErr error
	// graph is what the pod says about the daemon's graph; nil for the
	// graph of the last spec, live. oldPod makes it a pod that does not
	// say.
	graph  *supervisor.Graph
	oldPod bool
	// cut is what the pod says about the cut of the volume's switch.
	cut *supervisor.CutStatus
	// recordPasses is how many Purge calls still find the record.
	recordPasses int
	// recorded are the images of the graphs Records answers, all of
	// them this volume's unless recordedBy names another.
	recorded []string
	// recordedBy is the volume, by its VDUSE name, whose graph records
	// recorded; empty: the thin env's volume.
	recordedBy string
	// records are the names Records answers.
	records []string
	// recordsRead counts the Records calls.
	recordsRead int
	// layers is what the pod says about the growth of the layers the
	// daemon writes.
	layers []supervisor.LayerGrowth
	// merge is what the pod says about the daemon's merge job.
	merge *supervisor.MergeStatus
	// allocation is what the pod reads of a frozen layer's allocation, by
	// image; nil fails the read.
	allocation map[string]int64
	// unserved: the device exists but no image daemon serves it.
	unserved bool
}

func (f *fakeThin) Refuse(context.Context, string, int32) error {
	f.events = append(f.events, "refuse")

	if f.keptArmed {
		return thin.ErrNotRefused
	}

	f.refused++
	f.waiting = false

	return nil
}

func (f *fakeThin) Standby(_ context.Context, vol *thin.Volume) (string, error) {
	f.events = append(f.events, "standby")

	if f.standbyErr != nil {
		return "", f.standbyErr
	}

	lv, _ := f.e.lvm.LV(lvName)
	f.lvActiveAtStandby = lv.Active
	f.dev.Exists = true
	f.standby = true
	f.got = vol

	return thin.DevicePath(vol.Definition, vol.Number), nil
}

func (f *fakeThin) Attach(ctx context.Context, vol *thin.Volume) (string, error) {
	f.events = append(f.events, "attach")

	var res crdv1alpha1.Resource

	node := f.node
	if node == "" {
		node = self
	}

	err := f.e.cli.Get(ctx, client.ObjectKey{Name: rdName + "." + node}, &res)
	if err != nil {
		return "", err //nolint:wrapcheck // a test double
	}

	f.imageOpen = sharedOf(&res).ImageOpenEpoch
	f.dev.Exists = true
	f.standby, f.waiting = false, false
	f.got = vol

	return thin.DevicePath(vol.Definition, vol.Number), nil
}

func (f *fakeThin) Observe(context.Context, string, int32) (thin.Usage, error) {
	f.events = append(f.events, "observe")

	usage := thin.Usage{
		Requested: f.want, Allocated: f.allocated, Standby: f.standby, Waiting: f.waiting, Holder: f.holder,
		Graph: f.graph, Cut: f.cut, Layers: f.layers, Merge: f.merge,
		Serving: f.dev.Exists && !f.standby && !f.dev.Killed && !f.unserved,
	}

	if usage.Graph == nil && !f.oldPod && f.got != nil {
		usage.Graph = &supervisor.Graph{Top: f.got.Image, Live: true}
	}
	if f.waiting {
		usage.WaitingSince = f.waitingSince
	}

	return usage, nil
}

func (f *fakeThin) Device(context.Context, string, int32) (thin.Device, error) { return f.dev, nil }

func (f *fakeThin) Detach(context.Context, string, int32) error {
	f.events = append(f.events, "detach")
	lv, _ := f.e.lvm.LV(lvName)
	f.lvActiveAtClose = lv.Active
	f.dev = thin.Device{}

	return nil
}

func (f *fakeThin) Kill(context.Context, string, int32) (bool, error) {
	f.events = append(f.events, "kill")
	lv, _ := f.e.lvm.LV(lvName)
	f.lvActiveAtClose = lv.Active
	// The daemon, which held the LV, is dead.
	f.e.setLV(func(lv *vg.LVInfo) { lv.Open = false })
	open := f.dev.Open

	if !open {
		f.dev = thin.Device{}
	} else {
		// A drain daemon holds the device until its consumer closes it.
		f.dev.Killed = true
	}

	return open, nil
}

// Purge keeps the record for recordPasses calls, as a pod that waits for
// the consumer to close its device.
func (f *fakeThin) Purge(context.Context, string, int32) (bool, error) {
	f.events = append(f.events, "purge")

	if f.recordPasses > 0 {
		f.recordPasses--

		return true, nil
	}

	return false, nil
}

// Records lists the volume names the pod keeps records of and the
// images of the graphs it recorded.
func (f *fakeThin) Records(context.Context) (thin.Records, error) {
	f.recordsRead++

	by := f.recordedBy
	if by == "" {
		by = thin.VDUSEName(rdName, 0)
	}

	own := map[string]bool{}
	out := thin.Records{Volumes: f.records, Layers: map[string]bool{}, ByVolume: map[string]map[string]bool{naming.Key(by): own}}

	for _, image := range f.recorded {
		out.Layers[image] = true
		own[image] = true
	}

	return out, nil
}

// Allocation answers the allocation set for the image, and records the
// read.
func (f *fakeThin) Allocation(_ context.Context, image string) (int64, error) {
	f.events = append(f.events, "allocation "+image)

	if f.allocation == nil {
		return 0, errNoMap
	}

	return f.allocation[image], nil
}

// newThinEnv is newEnv with the volume made qcow2 and a thin data path.
func newThinEnv(t *testing.T, cur crdv1alpha1.SharedVolumeAttach) (*env, *fakeThin) {
	t.Helper()

	e := newEnv(t, cur, nil)

	var vol crdv1alpha1.SharedVolume

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol)
	if err != nil {
		t.Fatal(err)
	}

	vol.Spec.Format = crdv1alpha1.SharedVolumeFormatQcow2
	vol.Spec.VirtualSizeKib = 10 << 20
	vol.Spec.MaxPhysicalSizeKib = 11 << 20

	err = e.cli.Update(t.Context(), &vol)
	if err != nil {
		t.Fatal(err)
	}

	e.setLV(func(lv *vg.LVInfo) {
		lv.Tags = append(lv.Tags, vg.TagFormatPrefix+string(crdv1alpha1.SharedVolumeFormatQcow2))
	})

	fake := &fakeThin{e: e}
	e.att.Thin = fake

	return e, fake
}

// 6.1, 7.3: the writer records imageOpenEpoch before the daemon starts,
// maps, and reports the device-mapper device under the epoch; the next
// look comes after the growth poll.
func TestSyncThinActivates(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	e.setLV(func(lv *vg.LVInfo) { lv.UUID = "lv-uu-id" })
	e.setVolumeStatus(t, func(status *crdv1alpha1.SharedVolumeStatus) { status.LVUUID = "lv-uu-id" })

	result, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	// docs/storage-pool-lost.md 4.2: the consumer's device names the
	// volume's own LV.
	if fake.got == nil || fake.got.DMUUID != "BSQ-vguuid-lvuuid" {
		t.Fatalf("consumer dm uuid %+v", fake.got)
	}

	if fake.imageOpen == nil || *fake.imageOpen != 3 {
		t.Fatalf("the daemon started before imageOpenEpoch was recorded: %v", fake.imageOpen)
	}

	if !called(e.lvm, "lvchange -ay") || fake.got.Image != "/dev/"+vgName+"/"+lvName || fake.got.VirtualBytes != 10<<30 ||
		fake.got.Policy.MaxPhysical != 11<<30 || fake.got.Policy.FullImage != thin.Measure(10<<30) {
		t.Fatalf("export %+v, commands %v", fake.got, e.lvm.Commands())
	}

	res := e.replica(t, self)
	got := sharedOf(res)

	if got.State != crdv1alpha1.ResourceSharedStateActive || got.ImageOpenEpoch == nil || *got.ImageOpenEpoch != 3 {
		t.Fatalf("report %+v", got)
	}

	if len(res.Status.Volumes) != 1 || res.Status.Volumes[0].DevicePath != "/dev/mapper/bs-"+lvName ||
		res.Status.Volumes[0].AppliedSizeKib != 10<<20 {
		t.Fatalf("volumes %+v", res.Status.Volumes)
	}

	if result.Requeue != thin.Poll {
		t.Fatalf("requeue %v, want the growth poll", result.Requeue)
	}
}

// 6.1: a writer does not open the image while another attachment
// reports it open.
func TestSyncThinRefusesWhileImageOpenElsewhere(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})

	two := int64(2)
	e.setReport(t, other, crdv1alpha1.ResourceSharedStatus{
		ObservedEpoch: 2, State: crdv1alpha1.ResourceSharedStateInactive, ImageOpenEpoch: &two,
	})

	_, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if called(e.lvm, "lvchange -ay") || slices.Contains(fake.events, "attach") {
		t.Fatalf("opened the image while another node has it open: %v", fake.events)
	}

	if got := sharedOf(e.replica(t, self)); got.ImageOpenEpoch != nil || got.State != crdv1alpha1.ResourceSharedStateInactive {
		t.Fatalf("report %+v, want the intent taken back", got)
	}
}

// 6.3: the writer reports the size it asks for, and inUse follows the
// consumer's device, not the LV, which the daemon always holds.
func TestSyncThinGrowthAndInUse(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})

	_, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	e.setLV(func(lv *vg.LVInfo) { lv.Open = true })
	fake.want, fake.allocated = 9<<30, 5<<30

	_, err = e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	res := e.replica(t, self)
	if got := sharedOf(res); got.RequestedPhysicalSizeKib != 9<<20 {
		t.Fatalf("report %+v", got)
	}

	// 4.2: the image's allocation reaches the API and seeds the growth
	// loop of the next attach; the volume's allocated size is the LV's,
	// what the pool has given up (10).
	lv, _ := e.lvm.LV(lvName)
	if got := sharedOf(res); got.AllocatedKib != 5<<20 {
		t.Fatalf("report %+v", got)
	}

	if len(res.Status.Volumes) != 1 || res.Status.Volumes[0].AllocatedKib != lv.SizeKib {
		t.Fatalf("volumes %+v, LV %d KiB", res.Status.Volumes, lv.SizeKib)
	}

	_, err = e.sync(t)
	if err != nil || fake.got.Allocated != 5<<30 {
		t.Fatalf("seed %d, %v", fake.got.Allocated, err)
	}

	if res.Status.InUse {
		t.Fatal("inUse from the LV the daemon holds")
	}

	fake.dev.Open = true

	_, err = e.sync(t)
	if err != nil || !e.replica(t, self).Status.InUse {
		t.Fatalf("inUse not set for an open device: %v", err)
	}
}

// 9.2: a new writer seeds its growth loop from what the previous writer,
// on another node, reported the image had written.
func TestSyncThinSeedsFromAnyNode(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	e.setReport(t, other, crdv1alpha1.ResourceSharedStatus{
		ObservedEpoch: 2, State: crdv1alpha1.ResourceSharedStateInactive, ReleasedEpoch: 2, AllocatedKib: 7 << 20,
	})

	_, err := e.sync(t)
	if err != nil || fake.got == nil || fake.got.Allocated != 7<<30 {
		t.Fatalf("seed %+v, %v", fake.got, err)
	}
}

// 7.3: detach waits for the consumer, then removes the device and stops
// the daemon before the LV goes; imageOpenEpoch goes with the release.
func TestSyncThinReleases(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	fake.allocated = 3 << 30

	_, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	var vol crdv1alpha1.SharedVolume

	_ = e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol)
	vol.Spec.Attach = crdv1alpha1.SharedVolumeAttach{
		Epoch: 4, Releasing: []crdv1alpha1.SharedVolumeRelease{{Node: self, SinceEpoch: 4}},
	}
	_ = e.cli.Update(t.Context(), &vol)

	fake.dev.Open = true

	result, err := e.sync(t)
	if err != nil || result.Released || slices.Contains(fake.events, "detach") {
		t.Fatalf("closed an open device: %+v %v %v", result, err, fake.events)
	}

	fake.dev.Open = false

	// D36: released and reported, the replica stays until the
	// controller drained the release on that report.
	result, err = e.sync(t)
	if err != nil || result.Released {
		t.Fatalf("release, still in releasing: %+v %v", result, err)
	}

	if !fake.lvActiveAtClose || !called(e.lvm, "lvchange -an") {
		t.Fatalf("the LV went before the daemon closed the image: %v", e.lvm.Commands())
	}

	if got := sharedOf(e.replica(t, self)); got.ImageOpenEpoch != nil || got.ReleasedEpoch != 4 {
		t.Fatalf("report %+v", got)
	}

	// The allocation outlives the release: the next writer needs it.
	if got := sharedOf(e.replica(t, self)); got.AllocatedKib != 3<<20 {
		t.Fatalf("allocation lost with the release: %+v", got)
	}

	e.drain(t)

	result, err = e.sync(t)
	if err != nil || !result.Released {
		t.Fatalf("drained: %+v %v", result, err)
	}
}

// D23: a fenced writer kills its export before the LV, and reports the
// release only once its device is closed.
func TestSyncThinKillsWhenFenced(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{
		Epoch: 6, Nodes: []string{other}, WriterNode: other, Fenced: []crdv1alpha1.SharedVolumeFence{{Node: self, Epoch: 6}},
	})
	e.setLV(func(lv *vg.LVInfo) { lv.Active, lv.Open = true, true })
	fake.dev = thin.Device{Exists: true, Open: true}

	result, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if !slices.Contains(fake.events, "kill") || !fake.lvActiveAtClose {
		t.Fatalf("the export was not killed first: %v", fake.events)
	}

	if got := sharedOf(e.replica(t, self)); got.State != crdv1alpha1.ResourceSharedStateDeactivating || got.ReleasedEpoch == 6 {
		t.Fatalf("report %+v while the device is held", got)
	}

	// Review r4 MINOR 9: a replica whose killed LV is still held is not
	// released, so its deletion waits.
	if result.Released {
		t.Fatal("released while the device is held")
	}

	// Review r5 MINOR 1: nor on the next pass, which finds the killed
	// mapping still held.
	result, err = e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if result.Released {
		t.Fatal("released on the next pass while the device is held")
	}

	// The consumer closed the device and the pod tore the volume down.
	fake.dev = thin.Device{}

	result, err = e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if !result.Released {
		t.Fatal("not released once the device closed")
	}

	if got := sharedOf(e.replica(t, self)); got.State != crdv1alpha1.ResourceSharedStateInactive || got.ReleasedEpoch != 6 {
		t.Fatalf("report %+v", got)
	}
}

// A satellite without the thin data path never maps a thin volume.
func TestSyncThinNotServed(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	e.att.Thin = nil

	_, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if called(e.lvm, "lvchange -ay") {
		t.Fatal("mapped a thin volume without a data path")
	}
}

// M1 of the holistic review r1: a qcow2 LV whose table was wiped under a
// running daemon (the registrar's kill before a fresh registration) is
// settled like any kill: the daemon is killed, the LV deactivated and
// the volume reported Deactivating without a device and with the image
// closed while its consumer keeps the device. Once the pod forgot the
// volume, the writer takes the image again through the intent of 6.1.
func TestSyncThinSettlesAWipedTable(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})

	_, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	fake.dev.Open = true

	e.setLV(func(lv *vg.LVInfo) { lv.Open, lv.Killed = true, true })

	fake.events = nil

	for range 2 {
		_, err = e.sync(t)
		if err != nil {
			t.Fatal(err)
		}

		res := e.replica(t, self)
		got := sharedOf(res)

		if got.State != crdv1alpha1.ResourceSharedStateDeactivating || got.ImageOpenEpoch != nil ||
			len(res.Status.Volumes) != 0 && res.Status.Volumes[0].DevicePath != "" {
			t.Fatalf("report %+v, volumes %+v; want Deactivating without a device or an open image", got, res.Status.Volumes)
		}
	}

	if lv, _ := e.lvm.LV(lvName); lv.Active {
		t.Fatal("the killed LV stayed active")
	}

	if kills := slices.Index(fake.events, "kill"); kills < 0 || slices.Contains(fake.events[kills+1:], "kill") ||
		slices.Contains(fake.events, "attach") {
		t.Fatalf("events %v, want one kill and no attach while the consumer holds the device", fake.events)
	}

	// The consumer closed the device and the pod forgot the volume.
	fake.dev = thin.Device{}

	_, err = e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	got := sharedOf(e.replica(t, self))
	if !slices.Contains(fake.events, "attach") || fake.imageOpen == nil || *fake.imageOpen != 3 ||
		got.State != crdv1alpha1.ResourceSharedStateActive {
		t.Fatalf("events %v, image open %v, report %+v; want the image taken again through the intent",
			fake.events, fake.imageOpen, got)
	}
}
