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

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attacher"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

const (
	self   = "n1"
	other  = "n2"
	rdName = "pvc-1"
	volKey = "pvc-1-00000"
	vgName = "san_a"
	lvName = "pvc-1_00000"
)

type devices struct{}

func (devices) Resolve(context.Context, []string) ([]string, error) { return []string{"/dev/sdb"}, nil }

// env is one node, n1, with a replica of pvc-1 in pool san of space
// san-a, the volume's LV in the VG, and a second replica on n2.
type env struct {
	cli client.Client
	lvm *vg.Fake
	att *attacher.Attacher
}

func newEnv(t *testing.T, cur crdv1alpha1.SharedVolumeAttach, funcs *interceptor.Funcs) *env {
	t.Helper()

	scheme := runtime.NewScheme()

	err := crdv1alpha1.AddToScheme(scheme)
	if err != nil {
		t.Fatal(err)
	}

	objs := make([]client.Object, 0, 6)
	objs = append(objs,
		&crdv1alpha1.StoragePool{
			ObjectMeta: metav1.ObjectMeta{Name: "san." + self},
			Spec: crdv1alpha1.StoragePoolSpec{
				NodeName: self, PoolName: "san", ProviderKind: "SHARED_LVM", SharedSpaceID: "san-a",
			},
		},
		&crdv1alpha1.SharedSpace{
			ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
			Spec:       crdv1alpha1.SharedSpaceSpec{VGName: vgName},
			Status:     crdv1alpha1.SharedSpaceStatus{VGUUID: "vg-uuid", PVUUIDs: []string{"pv-uuid"}},
		},
		&crdv1alpha1.ResourceDefinition{
			ObjectMeta: metav1.ObjectMeta{Name: rdName},
			Spec: crdv1alpha1.ResourceDefinitionSpec{
				VolumeDefinitions: []crdv1alpha1.ResourceDefinitionVolume{{VolumeNumber: 0, SizeKib: 4096}},
			},
		},
		&crdv1alpha1.SharedVolume{
			ObjectMeta: metav1.ObjectMeta{Name: volKey},
			Spec: crdv1alpha1.SharedVolumeSpec{
				SharedSpaceID: "san-a", ResourceDefinition: rdName, Format: crdv1alpha1.SharedVolumeFormatRaw,
				VirtualSizeKib: 4096, PhysicalSizeKib: 4096, Attach: cur,
			},
			Status: crdv1alpha1.SharedVolumeStatus{Phase: crdv1alpha1.SharedVolumePhaseReady},
		},
	)

	for _, node := range []string{self, other} {
		objs = append(objs, &crdv1alpha1.Resource{
			ObjectMeta: metav1.ObjectMeta{Name: rdName + "." + node},
			Spec:       crdv1alpha1.ResourceSpec{ResourceDefinitionName: rdName, NodeName: node, StoragePool: "san"},
		})
	}

	builder := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&crdv1alpha1.Resource{}, &crdv1alpha1.SharedVolume{}, &crdv1alpha1.SharedSpace{},
			&crdv1alpha1.SharedLayer{})
	if funcs != nil {
		builder = builder.WithInterceptorFuncs(*funcs)
	}

	cli := builder.Build()

	lvm := vg.NewFake()
	lvm.SetLV(&vg.LVInfo{
		Name: lvName, SizeKib: 4096, Tags: []string{vg.TagDefinitionPrefix + rdName, vg.TagVolumePrefix + "0"},
	})

	return &env{
		cli: cli, lvm: lvm,
		att: &attacher.Attacher{Node: self, Client: cli, Reader: cli, LVM: lvm, Devices: devices{}, Log: logr.Discard()},
	}
}

func (e *env) replica(t *testing.T, node string) *crdv1alpha1.Resource {
	t.Helper()

	var res crdv1alpha1.Resource

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: rdName + "." + node}, &res)
	if err != nil {
		t.Fatal(err)
	}

	return &res
}

func (e *env) sync(t *testing.T) (attacher.Result, error) {
	t.Helper()

	return e.att.Sync(t.Context(), e.replica(t, self)) //nolint:wrapcheck // the test reads it
}

func (e *env) setReport(t *testing.T, node string, report crdv1alpha1.ResourceSharedStatus) {
	t.Helper()

	res := e.replica(t, node)
	res.Status.Shared = []crdv1alpha1.ResourceSharedStatus{report}

	err := e.cli.Status().Update(t.Context(), res)
	if err != nil {
		t.Fatal(err)
	}
}

func (e *env) setVolumeStatus(t *testing.T, mutate func(*crdv1alpha1.SharedVolumeStatus)) {
	t.Helper()

	var vol crdv1alpha1.SharedVolume

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol)
	if err != nil {
		t.Fatal(err)
	}

	mutate(&vol.Status)

	err = e.cli.Status().Update(t.Context(), &vol)
	if err != nil {
		t.Fatal(err)
	}
}

// drain is the controller's write on self's confirmed release: the
// entry leaves attach.releasing at the next epoch (attach.Settle).
func (e *env) drain(t *testing.T) {
	t.Helper()

	var vol crdv1alpha1.SharedVolume

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol)
	if err != nil {
		t.Fatal(err)
	}

	vol.Spec.Attach.Epoch++
	vol.Spec.Attach.Releasing = nil

	err = e.cli.Update(t.Context(), &vol)
	if err != nil {
		t.Fatal(err)
	}
}

func (e *env) setLV(mutate func(*vg.LVInfo)) {
	lv, _ := e.lvm.LV(lvName)
	mutate(&lv)
	e.lvm.SetLV(&lv)
}

func sharedOf(res *crdv1alpha1.Resource) crdv1alpha1.ResourceSharedStatus {
	if len(res.Status.Shared) == 0 {
		return crdv1alpha1.ResourceSharedStatus{}
	}

	return res.Status.Shared[0]
}

func called(lvm *vg.Fake, prefix string) bool {
	return slices.ContainsFunc(lvm.Commands(), func(c string) bool { return c == prefix+" "+lvName })
}

// B1 of review r3: a killed mapping of a node that is still permitted is
// no attachment. While open it is reported Deactivating without a device;
// once closed it is deactivated and mapped again through 6.1.
func TestAKilledMappingIsNotKept(t *testing.T) {
	t.Parallel()

	e := newEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}}, nil)
	e.setLV(func(lv *vg.LVInfo) { lv.Active, lv.Open, lv.Killed = true, true, true })

	_, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	res := e.replica(t, self)
	if got := sharedOf(res); got.State != crdv1alpha1.ResourceSharedStateDeactivating || len(res.Status.Volumes) != 0 &&
		res.Status.Volumes[0].DevicePath != "" {
		t.Fatalf("an open killed mapping must be Deactivating without a device, got %+v %+v", got, res.Status.Volumes)
	}

	if called(e.lvm, "lvchange --refresh") || called(e.lvm, "lvchange -ay") {
		t.Fatal("an open killed mapping must not be mapped again")
	}

	e.setLV(func(lv *vg.LVInfo) { lv.Open = false })

	_, err = e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	lv, _ := e.lvm.LV(lvName)
	if !called(e.lvm, "lvchange -an") || !called(e.lvm, "lvchange -ay") || lv.Killed || !lv.Active {
		t.Fatalf("a closed killed mapping must be deactivated and activated again, lv %+v calls %v", lv, e.lvm.Commands())
	}

	if got := sharedOf(e.replica(t, self)); got.State != crdv1alpha1.ResourceSharedStateActive {
		t.Fatalf("want Active after the activation, got %+v", got)
	}
}

// 6.1, 6.2: a member maps after writing its intent, and reports Active
// with the device under the epoch it acted on.
func TestSyncActivatesAfterTheIntent(t *testing.T) {
	t.Parallel()

	e := newEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}}, nil)

	var seen crdv1alpha1.ResourceSharedStatus

	e.att.LVM = &intentProbe{Fake: e.lvm, seen: func() { seen = sharedOf(e.replica(t, self)) }}

	_, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if seen.State != crdv1alpha1.ResourceSharedStateActivating || seen.ObservedEpoch != 3 {
		t.Fatalf("at lvchange -ay the API showed %+v, want Activating at 3", seen)
	}

	res := e.replica(t, self)
	got := sharedOf(res)

	if got.State != crdv1alpha1.ResourceSharedStateActive || got.ObservedEpoch != 3 || got.RefreshedSizeKib != 4096 {
		t.Fatalf("report %+v", got)
	}

	if len(res.Status.Volumes) != 1 || res.Status.Volumes[0].DevicePath != "/dev/"+vgName+"/"+lvName ||
		res.Status.Volumes[0].AppliedSizeKib != 4096 {
		t.Fatalf("volumes %+v", res.Status.Volumes)
	}
}

// D50: on a space with persistent reservations, a node whose key is not
// registered does not map, even when the attach names it.
func TestSyncNeedsARegisteredKey(t *testing.T) {
	t.Parallel()

	e := newEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}}, nil)

	var space crdv1alpha1.SharedSpace

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &space)
	if err != nil {
		t.Fatal(err)
	}

	space.Spec.ReservationsEnforced = true
	space.Status.Reservations = crdv1alpha1.SharedSpaceReservations{
		State: crdv1alpha1.SharedSpaceReservationsEnabled,
		Nodes: []crdv1alpha1.SharedSpaceNodeReservation{
			{Node: self, State: crdv1alpha1.SharedSpaceNodeUnregistered, KeyEpoch: 2},
		},
	}

	err = e.cli.Update(t.Context(), &space)
	if err != nil {
		t.Fatal(err)
	}

	_, err = e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if called(e.lvm, "lvchange -ay") {
		t.Fatal("an unregistered node mapped the LV")
	}
}

// intentProbe records what the API shows at the moment of lvchange -ay.
type intentProbe struct {
	*vg.Fake

	seen func()
}

func (p *intentProbe) LVActivate(ctx context.Context, vgName string, devs []string, name string) error {
	p.seen()

	return p.Fake.LVActivate(ctx, vgName, devs, name) //nolint:wrapcheck // a test double
}

// 6.1: another node that is not in nodes and still reports Active holds
// the volume; the node does not map, and takes its intent back.
func TestSyncRefusesWhileHeldElsewhere(t *testing.T) {
	t.Parallel()

	e := newEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}}, nil)
	e.setReport(t, other, crdv1alpha1.ResourceSharedStatus{ObservedEpoch: 2, State: crdv1alpha1.ResourceSharedStateActive})

	_, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if called(e.lvm, "lvchange -ay") {
		t.Fatal("mapped while another node holds the volume")
	}

	if got := sharedOf(e.replica(t, self)); got.State != crdv1alpha1.ResourceSharedStateInactive {
		t.Fatalf("report %+v, want the intent taken back", got)
	}
}

// 6.1: the permission is read again, directly, after the intent is
// acknowledged; an attach that moved in between is not acted on.
func TestSyncRereadsAfterTheIntent(t *testing.T) {
	t.Parallel()

	funcs := &interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			err := c.SubResource(sub).Update(ctx, obj, opts...)

			res, ok := obj.(*crdv1alpha1.Resource)
			if ok && err == nil && sharedOf(res).State == crdv1alpha1.ResourceSharedStateActivating {
				var vol crdv1alpha1.SharedVolume

				_ = c.Get(ctx, client.ObjectKey{Name: volKey}, &vol)
				vol.Spec.Attach = crdv1alpha1.SharedVolumeAttach{
					Epoch: 4, Releasing: []crdv1alpha1.SharedVolumeRelease{{Node: self, SinceEpoch: 4}},
				}
				_ = c.Update(ctx, &vol)
			}

			return err //nolint:wrapcheck // a test double
		},
	}

	e := newEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}}, funcs)
	_, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if called(e.lvm, "lvchange -ay") {
		t.Fatal("mapped on a permission that was withdrawn after the intent")
	}
}

// 6.2: detach closes once the device is not open, then reports the
// release under the epoch; while open it waits and reports inUse.
func TestSyncReleases(t *testing.T) {
	t.Parallel()

	e := newEnv(t, crdv1alpha1.SharedVolumeAttach{
		Epoch: 5, Releasing: []crdv1alpha1.SharedVolumeRelease{{Node: self, SinceEpoch: 5}},
	}, nil)
	e.setLV(func(lv *vg.LVInfo) { lv.Active, lv.Open = true, true })

	result, err := e.sync(t)
	if err != nil || result.Released {
		t.Fatalf("open: %+v %v", result, err)
	}

	if res := e.replica(t, self); called(e.lvm, "lvchange -an") || !res.Status.InUse {
		t.Fatalf("closed an open device, or inUse %v", res.Status.InUse)
	}

	e.setLV(func(lv *vg.LVInfo) { lv.Open = false })

	// D36: the release is reported, and the replica stays until the
	// controller drained it on that report.
	result, err = e.sync(t)
	if err != nil || result.Released {
		t.Fatalf("closed, still in releasing: %+v %v", result, err)
	}

	res := e.replica(t, self)
	if got := sharedOf(res); got.State != crdv1alpha1.ResourceSharedStateInactive || got.ReleasedEpoch != 5 ||
		len(res.Status.Volumes) != 0 || res.Status.InUse {
		t.Fatalf("report %+v volumes %+v inUse %v", got, res.Status.Volumes, res.Status.InUse)
	}

	e.drain(t)

	result, err = e.sync(t)
	if err != nil || !result.Released {
		t.Fatalf("drained: %+v %v", result, err)
	}
}

// D23: a fenced node kills its mapping, open or not, and reports the
// release only once the LV is gone.
func TestSyncKillsWhenFenced(t *testing.T) {
	t.Parallel()

	e := newEnv(t, crdv1alpha1.SharedVolumeAttach{
		Epoch: 6, Nodes: []string{other}, Fenced: []crdv1alpha1.SharedVolumeFence{{Node: self, Epoch: 6}},
	}, nil)
	e.setLV(func(lv *vg.LVInfo) { lv.Active, lv.Open = true, true })

	_, err := e.sync(t)
	if err == nil || !called(e.lvm, "dmsetup wipe_table") {
		t.Fatalf("an open mapping was not killed: %v %v", err, e.lvm.Commands())
	}

	if got := sharedOf(e.replica(t, self)); got.State != crdv1alpha1.ResourceSharedStateDeactivating || got.ReleasedEpoch == 6 {
		t.Fatalf("report %+v while the LV is still open", got)
	}

	// Review r5 MINOR 1: the next pass finds the killed LV still held
	// and does not release the replica.
	result, err := e.sync(t)
	if err != nil || result.Released {
		t.Fatalf("the next pass with the killed LV held: %+v %v", result, err)
	}

	e.setLV(func(lv *vg.LVInfo) { lv.Open = false })

	result, err = e.sync(t)
	if err != nil || !result.Released {
		t.Fatalf("once closed: %+v %v", result, err)
	}

	if got := sharedOf(e.replica(t, self)); got.State != crdv1alpha1.ResourceSharedStateInactive || got.ReleasedEpoch != 6 {
		t.Fatalf("report %+v", got)
	}
}

// 6.2: an LV the coordinator extended is refreshed on an active node,
// which then reports the new size.
func TestSyncRefreshes(t *testing.T) {
	t.Parallel()

	e := newEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}}, nil)
	e.setLV(func(lv *vg.LVInfo) { lv.Active = true })
	e.setReport(t, self, crdv1alpha1.ResourceSharedStatus{
		ObservedEpoch: 3, State: crdv1alpha1.ResourceSharedStateActive, RefreshedSizeKib: 4096,
	})

	_, err := e.sync(t)
	if err != nil || called(e.lvm, "lvchange --refresh") {
		t.Fatalf("refreshed an unchanged LV: %v", err)
	}

	e.setLV(func(lv *vg.LVInfo) { lv.SizeKib = 8192 })

	_, err = e.sync(t)
	if err != nil || !called(e.lvm, "lvchange --refresh") {
		t.Fatalf("did not refresh: %v", err)
	}

	res := e.replica(t, self)
	if sharedOf(res).RefreshedSizeKib != 8192 || res.Status.Volumes[0].AppliedSizeKib != 8192 {
		t.Fatalf("report %+v volumes %+v", sharedOf(res), res.Status.Volumes)
	}
}

// D23: the sweep kills an LV mapped here that no Resource of this node
// accounts for and no attach permits; the coordinator's own create
// mapping is exempt.
func TestSweep(t *testing.T) {
	t.Parallel()

	e := newEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{other}}, nil)

	err := e.cli.Delete(t.Context(), e.replica(t, self))
	if err != nil {
		t.Fatal(err)
	}

	e.setLV(func(lv *vg.LVInfo) { lv.Active, lv.Tags = true, append(lv.Tags, vg.TagCreating) })

	var vol crdv1alpha1.SharedVolume

	_ = e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol)
	vol.Status.CreatingNode = self
	_ = e.cli.Status().Update(t.Context(), &vol)

	err = e.att.Sweep(t.Context(), "san-a")
	if err != nil || called(e.lvm, "dmsetup wipe_table") {
		t.Fatalf("killed the coordinator's own mapping: %v", err)
	}

	vol.Status.CreatingNode = ""
	_ = e.cli.Status().Update(t.Context(), &vol)

	err = e.att.Sweep(t.Context(), "san-a")
	if err != nil || !called(e.lvm, "dmsetup wipe_table") {
		t.Fatalf("an orphan mapping survived: %v %v", err, e.lvm.Commands())
	}
}

// 8.3: the second consumer of a raw volume maps while the first, also in
// attach.nodes, has it mapped and open.
func TestSyncSecondConsumerRaw(t *testing.T) {
	t.Parallel()

	e := newEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 4, Nodes: []string{other, self}}, nil)
	e.setReport(t, other, crdv1alpha1.ResourceSharedStatus{ObservedEpoch: 3, State: crdv1alpha1.ResourceSharedStateActive})

	_, err := e.sync(t)
	if err != nil || !called(e.lvm, "lvchange -ay") {
		t.Fatalf("the second consumer did not map: %v %v", err, e.lvm.Commands())
	}
}

// A node without a qsd pod never maps a qcow2 volume's LV, which raw
// would hand the consumer the image's metadata.
func TestSyncNeverMapsQcow2(t *testing.T) {
	t.Parallel()

	e := newEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self}, nil)

	var vol crdv1alpha1.SharedVolume

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol)
	if err != nil {
		t.Fatal(err)
	}

	vol.Spec.Format = crdv1alpha1.SharedVolumeFormatQcow2

	err = e.cli.Update(t.Context(), &vol)
	if err != nil {
		t.Fatal(err)
	}

	_, err = e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if called(e.lvm, "lvchange -ay") {
		t.Fatal("mapped a qcow2 LV")
	}

	if got := sharedOf(e.replica(t, self)); got.State != crdv1alpha1.ResourceSharedStateInactive {
		t.Fatalf("report %+v", got)
	}
}
