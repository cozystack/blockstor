// SPDX-License-Identifier: Apache-2.0

package attacher_test

import (
	"context"
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/qsd/dm"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// The LV's device-mapper identity on the space of newEnv: VG UUID
// vg-uuid, the volume's LV UUID lv-uu-id.
const (
	lvDevice   = "san_a-pvc--1_00000"
	lvDMUUID   = "LVM-vguuidlvuuid"
	consumerDM = "BSQ-vguuid-lvuuid"
)

// fakeMapper is the node's device-mapper: devices by name, the calls.
type fakeMapper struct {
	devices map[string]*dm.Device
	tables  map[string]string
	calls   []string
}

func newMapper(devs ...dm.Device) *fakeMapper {
	m := &fakeMapper{devices: map[string]*dm.Device{}, tables: map[string]string{}}

	for i := range devs {
		m.devices[devs[i].Name] = &devs[i]
		m.tables[devs[i].Name] = "0 8192 linear 8:16 2048"
	}

	return m
}

func (m *fakeMapper) List(context.Context) ([]dm.Device, error) {
	out := make([]dm.Device, 0, len(m.devices))
	for _, dev := range m.devices {
		out = append(out, *dev)
	}

	slices.SortFunc(out, func(a, b dm.Device) int {
		if a.Name < b.Name {
			return -1
		}

		return 1
	})

	return out, nil
}

func (m *fakeMapper) Table(_ context.Context, name string) (string, error) {
	return m.tables[name], nil
}

func (m *fakeMapper) WipeTable(_ context.Context, name string) error {
	m.calls = append(m.calls, "wipe "+name)
	m.tables[name] = "0 8192 error"

	return nil
}

func (m *fakeMapper) Remove(_ context.Context, name string) error {
	m.calls = append(m.calls, "remove "+name)
	delete(m.devices, name)

	return nil
}

func (m *fakeMapper) close(name string) { m.devices[name].OpenCount = 0 }

// lostEnv is newEnv with the volume's LV UUID recorded, the device-mapper
// of the node, and the space and its pool marked lost.
func lostEnv(t *testing.T, mapper *fakeMapper) *env {
	t.Helper()

	e := newEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{self}}, nil)
	e.att.DM = mapper

	var vol crdv1alpha1.SharedVolume

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol)
	if err != nil {
		t.Fatal(err)
	}

	vol.Status.LVUUID = "lv-uu-id"

	err = e.cli.Status().Update(t.Context(), &vol)
	if err != nil {
		t.Fatal(err)
	}

	return e
}

func (e *env) tearDown(t *testing.T) bool {
	t.Helper()

	done, err := e.att.TearDownLost(t.Context(), e.replica(t, self))
	if err != nil {
		t.Fatal(err)
	}

	return done
}

// docs/storage-pool-lost.md 4.2: the LV's device gets the error table
// and is removed once closed, with no LVM command; the device of another
// VG of the same name is not touched.
func TestTearDownLostFailsAndRemovesTheLVDevice(t *testing.T) {
	t.Parallel()

	mapper := newMapper(
		dm.Device{Name: lvDevice, OpenCount: 1, UUID: lvDMUUID},
		dm.Device{Name: "san_a-pvc--2_00000", UUID: "LVM-newvguuidotherlv"},
	)
	e := lostEnv(t, mapper)

	if e.tearDown(t) {
		t.Fatal("done while the LV's device is open")
	}

	if !slices.Equal(mapper.calls, []string{"wipe " + lvDevice}) {
		t.Fatalf("calls %v", mapper.calls)
	}

	mapper.close(lvDevice)

	if !e.tearDown(t) {
		t.Fatal("not done once the LV's device is closed")
	}

	if !slices.Equal(mapper.calls, []string{"wipe " + lvDevice, "remove " + lvDevice}) {
		t.Fatalf("calls %v", mapper.calls)
	}

	if cmds := e.lvm.Commands(); len(cmds) != 0 {
		t.Fatalf("LVM ran on a lost space: %v", cmds)
	}
}

// A device of the LV's name whose dm UUID names another VG, as a new
// space with the old VG name has, is not the lost space's.
func TestTearDownLostGoesByUUIDNotByName(t *testing.T) {
	t.Parallel()

	mapper := newMapper(
		// The LV's name, another LV of the lost VG.
		dm.Device{Name: lvDevice, UUID: "LVM-vguuidotherlv"},
		// The LV's UUID, after another VG's UUID.
		dm.Device{Name: "newvg-pvc--1_00000", UUID: "LVM-newvguuidlvuuid"},
		// No LVM UUID at all.
		dm.Device{Name: "foreign", UUID: "lvuuidforeign"},
	)
	e := lostEnv(t, mapper)

	if !e.tearDown(t) {
		t.Fatal("a device of another LV held the teardown")
	}

	if len(mapper.calls) != 0 {
		t.Fatalf("a device of another LV was changed: %v", mapper.calls)
	}
}

// With the volume's object gone, the LV's UUID is unknown: the device of
// the LV's name is the lost space's only if its UUID carries the VG's.
func TestTearDownLostWithoutTheVolumeObject(t *testing.T) {
	t.Parallel()

	mapper := newMapper(
		dm.Device{Name: lvDevice, UUID: "LVM-vguuidwhatever"},
		dm.Device{Name: "san_a-pvc--9_00000", UUID: "LVM-vguuidanother"},
	)
	e := lostEnv(t, mapper)

	err := e.cli.Delete(t.Context(), &crdv1alpha1.SharedVolume{ObjectMeta: metav1.ObjectMeta{Name: volKey}})
	if err != nil {
		t.Fatal(err)
	}

	if !e.tearDown(t) {
		t.Fatal("not done")
	}

	if !slices.Equal(mapper.calls, []string{"wipe " + lvDevice, "remove " + lvDevice}) {
		t.Fatalf("calls %v", mapper.calls)
	}
}

// A qcow2 volume: the LV's device, which the daemon holds, is left alone
// until the pod dropped the volume's record; a consumer's device without
// a record is taken down by the teardown itself.
func TestTearDownLostWaitsForTheQcow2Record(t *testing.T) {
	t.Parallel()

	mapper := newMapper(
		dm.Device{Name: lvDevice, UUID: lvDMUUID},
		dm.Device{Name: thin.DMName(rdName, 0), UUID: consumerDM},
	)
	e := lostEnv(t, mapper)
	fake := &fakeThin{e: e, recordPasses: 1}
	e.att.Thin = fake

	if e.tearDown(t) {
		t.Fatal("done while the pod has the record")
	}

	if len(mapper.calls) != 0 {
		t.Fatalf("devices changed before the record went: %v", mapper.calls)
	}

	if !e.tearDown(t) {
		t.Fatal("not done once the record went")
	}

	want := []string{
		"wipe " + thin.DMName(rdName, 0), "remove " + thin.DMName(rdName, 0),
		"wipe " + lvDevice, "remove " + lvDevice,
	}
	if !slices.Equal(mapper.calls, want) {
		t.Fatalf("calls %v, want %v", mapper.calls, want)
	}

	if !slices.Equal(fake.events, []string{"purge", "purge"}) {
		t.Fatalf("thin events %v", fake.events)
	}

	if cmds := e.lvm.Commands(); len(cmds) != 0 {
		t.Fatalf("LVM ran on a lost space: %v", cmds)
	}
}

// The orphan sweep reads nothing of a lost space's LUN.
func TestSweepSkipsALostSpace(t *testing.T) {
	t.Parallel()

	e := lostEnv(t, newMapper())

	var space crdv1alpha1.SharedSpace

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &space)
	if err != nil {
		t.Fatal(err)
	}

	space.Spec.Lost = &crdv1alpha1.StorageLost{At: metav1.Now(), Requester: "CN=ops", Pool: self + "/san"}

	err = e.cli.Update(t.Context(), &space)
	if err != nil {
		t.Fatal(err)
	}

	err = e.att.Sweep(t.Context(), "san-a")
	if err != nil {
		t.Fatal(err)
	}

	if cmds := e.lvm.Commands(); len(cmds) != 0 {
		t.Fatalf("the sweep ran LVM on a lost space: %v", cmds)
	}
}

// docs/storage-pool-lost.md 4.2: a node reports what it still has of a
// lost space, by dm UUID and by the qsd records of the space's volumes,
// and takes its entry away once it has nothing; a space that is not lost
// gets no entry.
func TestReportLostLeftovers(t *testing.T) {
	t.Parallel()

	mapper := newMapper(
		dm.Device{Name: lvDevice, UUID: lvDMUUID, OpenCount: 1},
		dm.Device{Name: thin.DMName(rdName, 0), UUID: consumerDM},
		dm.Device{Name: "other", UUID: "LVM-newvguuidx"},
	)
	e := lostEnv(t, mapper)
	fake := &fakeThin{e: e, records: []string{thin.VDUSEName(rdName, 0), "blockstor-unrelated"}}
	e.att.Thin = fake

	report := func() []crdv1alpha1.SharedSpaceLeftover {
		t.Helper()

		if err := e.att.ReportLostLeftovers(t.Context()); err != nil {
			t.Fatal(err)
		}

		var space crdv1alpha1.SharedSpace
		if err := e.cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &space); err != nil {
			t.Fatal(err)
		}

		return space.Status.LostLeftovers
	}

	if got := report(); len(got) != 0 {
		t.Fatalf("a space that is not lost got leftovers: %+v", got)
	}

	markLost(t, e)

	got := report()
	want := crdv1alpha1.SharedSpaceLeftover{
		Node: self, Devices: []string{consumerDM, lvDMUUID}, VDUSE: []string{thin.VDUSEName(rdName, 0)},
	}

	if len(got) != 1 || !equality.Semantic.DeepEqual(got[0], want) {
		t.Fatalf("leftovers %+v, want %+v", got, want)
	}

	// The record went: the VDUSE device with it.
	fake.records = []string{"blockstor-unrelated"}

	if got := report(); len(got) != 1 || len(got[0].VDUSE) != 0 || len(got[0].Devices) != 2 {
		t.Fatalf("leftovers without the record: %+v", got)
	}

	mapper.devices = map[string]*dm.Device{}
	fake.records = nil

	if got := report(); len(got) != 0 {
		t.Fatalf("the entry stayed once nothing is left: %+v", got)
	}
}

func markLost(t *testing.T, e *env) {
	t.Helper()

	var space crdv1alpha1.SharedSpace

	if err := e.cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &space); err != nil {
		t.Fatal(err)
	}

	space.Spec.Lost = &crdv1alpha1.StorageLost{At: metav1.Now(), Requester: "CN=ops", Pool: self + "/san"}

	if err := e.cli.Update(t.Context(), &space); err != nil {
		t.Fatal(err)
	}
}

// docs/shared-lun-snapshots.md, the lost space: a closed LV device of a
// lost space, as a frozen layer mapped for a volume whose object is
// gone, is removed by the leftovers pass; an open one and a device of
// another VG are left.
func TestSweepLostRemovesClosedLayerDevices(t *testing.T) {
	t.Parallel()

	layerDev := dm.Device{Name: vg.DMName(vgName, "bsl_0000000a"), UUID: "LVM-vguuidlayeruuid"}
	mapper := newMapper(
		layerDev,
		dm.Device{Name: lvDevice, UUID: lvDMUUID, OpenCount: 1},
		dm.Device{Name: "other", UUID: "LVM-newvguuidx"},
	)
	e := lostEnv(t, mapper)
	e.att.Thin = &fakeThin{e: e}

	markLost(t, e)

	if err := e.att.ReportLostLeftovers(t.Context()); err != nil {
		t.Fatal(err)
	}

	devs, _ := mapper.List(t.Context())
	names := make([]string, 0, len(devs))

	for _, d := range devs {
		names = append(names, d.Name)
	}

	if slices.Contains(names, layerDev.Name) || !slices.Contains(names, lvDevice) || !slices.Contains(names, "other") {
		t.Fatalf("devices after the sweep: %v", names)
	}
}

// The teardown of a snapshotted volume drops its top and the frozen
// layers of its chain, found by the UUIDs their objects record.
func TestTearDownLostDropsTheChain(t *testing.T) {
	t.Parallel()

	topDev := dm.Device{Name: vg.DMName(vgName, layer.LVName("0000000c")), UUID: "LVM-vguuidtopuuid"}
	ownDev := dm.Device{Name: vg.DMName(vgName, lvName), UUID: lvDMUUID}
	// The frozen layer's device is found by the UUID its object records,
	// though its name is another LV's.
	layerDev := dm.Device{Name: vg.DMName(vgName, "renamed"), UUID: "LVM-vguuidlayeruuid", OpenCount: 1}
	mapper := newMapper(topDev, ownDev, layerDev)
	e := lostEnv(t, mapper)
	e.att.Thin = &fakeThin{e: e}

	frozen := &crdv1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: layer.ObjectName("san-a", "0000000a")},
		Spec:       crdv1alpha1.SharedLayerSpec{SharedSpaceID: "san-a", ID: "0000000a", LVName: layer.LVName("0000000a")},
	}
	if err := e.cli.Create(t.Context(), frozen); err != nil {
		t.Fatal(err)
	}

	frozen.Status.LVUUID = "layer-uuid"
	if err := e.cli.Status().Update(t.Context(), frozen); err != nil {
		t.Fatal(err)
	}

	var vol crdv1alpha1.SharedVolume
	if err := e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol); err != nil {
		t.Fatal(err)
	}

	vol.Spec.Top = &crdv1alpha1.SharedVolumeTop{ID: "0000000c", LVName: layer.LVName("0000000c"), PhysicalSizeKib: 4096}
	vol.Spec.Chain = []crdv1alpha1.SharedChainEntry{{Layer: frozen.Name, ID: "0000000a", LVName: layer.LVName("0000000a")}}

	if err := e.cli.Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	vol.Status.Top = &crdv1alpha1.SharedVolumeTopStatus{ID: "0000000c", LVUUID: "top-uuid"}
	if err := e.cli.Status().Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	markLost(t, e)

	done, err := e.att.TearDownLost(t.Context(), e.replica(t, self))
	if err != nil || done {
		t.Fatalf("first pass: done %v, %v", done, err)
	}

	if !slices.Contains(mapper.calls, "remove "+topDev.Name) || !slices.Contains(mapper.calls, "remove "+ownDev.Name) ||
		!slices.Contains(mapper.calls, "wipe "+layerDev.Name) {
		t.Fatalf("calls %v", mapper.calls)
	}

	mapper.close(layerDev.Name)

	done, err = e.att.TearDownLost(t.Context(), e.replica(t, self))
	if err != nil || !done {
		t.Fatalf("second pass: done %v, %v; calls %v", done, err, mapper.calls)
	}
}
