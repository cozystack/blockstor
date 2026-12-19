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

package coordinator

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

const (
	spaceID = "san-a"
	vgName  = "san_a"
	self    = "node-a"
)

type staticDevices []string

func (d staticDevices) Resolve(context.Context, []string) ([]string, error) { return d, nil }

func newClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()

	scheme := runtime.NewScheme()

	for _, add := range []func(*runtime.Scheme) error{crdv1alpha1.AddToScheme, corev1.AddToScheme} {
		err := add(scheme)
		if err != nil {
			t.Fatal(err)
		}
	}

	return fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&crdv1alpha1.SharedSpace{}, &crdv1alpha1.SharedVolume{}, &crdv1alpha1.SharedLayer{}).
		WithObjects(objs...).Build()
}

// initialised is a space whose VG exists on the fake.
func initialised(lvm *vg.Fake) *crdv1alpha1.SharedSpace {
	lvm.VGName = vgName
	lvm.UUID = "vg-uuid"
	lvm.SizeKib = 1 << 20

	return &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: spaceID},
		Spec:       crdv1alpha1.SharedSpaceSpec{VGName: vgName},
		Status: crdv1alpha1.SharedSpaceStatus{
			VGUUID: "vg-uuid", PVUUIDs: []string{"pv-uuid"},
			Coordinator: crdv1alpha1.SharedSpaceCoordinator{Node: self},
		},
	}
}

func volume(name string, mutate ...func(*crdv1alpha1.SharedVolume)) *crdv1alpha1.SharedVolume {
	vol := &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name, Finalizers: []string{crdv1alpha1.SharedVolumeFinalizer}},
		Spec: crdv1alpha1.SharedVolumeSpec{
			SharedSpaceID: spaceID, ResourceDefinition: name, Format: crdv1alpha1.SharedVolumeFormatRaw,
			VirtualSizeKib: 4096, PhysicalSizeKib: 4096,
		},
	}

	for _, m := range mutate {
		m(vol)
	}

	return vol
}

// leading is a coordinator whose holder deadline is fresh.
func leading(t *testing.T, cli client.Client, lvm vg.LVM) *Coordinator {
	t.Helper()

	return New(&Config{
		Node: self, SpaceID: spaceID, Client: cli, LVM: lvm, Devices: staticDevices{"/dev/sdb"},
		BackupDir: t.TempDir(), Keep: 3, Timings: DefaultTimings(), Log: logr.Discard(),
	}, renewedDeadline(DefaultTimings()))
}

// renewedDeadline is a holder's deadline renewed on a clock that stands
// still: a test's commands are allowed however long the test runs, as
// under a Lease renewed on time. A test of the deadline sets its own.
func renewedDeadline(timings Timings) *Deadline {
	at := time.Now()
	deadline := NewDeadline(timings.HolderDeadline)
	deadline.now = func() time.Time { return at }
	deadline.renewed(at)

	return deadline
}

func getVolume(t *testing.T, cli client.Client, name string) crdv1alpha1.SharedVolume {
	t.Helper()

	var vol crdv1alpha1.SharedVolume

	err := cli.Get(t.Context(), client.ObjectKey{Name: name}, &vol)
	if err != nil {
		t.Fatal(err)
	}

	return vol
}

func getSpace(t *testing.T, cli client.Client) crdv1alpha1.SharedSpace {
	t.Helper()

	var space crdv1alpha1.SharedSpace

	err := cli.Get(t.Context(), client.ObjectKey{Name: spaceID}, &space)
	if err != nil {
		t.Fatal(err)
	}

	return space
}

// activationCheck is the fake LVM with an assertion at activation: the
// LV is mapped only once the volume names this node in creatingNode (5.3).
type activationCheck struct {
	*vg.Fake

	t   *testing.T
	cli client.Client
}

//nolint:contextcheck // the assertion reads with the test's context
func (a *activationCheck) LVActivate(ctx context.Context, vgn string, devs []string, name string) error {
	vol := getVolume(a.t, a.cli, strings.TrimSuffix(strings.TrimSuffix(name, "_new"), "_00000"))
	if vol.Status.CreatingNode != self {
		a.t.Errorf("%s activated with creatingNode %q", name, vol.Status.CreatingNode)
	}

	return a.Fake.LVActivate(ctx, vgn, devs, name) //nolint:wrapcheck // the fake's own error
}

func TestCreateVolume(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	cli := newClient(t, initialised(lvm), volume("pvc-1"))
	c := leading(t, cli, &activationCheck{Fake: lvm, t: t, cli: cli})

	err := c.pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	vol := getVolume(t, cli, "pvc-1")
	if vol.Status.Phase != crdv1alpha1.SharedVolumePhaseReady || vol.Status.CreatingNode != "" ||
		vol.Status.LVUUID == "" || vol.Status.PhysicalSizeKib != 4096 {
		t.Fatalf("status %+v", vol.Status)
	}

	lv, ok := lvm.LV("pvc-1_00000")
	if !ok || lv.HasTag(vg.TagCreating) || !lv.HasTag("blockstor_rd:pvc-1") || lv.Active {
		t.Fatalf("lv %+v %v", lv, ok)
	}

	want := []string{"lvcreate pvc-1_00000_new 4096 " + vg.TagCreating, "lvrename pvc-1_00000_new pvc-1_00000"}
	if got := lvm.Writes(); len(got) != 3 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("writes %v", got)
	}

	space := getSpace(t, cli)
	if space.Status.VGSeqno != lvm.Seqno || space.Status.VGMetadataSHA256 == "" || space.Status.FreeCapacity != (1<<20)-4096 {
		t.Fatalf("space status %+v", space.Status)
	}
}

// A thin volume needs the blockstor-qsd pod on the coordinator's node to
// format its image; without one nothing is created.
func TestCreateQcow2IsNotServed(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	cli := newClient(t, initialised(lvm), volume("pvc-1", func(v *crdv1alpha1.SharedVolume) {
		v.Spec.Format = crdv1alpha1.SharedVolumeFormatQcow2
	}))

	_ = leading(t, cli, lvm).pass(t.Context())

	vol := getVolume(t, cli, "pvc-1")
	if len(lvm.Writes()) != 0 || !meta.IsStatusConditionFalse(vol.Status.Conditions, crdv1alpha1.SharedVolumeConditionCreated) {
		t.Fatalf("writes %v, status %+v", lvm.Writes(), vol.Status)
	}
}

// images records the formats and whether the LV was mapped for each.
type images struct {
	lvm    *vg.Fake
	got    []string
	mapped bool
}

func (i *images) Format(_ context.Context, path string, virtualBytes int64) error {
	i.got = append(i.got, fmt.Sprintf("%s %d", path, virtualBytes))
	lv, _ := i.lvm.LV("pvc-1_00000_new")
	i.mapped = lv.Active

	return nil
}

// 5.3: a thin volume's image is formatted on the mapped LV under its
// temporary name, after the wipe, with the volume's virtual size, at
// the initial physical size the controller chose.
func TestCreateQcow2(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	cli := newClient(t, initialised(lvm), volume("pvc-1", func(v *crdv1alpha1.SharedVolume) {
		v.Spec.Format = crdv1alpha1.SharedVolumeFormatQcow2
		v.Spec.VirtualSizeKib = 10 << 20
		v.Spec.PhysicalSizeKib = 4 << 20
		v.Spec.MaxPhysicalSizeKib = 11 << 20
	}))
	img := &images{lvm: lvm}
	c := leading(t, cli, lvm)
	c.cfg.Images = img

	err := c.pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	if len(img.got) != 1 || img.got[0] != fmt.Sprintf("/dev/%s/pvc-1_00000_new %d", vgName, int64(10)<<30) || !img.mapped {
		t.Fatalf("formats %v, mapped %v", img.got, img.mapped)
	}

	if !slices.Contains(lvm.Commands(), "wipefs /dev/"+vgName+"/pvc-1_00000_new") {
		t.Fatalf("commands %v", lvm.Commands())
	}

	vol := getVolume(t, cli, "pvc-1")
	lv, _ := lvm.LV("pvc-1_00000")

	if vol.Status.Phase != crdv1alpha1.SharedVolumePhaseReady || lv.SizeKib != 4<<20 || lv.Active ||
		!lv.HasTag(vg.TagFormatPrefix+"qcow2") {
		t.Fatalf("status %+v lv %+v", vol.Status, lv)
	}
}

// 5.3, 6.3: a thin volume grows to the largest size a writer asks for,
// never past maxPhysicalSizeKib.
func TestExtendFollowsRequests(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	space := initialised(lvm)
	lvm.SetLV(&vg.LVInfo{Name: "pvc-1_00000", UUID: "u", SizeKib: 4096})

	vol := volume("pvc-1", func(v *crdv1alpha1.SharedVolume) {
		v.Spec.Format = crdv1alpha1.SharedVolumeFormatQcow2
		v.Spec.MaxPhysicalSizeKib = 10240
	})
	vol.Status.Phase = crdv1alpha1.SharedVolumePhaseReady

	writer := func(node string, requested int64) *crdv1alpha1.Resource {
		return &crdv1alpha1.Resource{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-1." + node},
			Spec:       crdv1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-1", NodeName: node},
			Status: crdv1alpha1.ResourceStatus{Shared: []crdv1alpha1.ResourceSharedStatus{
				{VolumeNumber: 0, RequestedPhysicalSizeKib: requested},
			}},
		}
	}

	cli := newClient(t, space, vol, writer("n1", 8192))

	_ = leading(t, cli, lvm).pass(t.Context())

	if lv, _ := lvm.LV("pvc-1_00000"); lv.SizeKib != 8192 {
		t.Fatalf("lv %+v, want the writer's request", lv)
	}

	err := cli.Create(t.Context(), writer("n2", 1<<20))
	if err != nil {
		t.Fatal(err)
	}

	_ = leading(t, cli, lvm).pass(t.Context())

	if lv, _ := lvm.LV("pvc-1_00000"); lv.SizeKib != 10240 || getVolume(t, cli, "pvc-1").Status.PhysicalSizeKib != 10240 {
		t.Fatalf("lv %+v, want the cap", lv)
	}
}

// 10: a request the VG cannot meet leaves the space GrowthStarved until
// the space is there.
func TestGrowthStarved(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	space := initialised(lvm)
	lvm.SetLV(&vg.LVInfo{Name: "pvc-1_00000", UUID: "u", SizeKib: 4096})
	lvm.Fail = map[string]bool{"lvextend": true}

	vol := volume("pvc-1", func(v *crdv1alpha1.SharedVolume) {
		v.Spec.Format = crdv1alpha1.SharedVolumeFormatQcow2
		v.Spec.MaxPhysicalSizeKib = 4 << 20
	})
	vol.Status.Phase = crdv1alpha1.SharedVolumePhaseReady

	writer := &crdv1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-1.n1"},
		Spec:       crdv1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-1", NodeName: "n1"},
		Status: crdv1alpha1.ResourceStatus{Shared: []crdv1alpha1.ResourceSharedStatus{
			{VolumeNumber: 0, RequestedPhysicalSizeKib: 2 << 20},
		}},
	}

	cli := newClient(t, space, vol, writer)

	_ = leading(t, cli, lvm).pass(t.Context())

	if !meta.IsStatusConditionTrue(getSpace(t, cli).Status.Conditions, crdv1alpha1.SharedSpaceConditionGrowthStarved) {
		t.Fatalf("conditions %+v", getSpace(t, cli).Status.Conditions)
	}

	// The operator adds a PV: the extension goes through.
	lvm.SizeKib, lvm.Fail = 8<<20, nil

	_ = leading(t, cli, lvm).pass(t.Context())

	if !meta.IsStatusConditionFalse(getSpace(t, cli).Status.Conditions, crdv1alpha1.SharedSpaceConditionGrowthStarved) {
		t.Fatalf("still starved after the extension: %+v", getSpace(t, cli).Status.Conditions)
	}
}

// 4.3: a volume at its cap whose image has written past a fully
// allocated image is ImageFull; below the cap it is not.
func TestImageFull(t *testing.T) {
	t.Parallel()

	const virtualKib = 1 << 20 // 1 GiB

	capKib := thin.Cap(virtualKib<<10, 4<<20, 0) >> 10
	fullKib := thin.Measure(virtualKib<<10) >> 10

	for name, tc := range map[string]struct {
		lvKib, allocatedKib int64
		full                bool
	}{
		"below the cap":          {capKib - 4096, fullKib + 1024, false},
		"at the cap, no leaks":   {capKib, fullKib, false},
		"at the cap, with leaks": {capKib, fullKib + 1024, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			lvm := vg.NewFake()
			space := initialised(lvm)
			lvm.SetLV(&vg.LVInfo{Name: "pvc-1_00000", UUID: "u", SizeKib: tc.lvKib})

			vol := volume("pvc-1", func(v *crdv1alpha1.SharedVolume) {
				v.Spec.Format = crdv1alpha1.SharedVolumeFormatQcow2
				v.Spec.VirtualSizeKib = virtualKib
				v.Spec.PhysicalSizeKib = 4096
				v.Spec.MaxPhysicalSizeKib = capKib
			})
			vol.Status.Phase = crdv1alpha1.SharedVolumePhaseReady

			writer := &crdv1alpha1.Resource{
				ObjectMeta: metav1.ObjectMeta{Name: "pvc-1.n1"},
				Spec:       crdv1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-1", NodeName: "n1"},
				Status: crdv1alpha1.ResourceStatus{Shared: []crdv1alpha1.ResourceSharedStatus{
					{VolumeNumber: 0, AllocatedKib: tc.allocatedKib},
				}},
			}

			cli := newClient(t, space, vol, writer)

			_ = leading(t, cli, lvm).pass(t.Context())

			got := meta.FindStatusCondition(getVolume(t, cli, "pvc-1").Status.Conditions,
				crdv1alpha1.SharedVolumeConditionImageFull)
			if got == nil || (got.Status == metav1.ConditionTrue) != tc.full {
				t.Fatalf("ImageFull %+v, want %v", got, tc.full)
			}
		})
	}
}

// 5.3: a leftover of an interrupted create that another node may still map
// is kept; with creatingNode empty it is removed and the create redone.
func TestLeftoverFollowsRule2(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		creating string
		removed  bool
	}{
		"mapped by another node": {"node-b", false},
		"nobody mapping":         {"", true},
		"mapped by this node":    {self, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			lvm := vg.NewFake()
			space := initialised(lvm)
			lvm.SetLV(&vg.LVInfo{Name: "pvc-1_00000_new", UUID: "old", SizeKib: 4096, Tags: []string{vg.TagCreating}, Active: tc.creating == self})

			vol := volume("pvc-1")
			vol.Status.CreatingNode = tc.creating
			cli := newClient(t, space, vol)

			_ = leading(t, cli, lvm).pass(t.Context())

			removed := slices.Contains(lvm.Writes(), "lvremove pvc-1_00000_new")
			if removed != tc.removed {
				t.Fatalf("removed %v, writes %v", removed, lvm.Writes())
			}

			if ready := getVolume(t, cli, "pvc-1").Status.Phase == crdv1alpha1.SharedVolumePhaseReady; ready != tc.removed {
				t.Fatalf("ready %v", ready)
			}
		})
	}
}

// 5.3 rule 2: the LV goes only when nobody maps it.
func TestDeleteWaitsForAttachments(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		attach  crdv1alpha1.SharedVolumeAttach
		removed bool
	}{
		"attached":  {crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"node-b"}}, false},
		"releasing": {crdv1alpha1.SharedVolumeAttach{Epoch: 2, Releasing: []crdv1alpha1.SharedVolumeRelease{{Node: "node-b", SinceEpoch: 2}}}, false},
		"free":      {crdv1alpha1.SharedVolumeAttach{Epoch: 3}, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			lvm := vg.NewFake()
			space := initialised(lvm)
			lvm.SetLV(&vg.LVInfo{Name: "pvc-1_00000", UUID: "u", SizeKib: 4096})

			vol := volume("pvc-1", func(v *crdv1alpha1.SharedVolume) { v.Spec.Attach = tc.attach })
			vol.Status.Phase = crdv1alpha1.SharedVolumePhaseReady
			cli := newClient(t, space, vol)

			err := cli.Delete(t.Context(), vol)
			if err != nil {
				t.Fatal(err)
			}

			_ = leading(t, cli, lvm).pass(t.Context())

			_, present := lvm.LV("pvc-1_00000")
			got := getVolume(t, cli, "pvc-1")

			if present == tc.removed || meta.IsStatusConditionTrue(got.Status.Conditions, SharedVolumeConditionRemoved) != tc.removed {
				t.Fatalf("present %v, status %+v", present, got.Status)
			}
		})
	}
}

func TestExtendVolume(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	space := initialised(lvm)
	lvm.SetLV(&vg.LVInfo{Name: "pvc-1_00000", UUID: "u", SizeKib: 4096})

	vol := volume("pvc-1", func(v *crdv1alpha1.SharedVolume) { v.Spec.PhysicalSizeKib = 8192 })
	vol.Status.Phase = crdv1alpha1.SharedVolumePhaseReady
	cli := newClient(t, space, vol)

	_ = leading(t, cli, lvm).pass(t.Context())

	if lv, _ := lvm.LV("pvc-1_00000"); lv.SizeKib != 8192 || getVolume(t, cli, "pvc-1").Status.PhysicalSizeKib != 8192 {
		t.Fatalf("lv %+v", lv)
	}
}

// 5.2: a write by somebody else between two of the coordinator's writes
// stops all writes with MetadataConsistent=False; once the on-disk text
// matches the recorded hash again the condition clears and writes resume.
func TestMetadataCheckIsFailStop(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	cli := newClient(t, initialised(lvm), volume("pvc-1"))
	c := leading(t, cli, lvm)

	err := c.pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	lvm.Extra = "\tsecond-writer = 1\n"

	err = cli.Create(t.Context(), volume("pvc-2"))
	if err != nil {
		t.Fatal(err)
	}

	before := len(lvm.Writes())

	_ = c.pass(t.Context())
	_ = c.pass(t.Context())

	space := getSpace(t, cli)
	if !meta.IsStatusConditionFalse(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionMetadataConsistent) {
		t.Fatalf("conditions %+v", space.Status.Conditions)
	}

	// The stop shows in CoordinatorReady with a reason of its own, not as
	// a takeover in progress; the message names the recorded copy and
	// both ways out, since restoring would undo an own write (D58).
	ready := meta.FindStatusCondition(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionCoordinatorReady)
	if ready == nil || ready.Status != metav1.ConditionFalse || ready.Reason != ReasonMetadataChanged {
		t.Fatalf("CoordinatorReady %+v", ready)
	}

	msg := meta.FindStatusCondition(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionMetadataConsistent).Message
	recorded := "vg-" + strconv.FormatInt(space.Status.VGSeqno, 10) + ".vg on node " + self
	if !strings.Contains(msg, recorded) || !strings.Contains(msg, "recording the on-disk seqno and hash") {
		t.Fatalf("message %q does not name %s and both ways out", msg, recorded)
	}

	if len(lvm.Writes()) != before {
		t.Fatalf("wrote after the metadata changed: %v", lvm.Writes()[before:])
	}

	lvm.Extra = ""

	_ = c.pass(t.Context())

	space = getSpace(t, cli)
	if !meta.IsStatusConditionTrue(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionMetadataConsistent) ||
		getVolume(t, cli, "pvc-2").Status.Phase != crdv1alpha1.SharedVolumePhaseReady {
		t.Fatalf("not resumed: %+v", space.Status.Conditions)
	}
}

// 5.2: a command starts only when the holder's own deadline leaves room
// for its timeout.
func TestNoWriteWithoutDeadline(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	cli := newClient(t, initialised(lvm), volume("pvc-1"))
	c := leading(t, cli, lvm)
	c.deadline = NewDeadline(c.cfg.Timings.HolderDeadline)
	c.deadline.renewed(time.Now().Add(-c.cfg.Timings.HolderDeadline + c.cfg.Timings.CommandTimeout/2))

	err := c.pass(t.Context())
	if !errors.Is(err, ErrDeadline) || len(lvm.Writes()) != 0 {
		t.Fatalf("err %v, writes %v", err, lvm.Writes())
	}
}

// 5.2: a copy per write under <dir>/<id>/vg-<seqno>.vg, the newest Keep,
// and the marker of the directory (D61).
func TestMetadataCopies(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	cli := newClient(t, initialised(lvm), volume("pvc-1"), volume("pvc-2"))
	c := leading(t, cli, lvm)

	_ = c.pass(t.Context())

	entries, err := os.ReadDir(filepath.Join(c.cfg.BackupDir, spaceID))
	if err != nil {
		t.Fatal(err)
	}

	copies := 0

	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "vg-") {
			copies++
		}
	}

	newest := filepath.Join(c.cfg.BackupDir, spaceID, "vg-"+strconv.FormatInt(lvm.Seqno, 10)+".vg")
	if copies != c.cfg.Keep {
		t.Fatalf("%d copies, want %d", copies, c.cfg.Keep)
	}

	// D61: the directory carries the marker that tells it from anything
	// else kept under the root.
	if id, ok := RecordDirID(filepath.Join(c.cfg.BackupDir, spaceID)); !ok || id != spaceID {
		t.Fatalf("marker %q %v, want %s", id, ok, spaceID)
	}

	text, err := os.ReadFile(newest)
	if err != nil || !strings.HasPrefix(string(text), vgName+" {") {
		t.Fatalf("newest copy %q: %v", text, err)
	}
}

// D55: the coordinator never creates the volume group. A space with no
// adopted volume group yet, even one carrying the claim annotations an
// earlier build wrote for `ps cdp`, is left alone: nothing runs on the
// LUN and the status is not touched.
func TestCoordinatorNeverInitializes(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	lvm.Signatures["/dev/sdb"] = ""
	space := &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: spaceID, Annotations: map[string]string{
			"blockstor.org/initialize-node":   self,
			"blockstor.org/initialize-device": "/dev/sdb",
		}},
		Spec: crdv1alpha1.SharedSpaceSpec{VGName: vgName},
		Status: crdv1alpha1.SharedSpaceStatus{
			PVUUIDs: []string{"pv-uuid"}, Coordinator: crdv1alpha1.SharedSpaceCoordinator{Node: self},
		},
	}
	cli := newClient(t, space)

	err := leading(t, cli, lvm).pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	if len(lvm.Writes()) != 0 {
		t.Fatalf("wrote %v to the LUN", lvm.Writes())
	}

	if got := getSpace(t, cli); got.Status.VGUUID != "" {
		t.Fatalf("status %+v", got.Status)
	}
}

// D30: a new holder claims the role only when coordinator.node is empty or
// names itself.
func TestClaimNeedsEvidence(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		holder  string
		claimed bool
	}{
		"empty":   {"", true},
		"itself":  {self, true},
		"another": {"node-b", false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			space := initialised(vg.NewFake())
			space.Status.Coordinator.Node = tc.holder
			cli := newClient(t, space)

			claimed, previous, err := leading(t, cli, vg.NewFake()).claim(t.Context())
			if err != nil || claimed != tc.claimed || (!claimed && previous != tc.holder) {
				t.Fatalf("claimed %v, previous %q, %v", claimed, previous, err)
			}

			if got := getSpace(t, cli).Status.Coordinator.Node; claimed && got != self || !claimed && got != tc.holder {
				t.Fatalf("coordinator.node %q", got)
			}
		})
	}
}

type busy struct{ busy bool }

func (b busy) LVMBusy([]string) (bool, string, error) { return b.busy, "123: lvcreate san_a", nil }

// D30: a node that is back clears the field itself only when no LVM command
// on the space is alive on the host.
func TestReleaseStale(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		busy    bool
		cleared bool
	}{
		"idle": {false, true},
		"busy": {true, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			lvm := vg.NewFake()
			space := initialised(lvm)
			space.Status.Coordinator.Node = self
			lvm.SetLV(&vg.LVInfo{Name: "pvc-1_00000_new", Active: true})

			vol := volume("pvc-1")
			vol.Status.CreatingNode = self
			cli := newClient(t, space, vol)
			cfg := leading(t, cli, lvm).cfg

			err := ReleaseStale(t.Context(), &cfg, busy{tc.busy})
			if (err == nil) != tc.cleared {
				t.Fatalf("err %v", err)
			}

			lv, _ := lvm.LV("pvc-1_00000_new")
			if got := getSpace(t, cli).Status.Coordinator.Node; (got == "") != tc.cleared ||
				(getVolume(t, cli, "pvc-1").Status.CreatingNode == "") != tc.cleared || lv.Active == tc.cleared {
				t.Fatalf("coordinator.node %q, lv %+v", got, lv)
			}
		})
	}
}

func TestHostProcesses(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	for pid, argv := range map[string]string{
		"1":    "/sbin/init\x00",
		"200":  "/usr/sbin/lvcreate\x00--config\x00x\x00san_b\x00",
		"self": "ignored\x00",
	} {
		_ = os.MkdirAll(filepath.Join(root, pid), 0o700)
		_ = os.WriteFile(filepath.Join(root, pid, "cmdline"), []byte(argv), 0o600)
	}

	procs := HostProcesses{Root: root}

	if b, _, err := procs.LVMBusy([]string{"san_a"}); b || err != nil {
		t.Fatalf("busy on san_a: %v %v", b, err)
	}

	if b, which, _ := procs.LVMBusy([]string{"san_b"}); !b || !strings.HasPrefix(which, "200:") {
		t.Fatalf("not busy on san_b: %q", which)
	}
}

// A term that lost the role does not record: the recorded hash stays the
// one the current coordinator wrote, so the check catches a late write.
func TestRecordOnlyByTheCoordinator(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	space := initialised(lvm)
	space.Status.Coordinator.Node = "node-b"
	space.Status.VGMetadataSHA256 = "recorded-by-node-b"
	cli := newClient(t, space)

	_, err := leading(t, cli, lvm).record(t.Context(), space, []string{"/dev/sdb"})
	if !errors.Is(err, ErrNotRecorded) {
		t.Fatalf("record without the role: %v", err)
	}

	if got := getSpace(t, cli).Status.VGMetadataSHA256; got != "recorded-by-node-b" {
		t.Fatalf("recorded %q over node-b's", got)
	}

	// B7: the caller's copy keeps the record the space holds; a copy
	// that moved on would make the next check mistake this node's own
	// write for a foreign one, or a foreign one for this node's.
	if space.Status.VGMetadataSHA256 != "recorded-by-node-b" {
		t.Fatalf("local copy moved to %q though nothing was recorded", space.Status.VGMetadataSHA256)
	}
}

// clearCoordinator empties status.coordinator, as a status write under an
// older CRD schema did on the stand (B7).
func clearCoordinator(t *testing.T, cli client.Client) {
	t.Helper()

	space := getSpace(t, cli)
	space.Status.Coordinator = crdv1alpha1.SharedSpaceCoordinator{}

	err := cli.Status().Update(t.Context(), &space)
	if err != nil {
		t.Fatal(err)
	}
}

// B7: status.coordinator lost mid-term is written again before the next
// write, so the write is recorded and the pass after it does not take it
// for a foreign one.
func TestTheCoordinatorIsReassertedEveryPass(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	cli := newClient(t, initialised(lvm), volume("pvc-1"), blockstorNode(self))
	c := leading(t, cli, lvm)

	err := c.pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	clearCoordinator(t, cli)

	for _, name := range []string{"pvc-2", "pvc-3"} {
		err = cli.Create(t.Context(), volume(name))
		if err != nil {
			t.Fatal(err)
		}

		err = c.pass(t.Context())
		if err != nil {
			t.Fatalf("pass for %s: %v", name, err)
		}
	}

	space := getSpace(t, cli)
	if space.Status.Coordinator.Node != self || space.Status.VGSeqno != lvm.Seqno ||
		meta.IsStatusConditionFalse(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionMetadataConsistent) {
		t.Fatalf("coordinator %q, recorded seqno %d of %d, conditions %+v",
			space.Status.Coordinator.Node, space.Status.VGSeqno, lvm.Seqno, space.Status.Conditions)
	}

	if getVolume(t, cli, "pvc-3").Status.Phase != crdv1alpha1.SharedVolumePhaseReady {
		t.Fatal("pvc-3 not created")
	}
}

// A coordinator.node naming another node while this one holds the Lease
// stops the pass before anything is written.
func TestAnotherCoordinatorStopsThePass(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	space := initialised(lvm)
	space.Status.Coordinator.Node = "node-b"
	cli := newClient(t, space, volume("pvc-1"), blockstorNode(self))

	err := leading(t, cli, lvm).pass(t.Context())
	if !errors.Is(err, ErrCoordinatorTaken) || len(lvm.Writes()) != 0 {
		t.Fatalf("err %v, writes %v", err, lvm.Writes())
	}

	if got := getSpace(t, cli).Status.Coordinator.Node; got != "node-b" {
		t.Fatalf("coordinator.node overwritten with %q", got)
	}
}

// The controller empties coordinator.node when it fences this node (9.2);
// a coordinator still holding the Lease does not write it back, on a
// space without reservations too, where nothing else would stop it.
func TestAFencedCoordinatorDoesNotReassert(t *testing.T) {
	t.Parallel()

	cases := map[string]func(*crdv1alpha1.SharedSpace) []client.Object{
		"tainted": func(*crdv1alpha1.SharedSpace) []client.Object {
			return []client.Object{blockstorNode(self), taintedNode(self)}
		},
		"node object gone": func(*crdv1alpha1.SharedSpace) []client.Object { return nil },
		"member fenced": func(space *crdv1alpha1.SharedSpace) []client.Object {
			space.Spec.Members = []crdv1alpha1.SharedSpaceMember{{Node: self, KeyEpoch: 2, Fenced: true}}

			return []client.Object{blockstorNode(self)}
		},
	}

	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			lvm := vg.NewFake()
			space := initialised(lvm)
			space.Status.Coordinator.Node = ""
			objs := append(setup(space), space, volume("pvc-1"))
			cli := newClient(t, objs...)

			err := leading(t, cli, lvm).pass(t.Context())
			if !errors.Is(err, ErrFencedSelf) || len(lvm.Writes()) != 0 {
				t.Fatalf("err %v, writes %v", err, lvm.Writes())
			}

			if got := getSpace(t, cli).Status.Coordinator.Node; got != "" {
				t.Fatalf("coordinator.node written back as %q", got)
			}
		})
	}
}

// unrecordedWrite has the coordinator write once while status.coordinator
// is empty, so the write's record fails, as on the stand (B7).
func unrecordedWrite(t *testing.T, cli client.Client, lvm *vg.Fake, c *Coordinator) {
	t.Helper()

	clearCoordinator(t, cli)

	space := getSpace(t, cli)

	err := c.write(t.Context(), &space, []string{"/dev/sdb"}, "lvcreate pvc-own_00000", func(ctx context.Context) error {
		return lvm.LVCreate(ctx, vgName, nil, "pvc-own_00000", 4096, nil)
	})
	if !errors.Is(err, ErrNotRecorded) {
		t.Fatalf("write without coordinator.node: %v", err)
	}
}

// B7: a write whose record failed is this node's own; the next pass
// proves it from the pending note (the record checked before the command,
// the metadata read after it) and records it instead of stopping, also
// when an earlier pass already stopped the space for it.
func TestAnUnrecordedOwnWriteIsRecordedLater(t *testing.T) {
	t.Parallel()

	for _, stopped := range []bool{false, true} {
		t.Run(fmt.Sprintf("stopped=%v", stopped), func(t *testing.T) {
			t.Parallel()

			lvm := vg.NewFake()
			cli := newClient(t, initialised(lvm), volume("pvc-1"), blockstorNode(self))
			c := leading(t, cli, lvm)

			err := c.pass(t.Context())
			if err != nil {
				t.Fatal(err)
			}

			unrecordedWrite(t, cli, lvm, c)

			if stopped {
				c.setCondition(t.Context(), crdv1alpha1.SharedSpaceConditionMetadataConsistent,
					metav1.ConditionFalse, "MetadataChanged", "test")
			}

			err = cli.Create(t.Context(), volume("pvc-2"))
			if err != nil {
				t.Fatal(err)
			}

			_ = c.pass(t.Context())

			// The write of the next pass proves its predecessor itself:
			// no stop, not even for one pass.
			if !stopped && meta.IsStatusConditionFalse(getSpace(t, cli).Status.Conditions,
				crdv1alpha1.SharedSpaceConditionMetadataConsistent) {
				t.Fatal("the space stopped for this node's own write")
			}

			_ = c.pass(t.Context())

			space := getSpace(t, cli)
			if space.Status.VGSeqno != lvm.Seqno ||
				meta.IsStatusConditionFalse(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionMetadataConsistent) ||
				getVolume(t, cli, "pvc-2").Status.Phase != crdv1alpha1.SharedVolumePhaseReady {
				t.Fatalf("recorded seqno %d of %d, conditions %+v",
					space.Status.VGSeqno, lvm.Seqno, space.Status.Conditions)
			}

			_, err = os.Stat(c.pendingPath())
			if !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("pending note left: %v", err)
			}
		})
	}
}

// refusingClient refuses every status write that changes vgSeqno while
// refuse is set, as the admission policy of the stand did (13.2).
func refusingClient(t *testing.T, refuse *atomic.Bool, objs ...client.Object) client.Client {
	t.Helper()

	scheme := runtime.NewScheme()

	for _, add := range []func(*runtime.Scheme) error{crdv1alpha1.AddToScheme, corev1.AddToScheme} {
		err := add(scheme)
		if err != nil {
			t.Fatal(err)
		}
	}

	return fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&crdv1alpha1.SharedSpace{}, &crdv1alpha1.SharedVolume{}, &crdv1alpha1.SharedLayer{}).
		WithObjects(objs...).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cli client.Client, sub string, obj client.Object,
				opts ...client.SubResourceUpdateOption,
			) error {
				if space, ok := obj.(*crdv1alpha1.SharedSpace); ok && refuse.Load() {
					var stored crdv1alpha1.SharedSpace

					err := cli.Get(ctx, client.ObjectKeyFromObject(space), &stored)
					if err == nil && stored.Status.VGSeqno != space.Status.VGSeqno {
						return errRefused
					}
				}

				return cli.SubResource(sub).Update(ctx, obj, opts...)
			},
		}).Build()
}

var errRefused = errors.New("admission webhook denied the request: vgSeqno is frozen")

// D58, stand 13.2: while the space refuses the record of the
// coordinator's own write, the space waits with MetadataConsistent
// Unknown, reason RecordPending, never False "MetadataChanged", and
// nothing else is written; once the record goes through, writes resume.
// Every metadata command leaves a log line with its LV and seqnos.
func TestARefusedRecordWaitsWithoutAStop(t *testing.T) {
	t.Parallel()

	var refuse atomic.Bool

	lvm := vg.NewFake()
	cli := refusingClient(t, &refuse, initialised(lvm), volume("pvc-1"), blockstorNode(self))
	c := leading(t, cli, lvm)

	var out strings.Builder

	c.cfg.Log = funcr.New(func(prefix, args string) { out.WriteString(prefix + " " + args + "\n") }, funcr.Options{})

	err := c.pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	refuse.Store(true)

	// Two volumes: the second one's write in the same pass meets the
	// first one's pending record.
	for _, name := range []string{"pvc-2", "pvc-3"} {
		err = cli.Create(t.Context(), volume(name))
		if err != nil {
			t.Fatal(err)
		}
	}

	_ = c.pass(t.Context())

	writes := len(lvm.Writes())

	_ = c.pass(t.Context())
	_ = c.pass(t.Context())

	space := getSpace(t, cli)
	consistent := meta.FindStatusCondition(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionMetadataConsistent)
	ready := meta.FindStatusCondition(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionCoordinatorReady)

	if consistent == nil || consistent.Status != metav1.ConditionUnknown || consistent.Reason != ReasonRecordPending ||
		!strings.Contains(consistent.Message, "do not restore") {
		t.Fatalf("MetadataConsistent %+v", consistent)
	}

	if ready == nil || ready.Status != metav1.ConditionFalse || ready.Reason != ReasonRecordPending {
		t.Fatalf("CoordinatorReady %+v", ready)
	}

	if len(lvm.Writes()) != writes {
		t.Fatalf("wrote while the record was pending: %v", lvm.Writes()[writes:])
	}

	if strings.Contains(out.String(), "writes stopped") {
		t.Fatalf("logged a foreign change:\n%s", out.String())
	}

	refuse.Store(false)

	_ = c.pass(t.Context())
	_ = c.pass(t.Context())

	space = getSpace(t, cli)
	if !meta.IsStatusConditionTrue(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionMetadataConsistent) ||
		space.Status.VGSeqno != lvm.Seqno || getVolume(t, cli, "pvc-2").Status.Phase != crdv1alpha1.SharedVolumePhaseReady {
		t.Fatalf("not resumed: seqno %d of %d, %+v", space.Status.VGSeqno, lvm.Seqno, space.Status.Conditions)
	}

	for _, line := range []string{
		`"msg"="metadata command" "space"="` + spaceID + `" "command"="lvcreate pvc-2_00000_new"`,
		`"msg"="the record of this node's own write was refused; it stays pending"`,
		`"msg"="recorded this node's own write whose record had failed"`,
		`"command"="lvrename pvc-2_00000_new pvc-2_00000"`,
	} {
		if !strings.Contains(out.String(), line) {
			t.Errorf("no log line %s in\n%s", line, out.String())
		}
	}
}

// A foreign write on top of an own write whose record is pending is a
// stop like any other: the note no longer matches the disk.
func TestAForeignWriteDuringARefusedRecordStops(t *testing.T) {
	t.Parallel()

	var refuse atomic.Bool

	lvm := vg.NewFake()
	cli := refusingClient(t, &refuse, initialised(lvm), volume("pvc-1"), blockstorNode(self))
	c := leading(t, cli, lvm)

	err := c.pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	refuse.Store(true)

	err = cli.Create(t.Context(), volume("pvc-2"))
	if err != nil {
		t.Fatal(err)
	}

	_ = c.pass(t.Context())

	lvm.Extra = "\tsecond-writer = 1\n"

	_ = c.pass(t.Context())

	space := getSpace(t, cli)

	cond := meta.FindStatusCondition(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionMetadataConsistent)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != ReasonMetadataChanged {
		t.Fatalf("MetadataConsistent %+v", cond)
	}

	// The copy to restore a foreign change from is the recorded one, not
	// the newest, which holds this node's own unrecorded write.
	if recorded := "vg-" + strconv.FormatInt(space.Status.VGSeqno, 10) + ".vg"; !strings.Contains(cond.Message, recorded) {
		t.Fatalf("message %q does not name %s", cond.Message, recorded)
	}
}

// The pending note proves a write only against the record it was checked
// against: a record that moved on since, by anyone, is not this node's to
// overwrite, and the space stops.
func TestAPendingNoteNeedsItsBaseRecord(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	cli := newClient(t, initialised(lvm), volume("pvc-1"), blockstorNode(self))
	c := leading(t, cli, lvm)

	err := c.pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	unrecordedWrite(t, cli, lvm, c)

	space := getSpace(t, cli)
	space.Status.VGSeqno = 1
	space.Status.VGMetadataSHA256 = "recorded-by-someone-else"

	err = cli.Status().Update(t.Context(), &space)
	if err != nil {
		t.Fatal(err)
	}

	err = cli.Create(t.Context(), volume("pvc-2"))
	if err != nil {
		t.Fatal(err)
	}

	_ = c.pass(t.Context())

	space = getSpace(t, cli)
	if !meta.IsStatusConditionFalse(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionMetadataConsistent) ||
		space.Status.VGMetadataSHA256 != "recorded-by-someone-else" {
		t.Fatalf("recorded %q, conditions %+v", space.Status.VGMetadataSHA256, space.Status.Conditions)
	}
}

// The pending note proves only the exact metadata this node read after
// its command: a foreign write on top of it still stops the space.
func TestAPendingNoteDoesNotCoverAForeignWrite(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	cli := newClient(t, initialised(lvm), volume("pvc-1"), blockstorNode(self))
	c := leading(t, cli, lvm)

	err := c.pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	recorded := getSpace(t, cli).Status.VGSeqno

	unrecordedWrite(t, cli, lvm, c)

	lvm.Extra = "\tsecond-writer = 1\n"

	err = cli.Create(t.Context(), volume("pvc-2"))
	if err != nil {
		t.Fatal(err)
	}

	before := len(lvm.Writes())

	_ = c.pass(t.Context())
	_ = c.pass(t.Context())

	space := getSpace(t, cli)
	if !meta.IsStatusConditionFalse(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionMetadataConsistent) ||
		space.Status.VGSeqno != recorded || len(lvm.Writes()) != before {
		t.Fatalf("recorded seqno %d (was %d), conditions %+v, writes %v",
			space.Status.VGSeqno, recorded, space.Status.Conditions, lvm.Writes()[before:])
	}
}

// A term that ends while its command runs stops after the command: it
// neither records nor goes on with the operation.
func TestWriteStopsWhenTheTermEnds(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	space := initialised(lvm)
	cli := newClient(t, space)
	c := leading(t, cli, lvm)

	ctx, cancel := context.WithCancel(t.Context())

	err := c.write(ctx, space, []string{"/dev/sdb"}, "lvcreate late", func(cmdCtx context.Context) error {
		cancel()

		return lvm.LVCreate(context.WithoutCancel(cmdCtx), vgName, nil, "late", 1, nil)
	})
	if !errors.Is(err, ErrTermEnded) {
		t.Fatalf("err %v", err)
	}

	if got := getSpace(t, cli).Status.VGMetadataSHA256; got != "" {
		t.Fatalf("recorded %q after the term ended", got)
	}
}

// unopenable is a LUN whose reservation commands cannot be sent.
type unopenable struct{}

func (unopenable) Open(string) (reservation.Device, error) {
	return nil, errors.New("no such device") //nolint:err113 // test
}

// m14 of the holistic review r1: on a space enforced in spec, a pass
// whose reservation step fails writes no metadata, even when the status
// lost its Enabled state (9.5).
func TestAnEnforcedSpaceWritesNothingWithoutItsReservation(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	space := initialised(lvm)
	space.Spec.ReservationsEnforced = true
	cli := newClient(t, space, volume("pvc-1"))
	c := leading(t, cli, lvm)
	c.cfg.Reservations = unopenable{}

	if err := c.pass(t.Context()); err == nil || len(lvm.Writes()) != 0 {
		t.Fatalf("pass %v, writes %v; want the pass failed before any write", err, lvm.Writes())
	}
}

// docs/storage-pool-lost.md 4.2: a coordinator of a lost space runs no
// LVM command, neither a read nor the lvremove of a deleted volume, and
// says why.
func TestALostSpaceIsNotCoordinated(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	space := initialised(lvm)
	space.Spec.Lost = &crdv1alpha1.StorageLost{At: metav1.Now(), Requester: "CN=ops", Pool: self + "/san"}
	lvm.SetLV(&vg.LVInfo{Name: "pvc-1_00000", UUID: "u", SizeKib: 4096})

	vol := volume("pvc-1")
	vol.Status.Phase = crdv1alpha1.SharedVolumePhaseReady
	cli := newClient(t, space, vol)

	if err := cli.Delete(t.Context(), vol); err != nil {
		t.Fatal(err)
	}

	if err := leading(t, cli, lvm).pass(t.Context()); err != nil {
		t.Fatal(err)
	}

	if cmds := lvm.Commands(); len(cmds) != 0 {
		t.Fatalf("LVM ran on a lost space: %v", cmds)
	}

	cond := meta.FindStatusCondition(getSpace(t, cli).Status.Conditions, crdv1alpha1.SharedSpaceConditionCoordinatorReady)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "StorageLost" {
		t.Fatalf("condition %+v", cond)
	}
}

// A space with no recorded metadata yet says so in MetadataConsistent,
// Unknown with reason NoRecordYet, rather than having no condition; the
// first recorded command turns it True.
func TestASpaceWithoutARecordSaysSo(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	cli := newClient(t, initialised(lvm), blockstorNode(self))
	c := leading(t, cli, lvm)

	for range 2 {
		err := c.pass(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		space := getSpace(t, cli)

		cond := meta.FindStatusCondition(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionMetadataConsistent)
		if cond == nil || cond.Status != metav1.ConditionUnknown || cond.Reason != ReasonNoRecordYet {
			t.Fatalf("no record: MetadataConsistent %+v", cond)
		}
	}

	err := cli.Create(t.Context(), volume("pvc-1"))
	if err != nil {
		t.Fatal(err)
	}

	for range 2 {
		err = c.pass(t.Context())
		if err != nil {
			t.Fatal(err)
		}
	}

	space := getSpace(t, cli)
	if space.Status.VGMetadataSHA256 == "" {
		t.Fatal("the write was not recorded")
	}

	cond := meta.FindStatusCondition(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionMetadataConsistent)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != reasonMatches {
		t.Fatalf("recorded: MetadataConsistent %+v", cond)
	}

	// An operator who clears the record is shown the space as unrecorded
	// again within the coordinator's term.
	space.Status.VGSeqno = 0
	space.Status.VGMetadataSHA256 = ""

	err = cli.Status().Update(t.Context(), &space)
	if err != nil {
		t.Fatal(err)
	}

	err = c.pass(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	space = getSpace(t, cli)

	cond = meta.FindStatusCondition(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionMetadataConsistent)
	if cond == nil || cond.Status != metav1.ConditionUnknown || cond.Reason != ReasonNoRecordYet {
		t.Fatalf("record cleared: MetadataConsistent %+v", cond)
	}
}
