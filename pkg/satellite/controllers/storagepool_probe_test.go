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

package controllers_test

import (
	"context"
	"io"
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/drbd"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/satellite"
	"github.com/cozystack/blockstor/pkg/satellite/controllers"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// vgsExec answers vgs with vgs, and every other command with nothing.
type vgsExec struct{ vgs string }

func (e vgsExec) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	return e.RunWithStdin(ctx, nil, name, args...)
}

func (e vgsExec) RunWithStdin(_ context.Context, _ io.Reader, name string, _ ...string) ([]byte, error) {
	if name == "vgs" {
		return []byte(e.vgs), nil
	}

	return nil, nil
}

type probeHost struct {
	dm    []satellite.DMDevice
	zvols []string
	loops []string
}

func (h probeHost) DMDevices(context.Context) ([]satellite.DMDevice, error) { return h.dm, nil }

func (h probeHost) ZVols(context.Context, string) ([]string, error) { return h.zvols, nil }

func (h probeHost) LoopFiles(context.Context) ([]string, error) { return h.loops, nil }

type kernelStates []drbd.KernelResource

func (k kernelStates) KernelStatus(context.Context) ([]drbd.KernelResource, error) { return k, nil }

func probedPool(kind, token string, props map[string]string) *blockstoriov1alpha1.StoragePool {
	return &blockstoriov1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{
			Name: "lvm.n1", Finalizers: []string{controllers.StoragePoolFinalizer},
			Annotations: map[string]string{blockstoriov1alpha1.AnnotationProbeRequested: token},
		},
		Spec: blockstoriov1alpha1.StoragePoolSpec{NodeName: "n1", PoolName: "lvm", ProviderKind: kind, Props: props},
	}
}

func poolReplica(name, pool string) *blockstoriov1alpha1.Resource {
	return &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: naming.Key(name) + ".n1"},
		Spec:       blockstoriov1alpha1.ResourceSpec{ResourceDefinitionName: name, NodeName: "n1", StoragePool: pool},
	}
}

func runProbe(t *testing.T, cfg controllers.Config, objs ...client.Object) *blockstoriov1alpha1.PoolProbe {
	t.Helper()

	cli := fake.NewClientBuilder().WithScheme(newStoragePoolScheme(t)).
		WithStatusSubresource(&blockstoriov1alpha1.StoragePool{}).WithObjects(objs...).Build()

	cfg.NodeName = "n1"
	cfg.Apply = newSatelliteReconcilerForTests()
	reconciler := &controllers.StoragePoolReconciler{Client: cli, Config: cfg}

	_, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "lvm.n1"}})
	if err != nil {
		t.Fatal(err)
	}

	var got blockstoriov1alpha1.StoragePool
	if err := cli.Get(t.Context(), client.ObjectKey{Name: "lvm.n1"}, &got); err != nil {
		t.Fatal(err)
	}

	return got.Status.Probe
}

// docs/storage-pool-lost.md 4.4: a local pool's probe reports whether
// its backing answers, and what of it is still active on the node: the
// VG's device-mapper devices and the DRBD volumes of the pool whose disk
// is still attached. Diskless and Failed volumes are not a disk there.
// A replica is matched to its DRBD resource by name key, whatever the
// spelling of the definition's name.
func TestALocalProbeReportsTheBackingAndWhatIsActive(t *testing.T) {
	t.Parallel()

	props := map[string]string{"StorDriver/LvmVg": "vg-a"}
	host := probeHost{dm: []satellite.DMDevice{
		{Name: "vg--a-r1_00000", UUID: "LVM-x"},
		{Name: "vg--ab-other", UUID: "LVM-y"},
		{Name: "other-lv", UUID: "LVM-z"},
	}}
	kernel := kernelStates{
		{Name: "r1", Devices: []drbd.KernelDevice{{Volume: 0, DiskState: "UpToDate"}}},
		{Name: "r2", Devices: []drbd.KernelDevice{{Volume: 0, DiskState: "Diskless"}}},
		{Name: "r3", Devices: []drbd.KernelDevice{{Volume: 0, DiskState: "Failed"}}},
		{Name: "r4", Devices: []drbd.KernelDevice{{Volume: 0, DiskState: "UpToDate"}}},
		{Name: "r5", Devices: []drbd.KernelDevice{{Volume: 0, DiskState: "UpToDate"}}},
		{Name: "R6", Devices: []drbd.KernelDevice{{Volume: 0, DiskState: "UpToDate"}}},
	}

	for name, tc := range map[string]struct {
		vgs     string
		present bool
	}{
		"gone":    {"", false},
		"present": {"100|50", true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			probe := runProbe(t, controllers.Config{Exec: vgsExec{tc.vgs}, ProbeHost: host, KernelStatus: kernel},
				probedPool(apiv1.StoragePoolKindLVM, "tok", props),
				poolReplica("r1", "lvm"), poolReplica("r2", "lvm"), poolReplica("r3", "lvm"), poolReplica("r4", "other"),
				poolReplica("R5", "lvm"), poolReplica("r6", "lvm"))

			if probe == nil || probe.Token != "tok" || probe.ObservedAt.IsZero() || probe.Unknown != "" {
				t.Fatalf("probe %+v", probe)
			}

			if probe.BackingPresent != tc.present {
				t.Fatalf("backing present %v, want %v", probe.BackingPresent, tc.present)
			}

			want := []string{
				"device-mapper device vg--a-r1_00000", "DRBD volume r1/0 is UpToDate", "DRBD volume r5/0 is UpToDate",
				"DRBD volume R6/0 is UpToDate",
			}
			if !slices.Equal(probe.Active, want) {
				t.Fatalf("active %q, want %q", probe.Active, want)
			}
		})
	}
}

// 4.4: a probe answers a token once; the same token is not probed again.
func TestAProbeAnswersATokenOnce(t *testing.T) {
	t.Parallel()

	pool := probedPool(apiv1.StoragePoolKindLVM, "tok", map[string]string{"StorDriver/LvmVg": "vg"})
	pool.Status.Probe = &blockstoriov1alpha1.PoolProbe{Token: "tok", Unknown: "old answer"}

	probe := runProbe(t, controllers.Config{Exec: vgsExec{}, ProbeHost: probeHost{}, KernelStatus: kernelStates{}}, pool)
	if probe == nil || probe.Unknown != "old answer" {
		t.Fatalf("the answered token was probed again: %+v", probe)
	}
}

type freshDevices struct {
	lunDevices

	found map[string][]string
	stuck []string
}

func (d freshDevices) ScanFresh(context.Context) (map[string][]string, []string, error) {
	return d.found, d.stuck, nil
}

// 4.2, 4.4: a shared pool's probe reads the PV labels afresh. The space's
// VG on its recorded PVs is present; no recorded PV is absent; a label
// read that does not return is unknown. The node's device-mapper devices
// of the space are found by dm UUID, dashes removed, whatever their name.
func TestASharedProbeReadsTheLabelsAfresh(t *testing.T) {
	t.Parallel()

	const vgUUID = "abcd-ef01"

	host := probeHost{dm: []satellite.DMDevice{
		{Name: "san_a-pvc1", UUID: "LVM-abcdef01lvuuid1"},
		{Name: "bs-pvc2", UUID: "BSQ-abcdef01-lvuuid2"},
		{Name: "san_a-new", UUID: "LVM-99999999lvuuid3"},
		{Name: "bs-noid", UUID: ""},
	}}

	for name, tc := range map[string]struct {
		devs    freshDevices
		present bool
		unknown bool
	}{
		"present": {devs: freshDevices{found: map[string][]string{"pv-uuid": {"/dev/sdb"}}}, present: true},
		"absent":  {devs: freshDevices{found: map[string][]string{"new-pv": {"/dev/sdc"}}}},
		"hanging": {devs: freshDevices{found: map[string][]string{}, stuck: []string{"/dev/sdd"}}, unknown: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			pool := probedPool(apiv1.StoragePoolKindSharedLVM, "tok", map[string]string{"StorDriver/LvmVg": "san_a"})
			pool.Spec.SharedSpaceID = "san-a"
			space := &blockstoriov1alpha1.SharedSpace{
				ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
				Spec:       blockstoriov1alpha1.SharedSpaceSpec{VGName: "san_a"},
				Status:     blockstoriov1alpha1.SharedSpaceStatus{VGUUID: vgUUID, PVUUIDs: []string{"pv-uuid"}},
			}

			lvm := vg.NewFake()
			lvm.VGName, lvm.UUID = "san_a", vgUUID

			probe := runProbe(t, controllers.Config{
				Exec: vgsExec{}, ProbeHost: host, SharedLVM: lvm, SharedDevices: tc.devs,
			}, pool, space)

			if probe == nil || probe.BackingPresent != tc.present || (probe.Unknown != "") != tc.unknown {
				t.Fatalf("probe %+v", probe)
			}

			// A label read that hangs is told apart from every other
			// unknown, so that `sp lost` says what to wait for.
			if tc.unknown && !strings.HasPrefix(probe.Unknown, blockstoriov1alpha1.ProbeHangs+"the PV label read of [/dev/sdd]") {
				t.Fatalf("a hanging label read answers %q", probe.Unknown)
			}

			want := []string{"device-mapper device san_a-pvc1", "device-mapper device bs-pvc2"}
			if !slices.Equal(probe.Active, want) {
				t.Fatalf("active %q, want %q", probe.Active, want)
			}

			if tc.present && !strings.EqualFold(probe.VGUUID, vgUUID) {
				t.Fatalf("vgUUID %q", probe.VGUUID)
			}
		})
	}
}

// 4.2: a resolver that cannot read the labels afresh answers unknown,
// never a remembered device.
func TestASharedProbeWithoutAFreshReadIsUnknown(t *testing.T) {
	t.Parallel()

	pool := probedPool(apiv1.StoragePoolKindSharedLVM, "tok", map[string]string{"StorDriver/LvmVg": "san_a"})
	pool.Spec.SharedSpaceID = "san-a"
	space := &blockstoriov1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
		Spec:       blockstoriov1alpha1.SharedSpaceSpec{VGName: "san_a"},
		Status:     blockstoriov1alpha1.SharedSpaceStatus{VGUUID: "u", PVUUIDs: []string{"pv-uuid"}},
	}

	probe := runProbe(t, controllers.Config{
		Exec: vgsExec{}, ProbeHost: probeHost{}, SharedLVM: vg.NewFake(), SharedDevices: lunDevices{"pv-uuid": "/dev/sdb"},
	}, pool, space)

	if probe == nil || probe.Unknown == "" || probe.BackingPresent {
		t.Fatalf("probe %+v", probe)
	}
}

func TestSpaceOwnsDMUUIDRemovesTheDashes(t *testing.T) {
	t.Parallel()

	for uuid, want := range map[string]bool{
		"LVM-abcdef01lv":      true,
		"BSQ-abcdef01-lv":     true,
		"LVM-abcd-ef01lv":     false,
		"BSQ-abcdef0":         false,
		"mpath-abcdef01":      false,
		"CRYPT-LUKS2-abcdef0": false,
	} {
		if got := controllers.SpaceOwnsDMUUID(uuid, "abcd-ef01"); got != want {
			t.Errorf("%s: %v, want %v", uuid, got, want)
		}
	}

	if controllers.SpaceOwnsDMUUID("LVM-", "") {
		t.Error("an empty VG UUID owns devices")
	}
}
