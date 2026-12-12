// SPDX-License-Identifier: Apache-2.0

package controllers_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/go-logr/logr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/satellite/controllers"
	"github.com/cozystack/blockstor/pkg/storage"
	"github.com/cozystack/blockstor/pkg/uevent"
)

// docs/shared-lun-qcow2.md 9.2, R1: the VDUSE disk of a qcow2 volume
// (vdc, the disk of vDPA device bsq-pvc) and its partitions are skipped
// before any probe; a host virtio disk (vdb) is probed as before. A
// probe of vdc would be a request that takes the image from the node
// that runs the VM; FakeExec fails on it as an unexpected command.
func TestScanOnceSkipsQcow2VolumeDisks(t *testing.T) {
	t.Parallel()

	sys := t.TempDir()

	err := os.MkdirAll(filepath.Join(sys, "bus/vdpa/devices/bsq-pvc/virtio3/block/vdc"), 0o755)
	if err != nil {
		t.Fatal(err)
	}

	cli := fake.NewClientBuilder().
		WithScheme(newStoragePoolScheme(t)).
		WithStatusSubresource(&blockstoriov1alpha1.PhysicalDevice{}).
		Build()

	row := func(kname, majmin, typ string) string {
		return `NAME="` + kname + `" KNAME="` + kname + `" MAJ:MIN="` + majmin +
			`" SIZE="10737418240" FSTYPE="" TYPE="` + typ +
			`" MOUNTPOINT="" WWN="" MODEL="" SERIAL="" ROTA="0" TRAN=""`
	}

	fx := storage.NewFakeExec()
	fx.Expect(lsblkCmdLine, storage.FakeResponse{Stdout: []byte(
		row("vdb", "252:16", "disk") + "\n" + row("vdc", "252:32", "disk") + "\n" + row("vdc1", "252:33", "part") + "\n")})
	fx.Expect("drbdmeta 0 v09 /dev/vdb internal dump-md", storage.FakeResponse{Err: errNoDRBDMeta})
	fx.Expect("wipefs -n /dev/vdb", storage.FakeResponse{Stdout: []byte("")})
	fx.Expect(pvsCmdLine, storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("zpool list -PHv", storage.FakeResponse{Stdout: []byte("")})

	runnable := &controllers.PhysicalDeviceDiscoveryRunnable{Client: cli, Exec: fx, NodeName: "n1", SysRoot: sys}

	err = controllers.ScanOnceForTest(t.Context(), runnable, logr.Discard())
	if err != nil {
		t.Fatalf("scanOnce: %v", err)
	}

	var list blockstoriov1alpha1.PhysicalDeviceList

	err = cli.List(t.Context(), &list, client.MatchingLabels{blockstoriov1alpha1.PhysicalDeviceLabelNode: "n1"})
	if err != nil {
		t.Fatal(err)
	}

	got := indexByKName(list.Items)
	if got["vdc"] != nil || got["vdb"] == nil {
		t.Fatalf("published %v", got)
	}
}

// The uevents of a qcow2 volume's devices do not bring a rescan: every
// handover of an image sends some.
func TestDiscoveryIgnoresQcow2VolumeEvents(t *testing.T) {
	t.Parallel()

	in := make(chan uevent.Event, 3)
	in <- uevent.Event{Action: "change", Kernel: "vdc", Devpath: "/devices/virtual/vduse/bsq-pvc/bsq-pvc/virtio3/block/vdc"}
	in <- uevent.Event{Action: "add", Kernel: "sdb", Devpath: "/devices/pci0000:00/host1/block/sdb"}
	close(in)

	var got []string
	for event := range controllers.OwnEventsForTest(t.Context(), t.TempDir(), in) {
		got = append(got, event.Kernel)
	}

	if len(got) != 1 || got[0] != "sdb" {
		t.Fatalf("passed %v", got)
	}
}
