// SPDX-License-Identifier: Apache-2.0

package csi

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/types"

	blockstor "github.com/cozystack/blockstor/api/v1alpha1"
)

func TestPublishRejectsNonBlockDevice(t *testing.T) {
	t.Parallel()

	mounts, target := testMounts(t)
	id := testVolumeID()
	regular := filepath.Join(t.TempDir(), "not-a-device")
	if err := os.WriteFile(regular, []byte("keep this file"), 0o600); err != nil {
		t.Fatal(err)
	}

	err := mounts.publish(id, regular, target)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("publishing a regular file got %v", err)
	}

	if _, err := os.Stat(target.absolute); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("unexpected change to publish target: %v", err)
	}
}

func TestUnpublishOnlyRemovesRecordedTarget(t *testing.T) {
	t.Parallel()

	mounts, target := testMounts(t)
	id := testVolumeID()

	if err := os.WriteFile(target.absolute, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	if err := mounts.unpublish(id, target); err != nil {
		t.Fatal(err)
	}

	if _, err := os.Stat(target.absolute); err != nil {
		t.Fatalf("unpublish removed an unrecorded target: %v", err)
	}

	if err := mounts.writeRecord(id, mountRecord{Target: target.relative}); err != nil {
		t.Fatal(err)
	}

	for range 2 {
		if err := mounts.unpublish(id, target); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := os.Stat(target.absolute); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("owned target was not removed: %v", err)
	}
}

func TestMountTargetsStayInsideTheKubeletPublishTree(t *testing.T) {
	t.Parallel()

	mounts, _ := testMounts(t)
	publishRoot := filepath.Join(mounts.kubeletRoot, publishDirectory)

	if _, err := mounts.target(publishRoot + "/../escape"); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("target path traversal got %v", err)
	}

	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(publishRoot, "symlink")); err != nil {
		t.Fatal(err)
	}

	target, err := mounts.target(filepath.Join(publishRoot, "symlink", "pod-uid"))
	if err != nil {
		t.Fatal(err)
	}

	if file, err := mounts.openTarget(target, unix.O_CREAT|unix.O_EXCL|unix.O_WRONLY); err == nil {
		_ = file.Close()
		t.Fatalf("symlinked publish directory got %v", err)
	}

	if _, err := os.Stat(filepath.Join(outside, "pod-uid")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("publish modified the directory outside kubelet: %v", err)
	}
}

// Run in a private mount namespace so this test never alters host mounts.
func TestBindMountSyscalls(t *testing.T) {
	if os.Getenv("BLOCKSTOR_CSI_TEST_MOUNTS") != "1" {
		t.Skip("run with BLOCKSTOR_CSI_TEST_MOUNTS=1 in a private mount namespace")
	}

	mounts, target := testMounts(t)
	source, err := os.CreateTemp(t.TempDir(), "source")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = source.Close() })

	if _, err := source.WriteString("mount payload"); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = unix.Unmount(target.absolute, unix.UMOUNT_NOFOLLOW) })

	if err := mounts.bindDevice(source, target); err != nil {
		t.Fatal(err)
	}

	got, err := os.ReadFile(target.absolute)
	if err != nil || string(got) != "mount payload" {
		t.Fatalf("read bind mount got %q, %v", got, err)
	}

	if err := os.WriteFile(target.absolute, []byte("updated payload"), 0o600); err != nil {
		t.Fatal(err)
	}

	got, err = os.ReadFile(source.Name())
	if err != nil || string(got) != "updated payload" {
		t.Fatalf("source did not receive the bind mount write: %q, %v", got, err)
	}

	if err := unix.Unmount(target.absolute, unix.UMOUNT_NOFOLLOW); err != nil {
		t.Fatal(err)
	}
}

func testMounts(t *testing.T) (*blockMounts, mountTarget) {
	t.Helper()

	root := t.TempDir()
	path := filepath.Join(root, publishDirectory, "pvc-test", "pod-uid")

	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}

	mounts, err := newBlockMounts(root, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	target, err := mounts.target(path)
	if err != nil {
		t.Fatal(err)
	}

	return mounts, target
}

func testVolumeID() string {
	var definition blockstor.ResourceDefinition

	definition.Name = definitionName("test-volume")
	definition.UID = types.UID("b6acddc7-e321-4efb-8603-67004d12d7de")

	return volumeID(&definition)
}
