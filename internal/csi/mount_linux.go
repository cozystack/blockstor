// SPDX-License-Identifier: Apache-2.0

package csi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/moby/sys/mountinfo"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	publishDirectory = "plugins/kubernetes.io/csi/volumeDevices/publish"
	privateDirectory = 0o700
)

var errRelativeDirectory = errors.New("kubelet root and state directory must be absolute")

type mountTarget struct {
	absolute string
	relative string
}

type mountRecord struct {
	Target   string `json:"target"`
	Device   uint64 `json:"device"`
	ReadOnly bool   `json:"readOnly"`
}

type blockMounts struct {
	kubeletRoot string
	stateDir    string
	mu          sync.Mutex
}

func newBlockMounts(kubeletRoot, stateDir string) (*blockMounts, error) {
	if !filepath.IsAbs(kubeletRoot) || !filepath.IsAbs(stateDir) {
		return nil, errRelativeDirectory
	}

	err := os.MkdirAll(stateDir, privateDirectory)
	if err != nil {
		return nil, fmt.Errorf("create CSI mount state directory: %w", err)
	}

	return &blockMounts{kubeletRoot: filepath.Clean(kubeletRoot), stateDir: filepath.Clean(stateDir)}, nil
}

func (s *blockMounts) target(path string) (mountTarget, error) {
	prefix := filepath.Join(s.kubeletRoot, publishDirectory) + string(filepath.Separator)
	relative, ok := strings.CutPrefix(path, prefix)
	volume, pod, split := strings.Cut(relative, "/")

	if !ok || !split || len(validation.IsDNS1123Subdomain(volume)) != 0 || len(validation.IsDNS1123Subdomain(pod)) != 0 {
		return mountTarget{}, rpcError(codes.InvalidArgument, "target must be a kubelet CSI raw-block publish path")
	}

	return mountTarget{absolute: path, relative: filepath.Join(publishDirectory, volume, pod)}, nil
}

func (s *blockMounts) publish(volumeHandle, source string, target mountTarget, readOnly bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	device, err := os.OpenFile(source, unix.O_PATH, 0)
	if err != nil {
		return status.Errorf(codes.Unavailable, "open LVM device: %v", err)
	}
	defer device.Close()

	identity, err := blockDeviceID(device)
	if err != nil {
		return err
	}

	record, err := s.readRecord(volumeHandle)
	if err != nil {
		return err
	}

	current, err := currentMount(target.absolute)
	if err != nil {
		return err
	}

	if record != nil && (record.Target != target.relative || record.ReadOnly != readOnly) {
		return rpcError(codes.FailedPrecondition, "volume is already published at a different target or with a different access mode")
	}

	if current != nil {
		if record == nil || record.Device != identity {
			return rpcError(codes.FailedPrecondition, "target is occupied by a mount this volume does not own")
		}

		return s.confirmMount(target, current, *record)
	}

	if record == nil {
		err = s.requireAbsent(target)
		if err != nil {
			return err
		}
	}

	// Record ownership before creating the target or mounting, so a retry
	// after a crash can check the existing file or mount before using it.
	err = s.writeRecord(volumeHandle, mountRecord{Target: target.relative, Device: identity, ReadOnly: readOnly})
	if err != nil {
		return err
	}

	return s.bindDevice(device, target, readOnly)
}

func (s *blockMounts) requireAbsent(target mountTarget) error {
	file, err := s.openTarget(target, unix.O_PATH)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}

	if err != nil {
		return status.Errorf(codes.Internal, "check publish target: %v", err)
	}

	defer file.Close()

	return rpcError(codes.FailedPrecondition, "target file already exists without CSI ownership")
}

func (s *blockMounts) bindDevice(device *os.File, target mountTarget, readOnly bool) error {
	file, err := s.openTarget(target, unix.O_CREAT|unix.O_EXCL|unix.O_WRONLY)
	if errors.Is(err, fs.ErrExist) {
		file, err = s.openTarget(target, unix.O_PATH)
	}

	if err != nil {
		return status.Errorf(codes.Internal, "open publish target: %v", err)
	}

	defer file.Close()

	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return rpcError(codes.FailedPrecondition, "publish target is not a regular file")
	}

	err = unix.Mount(fdPath(device), fdPath(file), "", unix.MS_BIND, "")
	if err != nil {
		return status.Errorf(codes.Internal, "bind-mount the block device: %v", err)
	}

	if readOnly {
		return s.remountReadOnly(target)
	}

	return nil
}

func (s *blockMounts) confirmMount(target mountTarget, current *mountinfo.Info, record mountRecord) error {
	file, err := s.openTarget(target, unix.O_PATH)
	if err != nil {
		return status.Errorf(codes.Internal, "open mounted target: %v", err)
	}

	defer file.Close()

	device, err := blockDeviceID(file)
	if err != nil || device != record.Device {
		return rpcError(codes.FailedPrecondition, "the target mount is not the recorded block device")
	}

	readOnly := strings.Contains(","+current.Options+",", ",ro,")
	if record.ReadOnly && !readOnly {
		return s.remountReadOnly(target)
	}

	if !record.ReadOnly && readOnly {
		return rpcError(codes.FailedPrecondition, "the device is already mounted read-only")
	}

	return nil
}

func (s *blockMounts) remountReadOnly(target mountTarget) error {
	file, err := s.openTarget(target, unix.O_PATH)
	if err != nil {
		return status.Errorf(codes.Internal, "open target for read-only remount: %v", err)
	}
	defer file.Close()

	// Change only the read-only attribute. A bind remount would have to
	// copy all existing mount flags, including restrictions on the source.
	attr := unix.MountAttr{Attr_set: unix.MOUNT_ATTR_RDONLY}

	err = unix.MountSetattr(int(file.Fd()), "", unix.AT_EMPTY_PATH, &attr) //nolint:gosec // the descriptor is a valid Linux int
	if err != nil {
		return status.Errorf(codes.Internal, "remount the block device read-only: %v", err)
	}

	return nil
}

func (s *blockMounts) unpublish(volumeHandle string, target mountTarget) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	record, err := s.readRecord(volumeHandle)
	if err != nil {
		return err
	}

	current, err := currentMount(target.absolute)
	if err != nil {
		return err
	}

	if record == nil || record.Target != target.relative {
		if current != nil {
			return rpcError(codes.FailedPrecondition, "refusing to unmount a target this volume does not own")
		}

		return nil
	}

	if current != nil {
		err = s.unmountDevice(target, record.Device)
		if err != nil {
			return err
		}
	}

	return s.removeTarget(volumeHandle, target)
}

func (s *blockMounts) unmountDevice(target mountTarget, device uint64) error {
	file, err := s.openTarget(target, unix.O_PATH)
	if err != nil {
		return status.Errorf(codes.Internal, "open target for unmount: %v", err)
	}

	identity, err := blockDeviceID(file)
	// Release the descriptor on the bind mount before unmounting it.
	_ = file.Close()

	if err != nil || identity != device {
		return rpcError(codes.FailedPrecondition, "refusing to unmount a different device")
	}

	err = unix.Unmount(target.absolute, unix.UMOUNT_NOFOLLOW)
	if err != nil {
		return status.Errorf(codes.Internal, "unmount the block device: %v", err)
	}

	return nil
}

func (s *blockMounts) removeTarget(volumeHandle string, target mountTarget) error {
	root, err := os.OpenRoot(s.kubeletRoot)
	if err != nil {
		return status.Errorf(codes.Internal, "open kubelet root: %v", err)
	}
	defer root.Close()

	info, err := root.Lstat(target.relative)
	if err == nil {
		if !info.Mode().IsRegular() {
			return rpcError(codes.FailedPrecondition, "refusing to unlink a non-regular publish target")
		}

		err = root.Remove(target.relative)
	}

	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return status.Errorf(codes.Internal, "remove publish target: %v", err)
	}

	err = os.Remove(filepath.Join(s.stateDir, volumeHandle))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return status.Errorf(codes.Internal, "remove publish record: %v", err)
	}

	return nil
}

func (s *blockMounts) openTarget(target mountTarget, flags uint64) (*os.File, error) {
	root, err := os.Open(s.kubeletRoot)
	if err != nil {
		return nil, fmt.Errorf("open kubelet root: %w", err)
	}
	defer root.Close()

	how := unix.OpenHow{
		Flags:   flags | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS,
	}
	if flags&unix.O_CREAT != 0 {
		how.Mode = 0o600
	}

	fd, err := unix.Openat2(int(root.Fd()), target.relative, &how) //nolint:gosec // the descriptor is a valid Linux int
	if err != nil {
		return nil, fmt.Errorf("open kubelet publish target: %w", err)
	}

	return os.NewFile(uintptr(fd), target.absolute), nil //nolint:gosec // Openat2 returned a non-negative descriptor
}

func (s *blockMounts) readRecord(id string) (*mountRecord, error) {
	data, err := os.ReadFile(filepath.Join(s.stateDir, id))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil //nolint:nilnil // Absence is an expected result for a new or unpublished volume.
	}

	if err != nil {
		return nil, status.Errorf(codes.Internal, "read publish record: %v", err)
	}

	var record mountRecord

	err = json.Unmarshal(data, &record)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "decode publish record: %v", err)
	}

	return &record, nil
}

func (s *blockMounts) writeRecord(volumeHandle string, record mountRecord) error {
	file, err := os.CreateTemp(s.stateDir, "publish-*")
	if err != nil {
		return status.Errorf(codes.Internal, "create publish record: %v", err)
	}
	defer os.Remove(file.Name())

	writeErr := json.NewEncoder(file).Encode(record)
	closeErr := file.Close()

	err = errors.Join(writeErr, closeErr)
	if err != nil {
		return status.Errorf(codes.Internal, "write publish record: %v", err)
	}

	err = os.Rename(file.Name(), filepath.Join(s.stateDir, volumeHandle))
	if err != nil {
		return status.Errorf(codes.Internal, "commit publish record: %v", err)
	}

	return nil
}

func currentMount(target string) (*mountinfo.Info, error) {
	mounts, err := mountinfo.GetMounts(func(info *mountinfo.Info) (bool, bool) {
		return info.Mountpoint != target, false
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "read mountinfo: %v", err)
	}

	switch len(mounts) {
	case 0:
		return nil, nil //nolint:nilnil // An absent mount is normal before publish and after unpublish.
	case 1:
		return mounts[0], nil
	default:
		return nil, rpcError(codes.FailedPrecondition, "more than one mount exists at the target")
	}
}

func blockDeviceID(file *os.File) (uint64, error) {
	var info unix.Stat_t

	err := unix.Fstat(int(file.Fd()), &info) //nolint:gosec // the descriptor is a valid Linux int
	if err != nil {
		return 0, status.Errorf(codes.Internal, "stat block device: %v", err)
	}

	if info.Mode&unix.S_IFMT != unix.S_IFBLK {
		return 0, rpcError(codes.FailedPrecondition, "device path does not identify a block device")
	}

	return info.Rdev, nil
}

func fdPath(file *os.File) string {
	return "/proc/self/fd/" + strconv.FormatUint(uint64(file.Fd()), 10)
}
