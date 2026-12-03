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
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// Processes tells whether an LVM command that touches a volume group is
// alive anywhere on this host.
type Processes interface {
	// LVMBusy reports a live LVM process whose arguments name any of
	// words (the VG, its devices), and its PID and command line.
	LVMBusy(words []string) (bool, string, error)
}

// lvmTools are the LVM commands, by the name they run under.
//
//nolint:gochecknoglobals // a fixed table
var lvmTools = []string{
	"lvm", "lvcreate", "lvremove", "lvextend", "lvresize", "lvreduce", "lvrename", "lvchange", "lvconvert",
	"vgcreate", "vgchange", "vgextend", "vgreduce", "vgremove", "vgrename", "vgcfgbackup", "vgcfgrestore",
	"vgs", "lvs", "pvs", "vgscan", "lvscan", "pvscan", "pvcreate", "pvremove", "pvchange", "pvmove", "pvresize",
}

// HostProcesses reads /proc of the host PID namespace the satellite runs
// in (hostPID). It looks at every process, not the satellite's children:
// an lvm blocked in the kernel outlives the container that started it.
type HostProcesses struct {
	// Root is /proc; tests point it at a directory of their own.
	Root string
}

// LVMBusy implements Processes.
func (h HostProcesses) LVMBusy(words []string) (bool, string, error) {
	root := h.Root
	if root == "" {
		root = "/proc"
	}

	entries, err := os.ReadDir(root)
	if err != nil {
		return false, "", fmt.Errorf("list processes: %w", err)
	}

	for _, entry := range entries {
		if strings.TrimLeft(entry.Name(), "0123456789") != "" {
			continue
		}

		raw, err := os.ReadFile(filepath.Join(root, entry.Name(), "cmdline"))
		if err != nil || len(raw) == 0 {
			continue // gone, or a kernel thread
		}

		argv := strings.Split(string(bytes.TrimRight(raw, "\x00")), "\x00")
		if !slices.Contains(lvmTools, filepath.Base(argv[0])) {
			continue
		}

		for _, arg := range argv[1:] {
			for _, word := range words {
				if word != "" && strings.Contains(arg, word) {
					return true, entry.Name() + ": " + strings.Join(argv, " "), nil
				}
			}
		}
	}

	return false, "", nil
}

// errBusy keeps the field while an LVM process of the space is alive.
var errBusy = errors.New("an LVM command on the space is still alive on this node")

// ReleaseStale is the second way out of D30's freeze: a node named in
// coordinator.node that is back and is not coordinating the space clears
// the field itself, once no LVM command touching that VG is alive on the
// host. After a reboot that is trivially true. It also hands back the
// volumes it was creating (5.3): it deactivates their temporary LV here
// and clears creatingNode, so the coordinator may remove the leftover.
// The caller runs it only for spaces this node is not coordinating.
func ReleaseStale(ctx context.Context, cfg *Config, procs Processes) error {
	var space crdv1alpha1.SharedSpace

	err := cfg.Client.Get(ctx, client.ObjectKey{Name: cfg.SpaceID}, &space)
	if err != nil {
		return client.IgnoreNotFound(err) //nolint:wrapcheck // the client's error
	}

	devs := []string(nil)
	if len(space.Status.PVUUIDs) > 0 {
		devs, _ = cfg.Devices.Resolve(ctx, space.Status.PVUUIDs)
	}

	words := append([]string{space.Spec.VGName, space.Annotations[crdv1alpha1.SharedSpaceInitDeviceAnnotation]}, devs...)

	busy, which, err := procs.LVMBusy(words)
	if err != nil {
		return err //nolint:wrapcheck // already names what failed
	}

	if busy {
		return fmt.Errorf("%w: %s", errBusy, which)
	}

	err = releaseCreating(ctx, cfg, &space, devs)
	if err != nil {
		return err
	}

	if !strings.EqualFold(space.Status.Coordinator.Node, cfg.Node) {
		return nil
	}

	c := New(cfg, NewDeadline(0))

	return c.updateSpace(ctx, func(fresh *crdv1alpha1.SharedSpace) bool {
		if !strings.EqualFold(fresh.Status.Coordinator.Node, cfg.Node) {
			return false
		}

		fresh.Status.Coordinator = crdv1alpha1.SharedSpaceCoordinator{}
		meta.SetStatusCondition(&fresh.Status.Conditions, metav1.Condition{
			Type: crdv1alpha1.SharedSpaceConditionCoordinatorReady, Status: metav1.ConditionFalse,
			Reason: "PreviousReleased", Message: cfg.Node + " is back with no LVM command on the space alive",
		})

		return true
	})
}

// releaseCreating deactivates, on this node, the temporary LV of every
// volume whose creatingNode names it, and clears the field.
func releaseCreating(ctx context.Context, cfg *Config, space *crdv1alpha1.SharedSpace, devs []string) error {
	var list crdv1alpha1.SharedVolumeList

	err := cfg.Client.List(ctx, &list)
	if err != nil {
		return fmt.Errorf("list shared volumes: %w", err)
	}

	c := New(cfg, NewDeadline(0))

	for i := range list.Items {
		vol := &list.Items[i]
		if vol.Spec.SharedSpaceID != space.Name || !strings.EqualFold(vol.Status.CreatingNode, cfg.Node) {
			continue
		}

		if len(devs) == 0 {
			return fmt.Errorf("release the create of %s: %w", vol.Name, vg.ErrNoDevices)
		}

		name := vg.CreatingLVName(vol.Spec.ResourceDefinition, vol.Spec.VolumeNumber)

		err = cfg.LVM.LVDeactivate(ctx, space.Spec.VGName, devs, name)
		if err != nil {
			return fmt.Errorf("deactivate %s: %w", name, err)
		}

		err = c.setVolume(ctx, vol, func(status *crdv1alpha1.SharedVolumeStatus) { status.CreatingNode = "" })
		if err != nil {
			return err
		}
	}

	return nil
}
