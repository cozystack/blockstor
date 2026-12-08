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

package attacher

import (
	"context"
	"errors"
	"fmt"
	"strings"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/effectiveprops"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
	"github.com/cozystack/blockstor/pkg/store"
)

// Runner runs a command on the node; storage.Exec is one.
type Runner interface {
	Run(ctx context.Context, name string, args ...string) ([]byte, error)
}

// The properties a filesystem volume carries, as for a local volume.
const (
	fsTypeProp       = "FileSystem/Type"
	fsMkfsParamsProp = "FileSystem/MkfsParams"
)

// blkid answers 2 for "nothing found", and the same for a path that does
// not exist or whose reads fail, so a "nothing found" is believed only
// after the start of the device read back with O_DIRECT.
const (
	blkidNothingFound      = 2
	blkidErrorMarker       = "blkid: error:"
	signatureReadBackBytes = "1M"
)

// errFormatUnknown refuses mkfs on a device the probe could not prove
// empty.
var errFormatUnknown = errors.New("blkid cannot tell whether the device carries data")

type probed int

const (
	probedUnknown probed = iota
	probedEmpty
	probedFilesystem
)

// format is the counterpart for a shared volume of the auto-mkfs a local
// STORAGE-only volume gets (runStorageOnlyMkfs): a volume that carries
// FileSystem/Type is formatted once, before its device is first reported,
// so linstor-csi finds a filesystem to mount. A raw volume is formatted
// on its LV, while nobody has the LV open; a qcow2 volume on its
// consumer's device (formatThin).
//
// One node formats, and only once:
//
//   - only a volume created empty: never one restored or cloned from a
//     snapshot, whose definition carries the restore marker until the
//     restore is finished, and whose qcow2 SharedVolume carries the
//     layer it was restored from for good (take.LabelRestoredFrom);
//   - only the node that holds the volume alone, with nobody letting go,
//     and while the device is not open. A second consumer is never the
//     first holder and never formats;
//   - not when any replica of the definition carries
//     FilesystemFormatted, which the formatting node writes once every
//     filesystem volume of its replica carries one;
//   - only when blkid reads the device as empty: a device that carries a
//     filesystem is adopted, one the probe cannot read is refused and
//     asked again on the next pass.
func (a *Attacher) format(ctx context.Context, res *crdv1alpha1.Resource, sp *space, vol *crdv1alpha1.SharedVolume,
	logical vg.LVInfo, vn int32,
) error {
	if logical.Open {
		return nil
	}

	return a.formatDevice(ctx, res, vol, vn, "/dev/"+sp.vgName+"/"+logical.Name)
}

// formatThin is format for a qcow2 volume. Its LV holds the image and
// is always open, by the daemon; the filesystem belongs on the consumer's
// device, the export of the image, and mkfs writes through the daemon
// into the image, which grows under the growth loop like any write. So
// it formats only on the writer, while the image daemon serves the device
// under the permit (thin.Usage.Serving), runs the recorded graph, which
// the pod confirmed (keepThin checks it first, formatThin again), and
// nobody has the device open.
//
// As for a raw volume, the device is reported only once it carries its
// filesystem: only a replica that has not reported the device Active
// formats, and a failed format leaves the intent in place, so the next
// pass takes the image again and retries it.
func (a *Attacher) formatThin(ctx context.Context, res *crdv1alpha1.Resource, vol *crdv1alpha1.SharedVolume,
	vn int32, device string, usage *thin.Usage,
) error {
	if sharedOf(res, vn).State == crdv1alpha1.ResourceSharedStateActive || !usage.Serving || usage.Standby ||
		!graphConfirmed(usage) || !naming.Same(vol.Spec.Attach.WriterNode, a.Node) || !a.mayFormat(res, vol) {
		return nil
	}

	dev, err := a.Thin.Device(ctx, res.Spec.ResourceDefinitionName, vn)
	if err != nil {
		return fmt.Errorf("inspect the device of %s/%d: %w", res.Spec.ResourceDefinitionName, vn, err)
	}

	if !dev.Exists || dev.Open || dev.Killed {
		return nil
	}

	return a.formatDevice(ctx, res, vol, vn, device)
}

// graphConfirmed reports whether the pod confirmed that the daemon runs a
// graph; a pod that does not say what runs is believed, as graphBehind
// believes it.
func graphConfirmed(usage *thin.Usage) bool {
	return usage.Graph == nil || (usage.Graph.Top != "" && usage.Graph.Live)
}

// restoredVolume reports whether a restore or a clone created the
// volume over a snapshot's layer. The label stays on the volume after
// the definition's restore marker is taken off.
func restoredVolume(vol *crdv1alpha1.SharedVolume) bool {
	return vol.Labels[take.LabelRestoredFrom] != ""
}

// formatDevice is the part of format common to both formats: device is
// what the consumer will mount.
func (a *Attacher) formatDevice(ctx context.Context, res *crdv1alpha1.Resource, vol *crdv1alpha1.SharedVolume,
	vn int32, device string,
) error {
	if !a.mayFormat(res, vol) {
		return nil
	}

	fsProps, createdEmpty, err := a.fileSystems(ctx, res)
	if err != nil {
		return err
	}

	props := fsProps[vn]
	fsType := strings.TrimSpace(props[fsTypeProp])

	if fsType == "" || !createdEmpty || restoredVolume(vol) {
		return nil
	}

	done, err := a.formattedElsewhere(ctx, res)
	if err != nil || done {
		return err
	}

	switch a.probe(ctx, device) {
	case probedFilesystem:
	case probedUnknown:
		return fmt.Errorf("%w: refusing mkfs.%s %s", errFormatUnknown, fsType, device)
	case probedEmpty:
		a.Log.Info("formatting the first activation of a shared volume", "resource", res.Spec.ResourceDefinitionName,
			"volume", vn, "fs", fsType, "device", device)

		args := append(strings.Fields(props[fsMkfsParamsProp]), device)

		mkfsCtx, cancel := detached(ctx, formatTimeout)
		_, err = a.Exec.Run(mkfsCtx, "mkfs."+fsType, args...)

		cancel()

		if err != nil {
			return fmt.Errorf("mkfs.%s %s: %w", fsType, device, err)
		}
	}

	if !othersActive(res, fsProps, vn) {
		return nil
	}

	return a.markFormatted(ctx, res)
}

// mayFormat is the first half of format's rule: an attacher that can run
// commands, this node the sole holder, and a replica not yet marked.
// Whether the device is open is the caller's to check.
func (a *Attacher) mayFormat(res *crdv1alpha1.Resource, vol *crdv1alpha1.SharedVolume) bool {
	return a.Exec != nil && soleHolder(&vol.Spec.Attach, a.Node) &&
		!apimeta.IsStatusConditionTrue(res.Status.Conditions, crdv1alpha1.ConditionFilesystemFormatted)
}

// othersActive reports whether every filesystem volume of the replica but
// vn is active here. The marker covers the replica, so it is written only
// once every such volume went through format before its device was
// reported.
func othersActive(res *crdv1alpha1.Resource, fsProps map[int32]map[string]string, vn int32) bool {
	for other := range fsProps {
		if other != vn && strings.TrimSpace(fsProps[other][fsTypeProp]) != "" &&
			sharedOf(res, other).State != crdv1alpha1.ResourceSharedStateActive {
			return false
		}
	}

	return true
}

// soleHolder reports whether node is the one node in attach.nodes, with
// nobody letting go.
func soleHolder(cur *crdv1alpha1.SharedVolumeAttach, node string) bool {
	return len(cur.Nodes) == 1 && naming.Same(cur.Nodes[0], node) && len(cur.Releasing) == 0
}

// fileSystems resolves FileSystem/* per volume over the definition, its
// group and the replica, as the local apply chain does. The second
// result says that the definition was created empty: a restore or a
// clone carries the restore marker, and its volumes hold the
// snapshot's bytes, which are never formatted over.
func (a *Attacher) fileSystems(ctx context.Context, res *crdv1alpha1.Resource,
) (map[int32]map[string]string, bool, error) {
	var rd crdv1alpha1.ResourceDefinition

	err := a.Reader.Get(ctx, client.ObjectKey{Name: naming.Key(res.Spec.ResourceDefinitionName)}, &rd)
	if err != nil {
		return nil, false, fmt.Errorf("get definition %s: %w", res.Spec.ResourceDefinitionName, err)
	}

	props, err := effectiveprops.VolumeFileSystemProps(ctx, a.Reader, res, &rd)
	if err != nil {
		return nil, false, fmt.Errorf("resolve the filesystem of %s: %w", res.Spec.ResourceDefinitionName, err)
	}

	return props, rd.Spec.Props[store.RestoreFromSnapshotProp] == "", nil
}

// formattedElsewhere reports, on a direct read, whether a replica of the
// definition already carries FilesystemFormatted.
func (a *Attacher) formattedElsewhere(ctx context.Context, res *crdv1alpha1.Resource) (bool, error) {
	var list crdv1alpha1.ResourceList

	err := a.Reader.List(ctx, &list)
	if err != nil {
		return false, fmt.Errorf("list resources: %w", err)
	}

	for i := range list.Items {
		other := &list.Items[i]
		if naming.Same(other.Spec.ResourceDefinitionName, res.Spec.ResourceDefinitionName) &&
			apimeta.IsStatusConditionTrue(other.Status.Conditions, crdv1alpha1.ConditionFilesystemFormatted) {
			return true, nil
		}
	}

	return false, nil
}

// markFormatted writes FilesystemFormatted on the replica.
func (a *Attacher) markFormatted(ctx context.Context, res *crdv1alpha1.Resource) error {
	next := res.DeepCopy()
	apimeta.SetStatusCondition(&next.Status.Conditions, metav1.Condition{
		Type: crdv1alpha1.ConditionFilesystemFormatted, Status: metav1.ConditionTrue,
		Reason: "MkfsSucceeded", Message: "formatted, or found formatted, at the first activation of the shared volume",
	})

	err := a.Client.Status().Update(ctx, next)
	if err != nil {
		return fmt.Errorf("mark %s formatted: %w", res.Name, err)
	}

	*res = *next

	return nil
}

// probe reads the device with `blkid -p`, past blkid's cache.
func (a *Attacher) probe(ctx context.Context, device string) probed {
	out, err := a.Exec.Run(ctx, "blkid", "-p", "-o", "export", device)
	if err != nil {
		var coded interface{ ExitCode() int }
		if errors.As(err, &coded) && coded.ExitCode() == blkidNothingFound && !strings.Contains(err.Error(), blkidErrorMarker) {
			_, readErr := a.Exec.Run(ctx, "dd", "if="+device, "of=/dev/null", "bs="+signatureReadBackBytes, "count=1",
				"iflag=direct", "status=none")
			if readErr == nil {
				return probedEmpty
			}
		}

		return probedUnknown
	}

	for line := range strings.SplitSeq(string(out), "\n") {
		value, ok := strings.CutPrefix(strings.TrimSpace(line), "TYPE=")
		if ok && value != "" {
			return probedFilesystem
		}
	}

	return probedUnknown
}
