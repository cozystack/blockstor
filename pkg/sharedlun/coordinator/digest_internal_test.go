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
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// pvHint is the PV section of a fake VG with the PV's device-name hint.
func pvHint(device string) string {
	return "\tphysical_volumes {\n\t\tpv0 {\n\t\t\tdevice = \"" + device + "\"\t# Hint only\n\t\t}\n\t}\n"
}

// legacySpace is a space recorded by a build before the normalized digest:
// the record is the hash of the text as read with the PV named /dev/sdf.
// With withCopy the coordinator's node holds that text as vg-<seqno>.vg.
func legacySpace(t *testing.T, lvm *vg.Fake, c *Coordinator, withCopy bool) *crdv1alpha1.SharedSpace {
	t.Helper()

	space := initialised(lvm)
	lvm.Extra = pvHint("/dev/sdf")

	text, err := lvm.MetadataText(t.Context(), vgName, nil)
	if err != nil {
		t.Fatal(err)
	}

	space.Status.VGSeqno = lvm.Seqno
	space.Status.VGMetadataSHA256 = vg.LegacyDigest(text)

	if withCopy {
		err = c.backup(lvm.Seqno, text)
		if err != nil {
			t.Fatal(err)
		}
	}

	return space
}

// D58: the PV's device name is a hint of the reading node. A coordinator
// that reads the LUN under another name (another node, a reboot, an iSCSI
// re-login) finds the metadata consistent, and a record that an earlier
// build wrote with the old name included is rewritten in the new form.
func TestADeviceRenameIsNotAMetadataChange(t *testing.T) {
	t.Parallel()

	for name, withCopy := range map[string]bool{"renamed, copy on this node": true, "same name, no copy": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			lvm := vg.NewFake()
			cli := newClient(t)
			c := leading(t, cli, lvm)

			err := cli.Create(t.Context(), legacySpace(t, lvm, c, withCopy))
			if err != nil {
				t.Fatal(err)
			}

			if withCopy {
				lvm.Extra = pvHint("/dev/sdh")
			}

			_ = c.pass(t.Context())

			space := getSpace(t, cli)
			if !meta.IsStatusConditionTrue(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionMetadataConsistent) {
				t.Fatalf("stopped by a device hint: %+v", space.Status.Conditions)
			}

			text, err := lvm.MetadataText(t.Context(), vgName, nil)
			if err != nil {
				t.Fatal(err)
			}

			_, sum, _ := vg.MetadataDigest(text)
			if space.Status.VGMetadataSHA256 != sum || space.Status.VGSeqno != lvm.Seqno {
				t.Fatalf("record %d %s, on disk %d %s", space.Status.VGSeqno, space.Status.VGMetadataSHA256,
					lvm.Seqno, sum)
			}

			// Under the new record the device name no longer counts, and
			// writes go on.
			lvm.Extra = pvHint("/dev/sdx")

			err = cli.Create(t.Context(), volume("pvc-1"))
			if err != nil {
				t.Fatal(err)
			}

			_ = c.pass(t.Context())

			if !meta.IsStatusConditionTrue(getSpace(t, cli).Status.Conditions,
				crdv1alpha1.SharedSpaceConditionMetadataConsistent) ||
				getVolume(t, cli, "pvc-1").Status.Phase != crdv1alpha1.SharedVolumePhaseReady {
				t.Fatalf("stopped by a device hint under the normalized record: %+v",
					getSpace(t, cli).Status.Conditions)
			}
		})
	}
}

// D58: the legacy record is accepted for a changed hint only; a real
// change behind it still stops the space and keeps the record.
func TestALegacyRecordStillStopsAForeignWrite(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	cli := newClient(t)
	c := leading(t, cli, lvm)
	space := legacySpace(t, lvm, c, true)
	recorded := space.Status.VGMetadataSHA256

	err := cli.Create(t.Context(), space)
	if err != nil {
		t.Fatal(err)
	}

	lvm.Extra = pvHint("/dev/sdh") + "\tsecond-writer = 1\n"

	_ = c.pass(t.Context())

	got := getSpace(t, cli)
	if !meta.IsStatusConditionFalse(got.Status.Conditions, crdv1alpha1.SharedSpaceConditionMetadataConsistent) ||
		got.Status.VGMetadataSHA256 != recorded || len(lvm.Writes()) != 0 {
		t.Fatalf("record %s, conditions %+v, writes %v", got.Status.VGMetadataSHA256, got.Status.Conditions,
			lvm.Writes())
	}
}
