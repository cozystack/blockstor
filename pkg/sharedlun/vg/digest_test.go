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

package vg_test

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// section is a vgcfgbackup section as lvm2 2.03 prints it on the stand:
// a PV with its device-name hint, an LV with tags and a creation time
// whose comment is in the printing node's time zone.
const section = `lio_b {
	id = "Y9qlTp-uHAk-hLUJ-WOvB-IArk-yGCe-AgCte9"
	seqno = 11
	format = "lvm2"			# informational
	status = ["RESIZEABLE", "READ", "WRITE"]
	flags = ["NOAUTOACTIVATE"]
	extent_size = 8192		# 4 Megabytes
	max_lv = 0
	max_pv = 0
	metadata_copies = 0

	physical_volumes {

		pv0 {
			id = "AgkVii-GyxX-KwVY-gUpZ-mGDd-5MAv-TbBdqf"
			device = "/dev/sdf"	# Hint only

			status = ["ALLOCATABLE"]
			flags = []
			dev_size = 2097168	# 1.00001 Gigabytes
			pe_start = 2048
			pe_count = 255	# 1020 Megabytes
		}
	}

	logical_volumes {

		pvc-1_00000 {
			id = "0aQ9cF-aaaa-bbbb-cccc-dddd-eeee-ffffff"
			status = ["READ", "WRITE", "VISIBLE"]
			flags = []
			tags = ["blockstor_rd:pvc-1", "blockstor_vol:0", "x#y"]
			creation_time = 1796384230	# 2026-12-04 11:37:10 +0000
			creation_host = "node-a"
			segment_count = 1

			segment1 {
				start_extent = 0
				extent_count = 1	# 4 Megabytes

				type = "striped"
				stripe_count = 1	# linear

				stripes = [
					"pv0", 0
				]
			}
		}
	}

}
`

func digest(t *testing.T, text string) string {
	t.Helper()

	_, sum, err := vg.MetadataDigest([]byte(text))
	if err != nil {
		t.Fatal(err)
	}

	return sum
}

// D58: the PV's device name is a hint of the node that printed the text,
// and the comments are the exporter's; neither is shared metadata. A
// coordinator on another node, or after a re-login that renamed the LUN,
// or in another time zone, reads the same metadata with the same digest.
func TestMetadataDigestIgnoresNodeLocalText(t *testing.T) {
	t.Parallel()

	sum := digest(t, section)

	for name, text := range map[string]string{
		"device hint": strings.Replace(section, `"/dev/sdf"`, `"/dev/sdh"`, 1),
		"time zone":   strings.Replace(section, "# 2026-12-04 11:37:10 +0000", "# 2026-12-04 12:37:10 +0100", 1),
		"no comments": strings.Replace(section, "\t\t# 4 Megabytes", "", 1),
	} {
		if digest(t, text) != sum {
			t.Errorf("%s changed the digest", name)
		}
	}
}

// D58: every value of the shared metadata is still covered.
func TestMetadataDigestCoversTheMetadata(t *testing.T) {
	t.Parallel()

	sum := digest(t, section)

	for name, text := range map[string]string{
		"seqno":         strings.Replace(section, "seqno = 11", "seqno = 12", 1),
		"tag":           strings.Replace(section, `"blockstor_vol:0"`, `"blockstor_vol:1"`, 1),
		"tag after #":   strings.Replace(section, `"x#y"`, `"x#z"`, 1),
		"extent count":  strings.Replace(section, "extent_count = 1", "extent_count = 2", 1),
		"creation time": strings.Replace(section, "creation_time = 1796384230", "creation_time = 1796384231", 1),
		"creation host": strings.Replace(section, `creation_host = "node-a"`, `creation_host = "node-b"`, 1),
		"pv id":         strings.Replace(section, "AgkVii", "AgkVij", 1),
		"lv added": strings.Replace(section, "\t\tpvc-1_00000 {",
			"\t\tpvc-2_00000 {\n\t\t\tid = \"1bR0dG\"\n\t\t}\n\n\t\tpvc-1_00000 {", 1),
	} {
		if digest(t, text) == sum {
			t.Errorf("a change of the %s kept the digest", name)
		}
	}
}

// D58: the legacy digest is the hash of the text as it is, the form a
// record of an earlier build holds.
func TestLegacyDigest(t *testing.T) {
	t.Parallel()

	renamed := strings.Replace(section, `"/dev/sdf"`, `"/dev/sdh"`, 1)
	if vg.LegacyDigest([]byte(section)) == vg.LegacyDigest([]byte(renamed)) ||
		vg.LegacyDigest([]byte(section)) == digest(t, section) {
		t.Fatal("the legacy digest is not the hash of the raw text")
	}
}

// D58: the sed program the operator runs normalizes as the coordinator
// does, so sha256sum of its output is the recorded digest.
func TestMetadataNormalizeSedMatches(t *testing.T) {
	t.Parallel()

	sed, err := exec.LookPath("sed")
	if err != nil {
		t.Skip("no sed")
	}

	cmd := exec.CommandContext(t.Context(), sed, "-e", vg.MetadataNormalizeSed)
	cmd.Stdin = strings.NewReader(section)

	out, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}

	want := string(vg.NormalizeSection([]byte(section)))
	if string(out) != want {
		t.Fatalf("sed gives\n%s\nNormalizeSection gives\n%s", out, want)
	}

	if strings.Contains(want, "/dev/sdf") || strings.Contains(want, "Megabytes") || !strings.Contains(want, `"x#y"`) {
		t.Fatalf("normalized text %q", want)
	}
}
