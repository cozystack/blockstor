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

// Package sharedlunsnap holds the experiments that gate stages 6.2 and
// 6.3 of docs/shared-lun-snapshots.md (section 16): Z2, a qcow2 chain
// given only in the block graph, and Z9, LVM permissions and read-only
// activations on the shared VG, for 6.2; Z1, blockdev-snapshot on a
// running vduse-blk export, and Z3, a group snapshot of eight volumes on
// one node, for 6.3 (Z4 is tests/e2e/shared-qcow2-kubevirt-snapshot.sh).
// They are tests behind the build tag snappoc, run by hand on a stand
// node, never in CI.
//
// Build on a workstation:
//
//	GOOS=linux GOARCH=amd64 go test -c -tags snappoc ./tests/poc/sharedlunsnap -o snappoc.test
//
// Copy snappoc.test into the satellite container of a node of a shared
// space (it has qemu-storage-daemon, qemu-img, qemu-io and LVM) and run it
// as root.
//
// Z2 needs a scratch directory and nothing else:
//
//	SNAPPOC_DIR=/var/tmp/snappoc ./snappoc.test -test.v -test.run Z2
//
// Z9 needs the shared VG, the LUN's device paths on this node (node A),
// and a way to run commands on a second node of the space (node B), whose
// device paths are given separately; the command prefix is split on
// spaces and must reach a root shell in node B's satellite container:
//
//	SNAPPOC_DIR=/var/tmp/snappoc SNAPPOC_VG=san_a SNAPPOC_DEVS=/dev/sdb \
//	SNAPPOC_REMOTE='kubectl --context <ctx> -n <ns> exec <satellite-pod-on-B> -c satellite --' \
//	SNAPPOC_REMOTE_DEVS=/dev/sdc ./snappoc.test -test.v -test.run Z9
//
// Z1 and Z3 need vduse and virtio_vdpa loaded, the vdpa tool, fio for
// Z1 and dmsetup for Z3, and a scratch directory on a filesystem that
// takes O_DIRECT; they create vDPA devices named bslpoc-z1* and
// bslpoc-z3-*, and dm devices bslpoc-z3-*, and remove them at the end.
// Z1's crash half runs SNAPPOC_ROUNDS rounds (100 by default), and Z3's
// deadline SNAPPOC_DEADLINE (10s by default):
//
//	SNAPPOC_DIR=/var/tmp/snappoc ./snappoc.test -test.v -test.timeout 2h -test.run 'Z1|Z3'
//
// Z9 creates one LV named bslpoc_<random> in the VG and removes it at the
// end; it touches no other LV. Every step logs what it observed: the log
// is the experiment's result, and a failed assertion is an answer "no" to
// the question it names, with the fallback of section 16 applying.
package sharedlunsnap
