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

package linstormigrate

// LINSTOR stores object flags in its database as integer bitmasks; the
// REST API (and blockstor) speak flag STRINGS. The bit values below were
// calibrated EMPIRICALLY by cross-referencing production database dumps
// against the same cluster's `linstor --machine-readable r l` / `s l`
// output (observed bit sets ↔ reported flag strings), NOT by reading the
// LINSTOR source:
//
//   - resource_flags 388 = 0b110000100 on a replica the REST API reports
//     as DISKLESS,DRBD_DISKLESS,TIE_BREAKER;
//   - resource_flags 268 = 0b100001100 on plain diskless replicas
//     (DISKLESS,DRBD_DISKLESS without TIE_BREAKER) — isolating bit 128
//     as TIE_BREAKER and bit 256 as DRBD_DISKLESS;
//   - a snapshot definition with resource_flags=2 that `linstor s l`
//     reports as FAILED_DEPLOYMENT, and the complementary population of
//     flags=1 (successfully deployed snapshots) pinning SUCCESSFUL=1.
//
// Bits observed in production dumps that map to no REST-visible flag
// (e.g. 128 on a DISKFUL replica after an auto-diskful toggle, 8 on
// diskless replicas, 64/2048/262144) are runtime bookkeeping — the
// converter reports them and deliberately does NOT emit flag strings
// for them.
//
// Every value here has since been checked against the `enum Flags` of
// each object in the LINSTOR v1.33.1 source. The enums differ per
// table: a bit that means DELETE on a replica means RESTORE_TARGET on
// a resource definition and FAILED_DEPLOYMENT on a snapshot
// definition, so a constant names the table whose column it reads.
const (
	// resourceFlagDelete marks a replica under deletion (1<<1 in
	// LINSTOR's Resource.Flags). It is a RESOURCES-row bit only: each
	// table has its own enum, and the same position means something
	// else elsewhere — see the per-table constants below.
	resourceFlagDelete int64 = 1 << 1

	// vlmDfnFlagDelete is a volume definition's DELETE bit, which is
	// 1<<0 in LINSTOR's VolumeDefinition.Flags, not the 1<<1 of a
	// resource: 1<<1 is ENCRYPTED there. It survives in a dump when a
	// `vd d` had not finished on every satellite, the controller leaving
	// the definition flagged until they confirm.
	vlmDfnFlagDelete int64 = 1 << 0

	// resourceFlagDiskless is the generic diskless bit (1<<2).
	resourceFlagDiskless int64 = 1 << 2

	// resourceFlagTieBreaker marks an auto-placed quorum witness
	// (1<<7). Only meaningful on a replica that is also diskless —
	// production dumps show stale TIE_BREAKER bits left behind on
	// replicas that auto-diskful later converted to diskful, which
	// the REST API filters out.
	resourceFlagTieBreaker int64 = 1 << 7

	// resourceFlagDrbdDiskless (1<<8) is the DRBD-layer diskless bit
	// that accompanies resourceFlagDiskless on DRBD-backed replicas.
	resourceFlagDrbdDiskless int64 = 1 << 8

	// snapDfnFlagSuccessful (1<<0) marks a snapshot definition whose
	// deployment completed on every node.
	snapDfnFlagSuccessful int64 = 1 << 0

	// snapDfnFlagFailedDeployment (1<<1) marks a snapshot definition
	// whose take failed — calibrated against a live `linstor s l`
	// showing FAILED_DEPLOYMENT for a dump row with resource_flags=2.
	snapDfnFlagFailedDeployment int64 = 1 << 1

	// snapDfnFlagDelete (1<<3) marks a snapshot definition under
	// deletion in LINSTOR's SnapshotDefinition.Flags. A delete that
	// had not finished leaves it set on a row that is still SUCCESSFUL.
	snapDfnFlagDelete int64 = 1 << 3

	// snapFlagDelete (1<<0) marks one node's snapshot under deletion
	// in LINSTOR's Snapshot.Flags, which is what a RESOURCES row with
	// a snapshot_name carries — not Resource.Flags, where 1<<0 is CLEAN.
	snapFlagDelete int64 = 1 << 0

	// rscDfnFlagDelete (1<<0) marks a resource definition under
	// deletion in LINSTOR's ResourceDefinition.Flags. 1<<1 there is
	// RESTORE_TARGET, a definition being restored from a snapshot or
	// backup, which is live.
	rscDfnFlagDelete int64 = 1 << 0

	// rscDfnFlagCloning is the persisted ResourceDefinition flag for a
	// clone still being copied, as recorded in LINSTOR 1.33 dumps.
	rscDfnFlagCloning int64 = 1 << 2
)

// blockstor flag string vocabulary (matches pkg/rest/flags_validation.go
// and upstream golinstor apiconsts).
const (
	flagStrDiskless     = "DISKLESS"
	flagStrDrbdDiskless = "DRBD_DISKLESS"
	flagStrTieBreaker   = "TIE_BREAKER"
)

// decodeResourceFlags translates a RESOURCES-row bitmask into blockstor
// flag strings. The TIE_BREAKER bit is honoured only when the DISKLESS
// bit is also set: production dumps show stale TIE_BREAKER bits left on
// replicas that auto-diskful converted to diskful (which the REST API
// filters out the same way). Note LINSTOR writes no LAYER_STORAGE_VOLUMES
// row for diskless replicas, so the replica's own flag bits — not the
// storage layer — are the authoritative diskless signal.
// The second return carries the bits the converter dropped (recognised
// but unrepresentable, or unknown) for the migration report; 0 when
// everything mapped.
func decodeResourceFlags(flags int64) ([]string, int64) {
	var out []string

	rest := flags
	diskless := flags&resourceFlagDiskless != 0

	if diskless {
		out = append(out, flagStrDiskless)
		rest &^= resourceFlagDiskless
	}

	if flags&resourceFlagDrbdDiskless != 0 {
		out = append(out, flagStrDrbdDiskless)
		rest &^= resourceFlagDrbdDiskless
	}

	if flags&resourceFlagTieBreaker != 0 && diskless {
		out = append(out, flagStrTieBreaker)
		rest &^= resourceFlagTieBreaker
	}

	return out, rest
}
