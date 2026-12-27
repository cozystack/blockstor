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

package drbd

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/storage"
)

// drbdmetaNoMinor is the device drbdmeta is given for a backing device
// addressed directly, without a DRBD minor: `-` is the name drbdmeta itself
// treats as "no minor", and it then takes no minor lock and skips its
// attached check. These calls used to pass `<resource>/<vol>`, which is no
// device name drbdmeta knows. It worked by accident: drbdmeta's minor lookup
// answers -1, its `minor < 0` refusal never fires because the field is
// unsigned, and it went on to lock and check minor -1. `-` says what the
// calls mean. They all run on a backing device the kernel does not hold
// (set-gi before `up`) or only read it (get-gi, show-gi, dump-md).
const drbdmetaNoMinor = "-"

// Adm is a thin wrapper around the `drbdadm` CLI. It exists so the
// satellite reconciler can be unit-tested without a real DRBD kernel
// module present: production injects storage.RealExec, tests inject
// storage.FakeExec and assert the exact command lines.
type Adm struct {
	exec storage.Exec

	// schemaMu guards schemas, the per-section schemas read once from
	// this node's drbdsetup (OptionSchema), and schemaFailures, the last
	// failed read of each, kept for schemaRetryAfter.
	schemaMu       sync.Mutex
	schemas        map[string]*OptionSchema
	schemaFailures map[string]schemaFailure

	// now is the clock schemaFailures are aged by; time.Now unless a
	// test sets it.
	now func() time.Time

	// statusTimeout bounds each `drbdsetup status` call (status);
	// DefaultStatusTimeout when zero.
	statusTimeout time.Duration

	// forceDisconnectTimeout bounds each forced disconnect
	// (ForceDisconnectPeer); ForceDisconnectTimeout when zero.
	forceDisconnectTimeout time.Duration
}

// schemaFailure is a failed schema read and when it failed.
type schemaFailure struct {
	at  time.Time
	err error
}

// schemaRetryAfter is how long a failed schema read is answered from
// memory before drbdsetup is asked again. Every .res render reads each
// section's schema, so without it a node whose drbdsetup cannot answer
// runs the failing xml-help calls again on every render of every
// resource, adding their latency to each create.
const schemaRetryAfter = time.Minute

// NewAdm constructs an Adm with the given Exec.
func NewAdm(ex storage.Exec) *Adm {
	return &Adm{exec: ex, now: time.Now}
}

// Up activates the resource: `drbdadm up <res>`. Idempotent on the DRBD
// side (already-up resources return 0 with a noisy warning); we don't
// try to suppress that here.
func (a *Adm) Up(ctx context.Context, resource string) error {
	return a.run(ctx, "up", resource)
}

// Down deactivates the resource: `drbdadm down <res>`. Counterpart to Up.
func (a *Adm) Down(ctx context.Context, resource string) error {
	return a.run(ctx, "down", resource)
}

// SetupDown tears down a kernel-resident DRBD resource via
// `drbdsetup down <res>`, bypassing drbdadm's .res-file lookup.
//
// 288 P1: the orphan sweeper used to call `drbdadm down`
// on resources it discovered via `drbdsetup status` but for which
// no Resource CRD existed on this node. drbdadm refuses with
// `'<rsc>' not defined in your config (for this host)` /
// `no resources defined!` whenever the corresponding .res file
// in /etc/drbd.d is missing — which is precisely the state we
// land in after `DeleteResource` removed the .res file but its
// `drbdadm down` step never reached the kernel (e.g. the resource
// was already torn down once and a subsequent restart wiped the
// .res via cleanStateDir; or the controller raced the satellite
// and CRD delete fired before drbdadm down propagated).
//
// `drbdsetup down` reads kernel state directly (the resource
// name is the kernel-side handle, not the config) so it works
// in the .res-less state the sweeper exists to clean up.
// Mirrors `cleanKernelState` in cmd/satellite/main.go (issue 285)
// for runtime use rather than startup.
func (a *Adm) SetupDown(ctx context.Context, resource string) error {
	_, err := a.exec.Run(ctx, "drbdsetup", "down", resource)
	if err != nil {
		return errors.Wrapf(err, "drbdsetup down %s", resource)
	}

	return nil
}

// Adjust reconciles kernel state to the on-disk .res file. Called after
// the ConfFileBuilder writes a new file and we need DRBD to pick up
// changes (added/removed peers, new options).
func (a *Adm) Adjust(ctx context.Context, resource string) error {
	return a.run(ctx, "adjust", resource)
}

// CheckResFile asks drbdadm whether the node's configuration still parses
// with candidate in place of live: `drbdadm --config-to-test <candidate>
// --config-to-exclude <live> sh-nop`.
//
// LINSTOR's satellite does not run it: its DrbdAdm.checkResFile has no
// caller, and DrbdResourceFileUtils moves a new body into place
// unchecked. blockstor checks deliberately, which is stricter, and
// docs/cli-parity-known-deltas.md lists it as a divergence.
//
// It matters beyond the one resource because drbdadm reads every .res
// on the node for any command. A file it cannot parse stops adjust,
// dump-md and every other drbdadm call for all resources there, not just
// its own, so it has to be caught before it lands under its real name.
// live need not exist: a resource's first .res excludes nothing.
func (a *Adm) CheckResFile(ctx context.Context, candidate, live string) error {
	_, err := a.exec.Run(ctx, "drbdadm", "--config-to-test", candidate, "--config-to-exclude", live, "sh-nop")
	if err != nil {
		return errors.Wrapf(err, "drbdadm refuses %s", candidate)
	}

	return nil
}

// DiskOptionSchema returns what this node's drbd-utils accepts inside a
// `disk { }` section; see OptionSchema.
func (a *Adm) DiskOptionSchema(ctx context.Context) (*OptionSchema, error) {
	return a.OptionSchema(ctx, SectionDisk)
}

// OptionSchema returns what this node's drbd-utils accepts inside one
// `.res` section, read from `drbdsetup xml-help` for each of its
// SectionCommands, the way LINSTOR's satellite builds its option
// whitelist when it starts. The answer is kept for the life of the
// process: drbd-utils ships in the image, so it cannot change under a
// running satellite.
//
// A failure is kept only for schemaRetryAfter, so a drbdsetup that could
// not answer once is asked again a minute later, not on every render; it
// returns a nil schema, which
// accepts every option: the render then goes ahead unfiltered, as it did
// before the schema existed, and CheckResFile still stands between a
// body drbdadm refuses and the live file. A section xml-help does not
// describe has a nil schema too.
func (a *Adm) OptionSchema(ctx context.Context, section string) (*OptionSchema, error) {
	commands := SectionCommands(section)
	if len(commands) == 0 {
		return nil, nil //nolint:nilnil // a nil schema is the documented "check nothing"
	}

	a.schemaMu.Lock()
	defer a.schemaMu.Unlock()

	// The disk and peer-device sections share their commands, so they
	// share one schema and one round of drbdsetup calls.
	cacheKey := strings.Join(commands, ",")

	if schema, ok := a.schemas[cacheKey]; ok {
		return schema, nil
	}

	if failed, ok := a.schemaFailures[cacheKey]; ok && a.now().Sub(failed.at) < schemaRetryAfter {
		return nil, failed.err
	}

	schema, err := a.readOptionSchema(ctx, commands)
	if err != nil {
		if a.schemaFailures == nil {
			a.schemaFailures = map[string]schemaFailure{}
		}

		a.schemaFailures[cacheKey] = schemaFailure{at: a.now(), err: err}

		return nil, err
	}

	if a.schemas == nil {
		a.schemas = map[string]*OptionSchema{}
	}

	a.schemas[cacheKey] = schema
	delete(a.schemaFailures, cacheKey)

	return schema, nil
}

// InvalidateVolume runs `drbdadm invalidate <resource>/<vol>` — marks the
// LOCAL copy of ONE volume as out-of-sync and forces a full SyncTarget of
// that volume from an UpToDate peer. The per-volume target (`<res>/<vol>`)
// confines the discard to the named volume so sibling volumes' data is
// untouched. Requires an UpToDate peer as the resync source (drbdadm
// refuses otherwise); callers gate on LateAddResyncKickVolumes, which only
// returns a volume when a connected peer is UpToDate for it.
//
// Used by the BUG-048 late-add resync-kick self-heal to recover a stalled
// late-add resync: the fresh, empty, non-authoritative local copy is
// thrown away and re-pulled from the UpToDate peer, working WITH the
// bitmap (unlike a connection re-handshake, which the shared day0 GI makes
// conclude "no resync needed").
func (a *Adm) InvalidateVolume(ctx context.Context, resource string, volume int32) error {
	target := fmt.Sprintf("%s/%d", resource, volume)

	return a.run(ctx, "invalidate", target)
}

// AdjustSkipDisk is the Failed-replica variant of Adjust that
// appends drbd-utils' `--skip-disk` flag. Used after the observer
// detected `disk:Failed` and stamped `DrbdOptions/SkipDisk=True`
// on the Resource: a plain `drbdadm adjust` on a Failed/Diskless
// replica would try to re-attach the dead lower disk and fail; the
// `--skip-disk` flag tells drbdadm to leave the disk attachment
// alone and only reconcile network/peer state. Mirrors upstream
// linstor's `DrbdAdm.adjust` behaviour when its `skipDisk` flag is
// set (satellite/.../DrbdAdm.java:124).
//
// Operator clears the SkipDisk prop with
// `linstor r sp <node> <rsc> DrbdOptions/SkipDisk` (no value);
// next reconcile falls back to plain Adjust and re-attaches when
// the lower disk is back.
func (a *Adm) AdjustSkipDisk(ctx context.Context, resource string) error {
	return a.run(ctx, "adjust", "--skip-disk", resource)
}

// AdjustSkipNet is the operator-controlled-disconnect variant of
// Adjust that appends drbd-utils' `--skip-net` flag. Used when the
// reconciler detects a peer in operator-initiated StandAlone (the
// `drbdadm disconnect` / `drbdsetup disconnect --force=yes` state)
// AND .res content has not changed since the last apply — i.e. this
// reconcile is observer-trigger-driven, not Spec-driven. Plain
// `drbdadm adjust` would re-issue `drbdsetup connect` and undo the
// operator's disconnect within ~1 s, defeating split-brain recovery
// recipes (scenario 5.W12) and other manual-intervention paths that
// rely on StandAlone surviving long enough to run subsequent commands.
//
// The `--skip-net` flag tells drbdadm to leave the connection slots
// alone and only reconcile disk-level state. Mirrors upstream
// LINSTOR's `listAdjustable`-gated adjust dispatch, which simply
// doesn't call adjust at all when nothing in the .res differs from
// kernel.
//
// Operator restores connectivity with the documented W12 recipe
// (`drbdadm connect <rd>` or `drbdadm -- --discard-my-data connect
// <rd>`); after that the kernel reports Connected again, the next
// observer-triggered reconcile sees no StandAlone peer, and the
// full Adjust path resumes for any subsequent drift convergence.
func (a *Adm) AdjustSkipNet(ctx context.Context, resource string) error {
	return a.run(ctx, "adjust", "--skip-net", resource)
}

// AdjustSkipNetSkipDisk runs `drbdadm adjust --skip-net --skip-disk`.
// The combination fires when both signals are active: a SkipDisk pin
// (operator prop or kernel-Diskless coercion) AND a peer in operator-
// initiated StandAlone. Each flag's invariant still holds — disk
// attachment is left alone (SkipDisk), connection slots are left alone
// (SkipNet) — so the only reconcile work that lands is options /
// volume-shape drift; the safe-rest of adjust's idempotent passes.
func (a *Adm) AdjustSkipNetSkipDisk(ctx context.Context, resource string) error {
	return a.run(ctx, "adjust", "--skip-net", "--skip-disk", resource)
}

// HasMD reports whether DRBD-9 metadata already exists for the
// resource. `drbdadm dump-md <res>` exits 0 + prints a multi-line
// dump when there's a parseable metadata block on the lower disk;
// exit non-zero (with a "No valid meta data found" message) when
// there isn't. Used as the safety guard before re-running CreateMD:
// if metadata exists, the satellite must keep it (recreating with
// --force destroys the local generation identifier + dirty bitmap).
//
// Requires BOTH zero exit AND non-empty stdout to count as "present"
// — real drbdadm never returns success with no output, but a faked
// exec in unit tests can, and we'd rather err on the side of
// "missing → safe to create-md".
//
// Bug B.4 carve-out: when the volume's lower disk is already
// attached to a running DRBD kernel slot, drbdmeta refuses to open
// it ("Device or resource busy" / "Device 'X' is configured!") and
// `dump-md` exits non-zero. Treating that as "missing" would route
// the caller into create-md against an attached minor, which
// EBUSY-loops at ~10 Hz. A volume that's attached BY DEFINITION
// has metadata — the kernel could not have brought it up otherwise
// — so map the busy/configured error string to `hasMD=true` and
// skip the create-md call entirely.
func (a *Adm) HasMD(ctx context.Context, resource string) (bool, error) {
	out, err := a.exec.Run(ctx, "drbdadm", "dump-md", resource)
	if err == nil {
		return len(out) > 0, nil
	}

	// Attached-lower-disk surface: dump-md cannot exclusive-
	// open the device because the kernel holds it. The device
	// is attached, therefore metadata exists. Surface
	// hasMD=true so the caller skips create-md. (Bug B.4)
	errStr := err.Error()
	if strings.Contains(errStr, "Device or resource busy") ||
		strings.Contains(errStr, "is configured!") ||
		strings.Contains(string(out), "Device or resource busy") ||
		strings.Contains(string(out), "is configured!") {
		return true, nil
	}

	// This probe guards `create-md --force`: on hasMD=false the caller
	// re-initialises the volume, destroying the GI tuple and dirty
	// bitmap of whatever is on it. So it reports "no metadata" only
	// for the exits that say so positively, and surfaces everything
	// else.
	//
	// The inverse — every non-zero exit means "absent" — routes a
	// data-bearing volume into a forced re-init whenever dump-md fails
	// for a reason that has nothing to do with the disk: OOM-killed
	// under memory pressure, a drbdmeta lock held by a concurrent
	// call, a transient EIO on the lower device. Those are worse than
	// the unparseable config this started from, because nothing
	// downstream trips over the same failure a moment later: the
	// pressure passes, create-md --force succeeds, and a healthy
	// replica is wiped.
	//
	// The cost of the strict direction is a volume stalling whenever
	// drbdmeta words "nothing usable here" in a way this function does
	// not know: an error an operator can see and act on, which is the
	// trade a safety probe should make. That cost is not theoretical —
	// the unclean-activity-log vocabulary below was found exactly this
	// way, by every snapshot-derived volume in the e2e suite stalling
	// at once. Widening the vocabulary is the fix; widening it to
	// "any non-zero exit" is not.
	if metadataAbsent(errStr, string(out)) {
		return false, nil
	}

	// Metadata IS there, it just cannot be read until the activity log
	// is applied. Reporting that as "absent" would send the caller to
	// create-md --force over a superblock that belongs to real data;
	// reporting it as an unrecognised failure would hide which state
	// this is. Name it, and let the caller — the only place that knows
	// whether it is initialising a fresh lower disk or recovering an
	// established replica — decide.
	if metadataUnclean(errStr, string(out)) {
		return false, errors.Wrapf(ErrMetadataUnclean, "dump-md %s", resource)
	}

	return false, errors.Wrapf(err,
		"dump-md %s: probe failed for an unrecognised reason, refusing to "+
			"report metadata as absent", resource)
}

// metadataAbsentMarkers are the drbdmeta / drbdadm messages that state
// positively that a volume carries no DRBD metadata at all. Anything
// outside these two vocabularies is an inconclusive probe, not an
// answer.
//
//nolint:gochecknoglobals // a fixed vocabulary, matched in one place
var metadataAbsentMarkers = []string{
	"no valid meta data",
	// drbd-utils has spelled the noun both ways over time, and the
	// message is matched case-insensitively below, so this covers
	// "No valid meta-data found" as well as the current wording. The
	// coupling is worth naming: because the probe fails closed, a
	// future reword this list does not know reclassifies a genuinely
	// fresh volume as an unrecognised failure and stalls every new
	// replica on every node at once, rather than the one volume. That
	// is loud and operator-visible rather than silent, which is the
	// right way round for a probe that guards `create-md --force` —
	// but it is a version coupling, and the fix for a future reword is
	// to add the wording here.
	"no valid meta-data",
}

// ErrMetadataUnclean reports a superblock that is present but cannot be
// read until its activity log is applied.
//
// A dirty activity log is not a clone-only shape. It is the normal
// state of ANY replica whose activity log was open when the copy was
// taken or the machine went down: a ZFS snapshot of a live volume
// captures it exactly as an unclean crash of a writing Primary leaves
// it, and drbdmeta cannot tell those apart — the signal is identical.
//
// So this cannot be answered here. Re-initialising is right for the
// destination of a clone, a ship or a restore, which needs metadata of
// its own; it destroys the GI and dirty bitmap of a replica that just
// crashed with real data on it. Only the caller knows which one it is
// looking at, so the probe names the state and refuses to guess.
var ErrMetadataUnclean = errors.New("metadata is present but its activity log needs applying")

// ErrUncleanMetadataUnrecorded reports metadata under an unapplied
// activity log on a volume that its replica holds no record of: no GI
// was ever seen on it, it is not the destination of a restore, and its
// superblock does not carry this replica's node id, or that cannot be
// read. Re-creating it could throw away the GI and dirty bitmap of a
// replica that holds data, and LINSTOR never re-creates metadata that is
// there; an operator decides instead.
var ErrUncleanMetadataUnrecorded = errors.New(
	"refusing to re-create metadata under an unapplied activity log on a volume with no recorded GI")

// metadataUncleanMarkers are the exits that positively state that.
//
//nolint:gochecknoglobals // a fixed vocabulary, matched in one place
var metadataUncleanMarkers = []string{
	"please apply-al",
}

// metadataAbsent reports whether the failed probe positively said the
// volume carries no metadata at all.
func metadataAbsent(errStr, out string) bool {
	return matchesAny(errStr, out, metadataAbsentMarkers)
}

// metadataUnclean reports whether the failed probe positively said the
// volume carries metadata whose activity log needs applying first.
func metadataUnclean(errStr, out string) bool {
	return matchesAny(errStr, out, metadataUncleanMarkers)
}

// matchesAny compares case-insensitively: drbdmeta capitalises the
// sentence, drbdadm quotes it mid-line, and a probe that guards data
// must not turn a capital letter into "unrecognised failure".
func matchesAny(errStr, out string, markers []string) bool {
	haystack := strings.ToLower(errStr + "\n" + out)

	for _, marker := range markers {
		if strings.Contains(haystack, strings.ToLower(marker)) {
			return true
		}
	}

	return false
}

// Primary flips the resource to Primary role so it can be opened
// read-write (mounted, exported via NBD, etc.).
func (a *Adm) Primary(ctx context.Context, resource string) error {
	return a.run(ctx, "primary", resource)
}

// PrimaryForce promotes a resource to Primary even when local disk is
// Inconsistent and no peer is UpToDate. Used as the initial-sync seed
// on a brand-new diskful replica — without --force, drbd refuses to
// promote, leaving the resource permanently "Inconsistent".
func (a *Adm) PrimaryForce(ctx context.Context, resource string) error {
	return a.run(ctx, "primary", "--force", resource)
}

// Secondary flips the resource back to Secondary role. Used after the
// consumer unmounts and before another peer takes Primary.
func (a *Adm) Secondary(ctx context.Context, resource string) error {
	return a.run(ctx, "secondary", resource)
}

// Detach drops the local lower-disk binding without bringing the
// resource down. The replica becomes Diskless on this node — peers
// stay UpToDate, the consumer keeps doing I/O via DRBD's network
// path. Used when the storage layer fails (LV evicted, zvol
// destroyed, file inode gone) and we want the kernel to stop bashing
// the dead block device. `--force` is required when the disk is
// already in a transient state.
func (a *Adm) Detach(ctx context.Context, resource string) error {
	return a.run(ctx, "detach", "--force", resource)
}

// Attach binds the lower disk(s) named in the .res file to the
// already-loaded kernel slot, transitioning a replica from
// `disk:Diskless intentional` (i.e. brought up with no backing disk)
// to diskful. This is the missing piece for the diskless→diskful
// conversion path (`linstor r td --migrate-from`, `linstor r td
// --diskful`): `drbdadm adjust` reconciles network/peer state and
// resource options against the .res file, but for an intentionally-
// diskless kernel slot it does NOT add the backing disk because the
// kernel treats the current diskless state as deliberate. Only an
// explicit `drbdadm attach` (which shells out to `drbdsetup attach`
// per volume) crosses that boundary.
//
// Idempotent: calling Attach on a slot that's already diskful is a
// no-op at the kernel level (the attach request finds the disk
// already bound and returns success). Callers gate on
// HasDisklessVolume so the no-op case still avoids the shell-out
// cost.
func (a *Adm) Attach(ctx context.Context, resource string) error {
	return a.run(ctx, "attach", resource)
}

// Resize rescans the lower disk's size and tells DRBD to grow the
// replicated volume to match. The lower disk (LV / zvol / dm-crypt
// target) must already be the target size — this is a notify-only
// command.
//
// assumeClean selects the post-grow reconciliation strategy for the new
// region [old_size, new_size):
//
//   - assumeClean=true: pass `--assume-clean` so DRBD marks the grown
//     region UpToDate on every replica WITHOUT a resync. Sound ONLY
//     for zero-on-allocate providers (ZFS/thin/file), where the grown
//     bytes are deterministically zero on every replica — skipping the
//     resync there is a correct fast path that avoids serialising the
//     grow on every replica.
//   - assumeClean=false: omit the flag so DRBD marks the grown region
//     out-of-sync on the non-source peers and resyncs it from the
//     UpToDate source. Required for classic thick `LVM` (Bug 395, P1
//     data integrity): `lvextend` exposes recycled VG extents whose
//     prior content differs per node, so `--assume-clean` would
//     silently leave replicas disagreeing on the grown region with no
//     out-of-sync flag.
//
// The caller derives assumeClean from the provider's
// storage.ResizeZeroFiller capability.
func (a *Adm) Resize(ctx context.Context, resource string, assumeClean bool) error {
	if assumeClean {
		return a.run(ctx, "resize", "--assume-clean", resource)
	}

	return a.run(ctx, "resize", resource)
}

// SetGI pre-seeds the per-peer GI slot in this replica's DRBD
// metadata with the GI tuple of an existing UpToDate peer (or a
// deterministic day0 seed for fresh thin/ZFS-backed RDs), so DRBD's
// GI handshake on first connect recognises the new replica as
// already-in-sync against that specific peer and skips the full
// initial-sync.
//
// Must be called AFTER `create-md` (which writes the fresh metadata
// block this then mutates) and BEFORE `drbdadm up` (which reads the
// metadata into kernel state).
//
// The GI tuple format DRBD's `set-gi` accepts is
// `<current>:<bitmap>:<history0>:<history1>`. We set both
// current_uuid and bitmap_uuid to peerCurrentGI so the new replica
// claims "I'm at the peer's generation; I have no dirty bits relative
// to the peer". History is zeroed — DRBD's handshake never matches
// against history when current+bitmap match, so it doesn't matter.
//
// DRBD 9.2+ requires `--node-id <peerNodeID>` because the current/
// bitmap UUID tuple lives in a per-peer slot in the modern v09
// metadata layout. Without `--node-id`, drbdmeta refuses the call
// with "The set-gi command requires the --node-id option" (the
// e2e regression guard pins the failure shape). The caller MUST
// invoke SetGI once per peer node-id of the resource so every
// peer's bitmap slot carries the matching tuple; this is what makes
// the day0 skip-sync optimisation actually take effect on DRBD 9.2+.
//
// peerNodeID is the DRBD node-id of the peer whose slot is being
// stamped. The value is the one the controller-side allocator wrote
// onto `Resource.Status.DRBDNodeID` for that peer and that
// dispatcher.BuildDesired propagated into
// `DrbdOptions["peer.<name>.node-id"]` — keeping the .res render
// and the set-gi call reading from the same authoritative map (so
// the two satellites can't disagree about which bitmap slot a given
// peer occupies).
//
// Tested via FakeExec capture in pkg/drbd/drbdadm_test.go and
// pinned end-to-end in pkg/satellite/reconciler_drbd_test.go's
// first-activation case.
func (a *Adm) SetGI(ctx context.Context, resource string, volume int32, device string, peerNodeID int32, peerCurrentGI string) error {
	gi := fmt.Sprintf("%s:%s:0:0", peerCurrentGI, peerCurrentGI)

	return a.SetGIString(ctx, resource, volume, device, peerNodeID, gi)
}

// SetGIString is the general form of SetGI: it stamps an arbitrary,
// already-rendered GI string into the per-node-id v09 metadata slot.
// SetGI is the special case where current == bitmap == peerCurrentGI
// with no flags (the all-day0 skip-init-sync / SeedFromGI shape).
//
// Used by the satellite to reach the initial UpToDate state by
// writing metadata directly (the elected winner's local slot carries
// a random current-UUID + day0 bitmap-base + Consistent + UpToDate;
// the winner's peer slots carry day0 bitmap-base only) instead of
// force-promoting the device, which would mint a divergent current-
// UUID and force a full initial sync. Build the GI string with
// (GISeed).String() so the field/flag layout stays in one place.
//
// Same call-ordering contract as SetGI: AFTER create-md, BEFORE
// drbdadm up. `--node-id` is mandatory on DRBD 9.2+.
func (a *Adm) SetGIString(ctx context.Context, resource string, volume int32, device string, peerNodeID int32, gi string) error {
	target := fmt.Sprintf("%s/%d", resource, volume)

	_, err := a.exec.Run(ctx,
		"drbdmeta", "--force", drbdmetaNoMinor, "v09", device, "internal",
		"set-gi", "--node-id", strconv.Itoa(int(peerNodeID)), gi)
	if err != nil {
		return errors.Wrapf(err, "drbdmeta set-gi %s --node-id %d", target, peerNodeID)
	}

	return nil
}

// ForgetPeer reclaims a removed peer's slot in the metadata of every
// volume of resource, through the kernel: `drbdsetup forget-peer <res>
// <peer-node-id>`. Run it after `del-peer`, while the resource is up.
//
// Without it, `del-peer` only severs the kernel connection; the metadata
// still records the departed peer's GI and bitmap slot. After enough
// permanent node removals the v09 layout runs out of its
// `--max-peers` slots and the next replica add fails.
//
// The kernel clears the slot in memory on every volume and syncs the
// metadata itself, and refuses while a connection to that node still
// exists, which is what upstream drbdadm does first too. drbdmeta is not
// used here: on a disk the kernel has attached it would rewrite the whole
// superblock under the kernel, whose next metadata write reverts the
// change, and a kernel write between drbdmeta's read and its write would
// be lost.
func (a *Adm) ForgetPeer(ctx context.Context, resource string, peerNodeID int32) error {
	_, err := a.exec.Run(ctx, "drbdsetup", "forget-peer", resource, strconv.Itoa(int(peerNodeID)))
	if err != nil {
		return errors.Wrapf(err, "drbdsetup forget-peer %s %d", resource, peerNodeID)
	}

	return nil
}

// DelPeerByNodeID removes the kernel's connection to the peer with the
// given node-id, through `drbdsetup del-peer <resource> <node-id>`, the
// call LINSTOR's satellite makes for a peer being deleted. Unlike
// DelPeer it does not resolve the peer through the .res, which by then
// may name the same node under a different node-id.
func (a *Adm) DelPeerByNodeID(ctx context.Context, resource string, peerNodeID int32) error {
	_, err := a.exec.Run(ctx, "drbdsetup", "del-peer", resource, strconv.Itoa(int(peerNodeID)))
	if err != nil {
		return errors.Wrapf(err, "drbdsetup del-peer %s %d", resource, peerNodeID)
	}

	return nil
}

// DelPeer disconnects and forgets a peer node for the given resource.
// Run this BEFORE rewriting the .res file with the peer removed —
// drbdadm needs the peer's `on <peer>` block in the .res to resolve
// its node-id. Running adjust on a .res that no longer mentions the
// peer leaves the kernel's connection object alive in StandAlone
// state forever (drbdadm adjust never tears down connections, only
// adds / reconfigures them).
//
// `disconnect` first so a connected peer is quiesced; `del-peer`
// then removes the kernel-side connection slot entirely. Both
// commands are idempotent on already-detached peers; del-peer's
// "not defined in your config" failure mode is swallowed because
// it means there's nothing to delete (the .res was rewritten
// without the peer before drbdadm saw it — del-peer is a clean
// no-op in that branch).
func (a *Adm) DelPeer(ctx context.Context, resource, peerNode string) error {
	target := peerNode + ":" + resource

	// Best-effort disconnect — a peer that's already StandAlone
	// returns non-zero, which we don't care about here.
	_, _ = a.exec.Run(ctx, "drbdadm", "disconnect", target)

	out, err := a.exec.Run(ctx, "drbdadm", "del-peer", target)
	if err == nil {
		return nil
	}

	// drbdadm prints "'<peer>:<rd>' not defined in your config (for
	// this host)." when the .res no longer mentions the peer block.
	// The kernel slot we wanted to drop also wouldn't exist in that
	// state, so the operation has already converged.
	if strings.Contains(string(out), "not defined in your config") ||
		strings.Contains(err.Error(), "not defined in your config") {
		return nil
	}

	return errors.Wrapf(err, "drbdadm del-peer %s", target)
}

// Verify runs `drbdadm verify <resource>` to schedule an online
// data scan against peers. Out-of-sync blocks discovered during
// the scan surface in subsequent peer-device events2 frames as
// `out-of-sync:<KiB>`. Idempotent for already-verifying resources
// (drbdadm exits zero with a warning). Operator-recovery tool —
// no business-logic caller in the satellite, this exists so the
// operator-recovery surface can be wired up without re-shelling
// from arbitrary callers.
func (a *Adm) Verify(ctx context.Context, resource string) error {
	return a.run(ctx, "verify", resource)
}

// Invalidate runs `drbdadm invalidate <resource>` — marks local
// data Inconsistent and forces a full resync from a peer. The
// recovery counterpart to PrimaryForce: when the local replica
// is suspected corrupt (silent bit-rot, lower-disk fsck reported
// damage, etc.) the operator uses this to throw the local copy
// away and pull a fresh one. Requires at least one UpToDate peer
// — drbdadm refuses if no peer can be the resync source.
func (a *Adm) Invalidate(ctx context.Context, resource string) error {
	return a.run(ctx, "invalidate", resource)
}

// NewCurrentUUID runs `drbdadm new-current-uuid <resource>` —
// bumps the current generation UUID. Used in split-brain recovery
// (UG9 §7.4.1): after manually picking a survivor and connecting,
// the operator stamps a fresh current-UUID on the survivor so
// the other side recognises it as the new generation source on
// the next handshake. No business-logic caller; pure operator
// recovery tool.
func (a *Adm) NewCurrentUUID(ctx context.Context, resource string) error {
	return a.run(ctx, "new-current-uuid", resource)
}

// MintLateAddSource makes THIS node an UpToDate source for every LOCAL
// Inconsistent volume of `resource`, so the Inconsistent peers can
// SyncTarget from it (BUG-048, the all-Inconsistent late-add wedge where
// NO replica ever won the volume's UpToDate seed).
//
// Why not `primary --force`: the existing late-add-promote ran
// `drbdadm primary --force <res>`, but the kernel REJECTS it with
// "(-16) Disk state is lower than outdated" whenever ANY volume of the
// resource is Inconsistent (stand-observed: the promote retried every
// throttle window and never took, the volume stayed Inconsistent on all
// replicas forever). `primary` is also resource-wide, so a single
// Inconsistent late volume blocks promoting the whole resource even though
// the sibling volumes are UpToDate.
//
// Instead, mint the source per-volume the way DRBD's own skip-initial-sync
// does: `drbdsetup new-current-uuid --clear-bitmap <minor>` marks the
// volume UpToDate with a clean bitmap. That call requires the volume's
// peers to be StandAlone, so the sequence is:
//
//  1. `drbdadm disconnect <res>` — quiesce every peer (resource-wide; DRBD
//     carries all volumes over one connection per peer). UpToDate sibling
//     volumes (vol-0/vol-1) are unaffected: on reconnect they re-handshake
//     at their shared UUID and stay Established (no resync).
//  2. for each LOCAL Inconsistent volume: `new-current-uuid --clear-bitmap
//     <minor>` → that volume flips UpToDate with a clean bitmap.
//  3. `drbdadm adjust <res>` — reconnect every peer. The peers, still
//     Inconsistent, now see an UpToDate source and SyncTarget from it.
//
// Data-safety: the late-added volume is genuinely fresh/empty on every
// replica (day0 lineage; this gate fires only when NO peer holds committed
// data — the caller's NeedsLateAddPromote enforces that), so minting an
// empty UpToDate source loses nothing — the Inconsistent peers were equally
// empty and simply adopt this clean copy. Gated by NeedsLateAddPromote
// (lowest-id node, no peer data, no Primary), so exactly one deterministic
// node mints the source and no split-brain race is possible.
//
// Returns the cleared minors (for logging) and the first error. A disconnect
// failure is best-effort-ignored (a peer already StandAlone is fine); a
// clear-bitmap or adjust failure surfaces.
func (a *Adm) MintLateAddSource(ctx context.Context, resource string) ([]int32, error) {
	out, err := a.status(ctx, resource, "--json")
	if err != nil {
		return nil, errors.Wrapf(err, "drbdsetup status %s", resource)
	}

	var status drbdsetupStatusRoot

	err = json.Unmarshal(out, &status)
	if err != nil || len(status) == 0 {
		return nil, errors.Wrapf(err, "parse drbdsetup status %s", resource)
	}

	var minors []int32

	for _, dev := range status[0].Devices {
		if DiskState(dev.DiskState) == DiskStateInconsistent {
			minors = append(minors, dev.Minor)
		}
	}

	if len(minors) == 0 {
		return nil, nil
	}

	// Best-effort disconnect of all peers — new-current-uuid --clear-bitmap
	// requires StandAlone; a peer already StandAlone returns non-zero, which
	// we ignore.
	_, _ = a.exec.Run(ctx, "drbdadm", "disconnect", resource)

	for _, minor := range minors {
		_, mintErr := a.exec.Run(ctx, "drbdsetup", "new-current-uuid",
			"--clear-bitmap", strconv.Itoa(int(minor)))
		if mintErr != nil {
			// Reconnect before bailing so a half-applied mint does not
			// leave the resource StandAlone.
			_ = a.run(ctx, "adjust", resource)

			return minors, errors.Wrapf(mintErr,
				"new-current-uuid --clear-bitmap %d", minor)
		}
	}

	// Reconnect every peer; the Inconsistent peers now SyncTarget from the
	// freshly-UpToDate local volumes.
	err = a.run(ctx, "adjust", resource)
	if err != nil {
		return minors, errors.Wrapf(err, "adjust %s after mint", resource)
	}

	return minors, nil
}

// SuspendIO runs `drbdadm suspend-io <resource>` — freezes the
// resource's block-I/O path on the local satellite so a backing
// snapshot (LVM-thin / ZFS / file) captures bytes at a stable
// point. Mirrors upstream LINSTOR's CtrlSnapshotCrtApiCallHandler
// suspend-io broadcast (controller/.../CtrlSnapshotCrtApiCallHandler.java
// around setSuspendIO(true) → updateSatellites → ack); the
// per-satellite SnapshotReconciler invokes this in Phase 1 of the
// `suspend → take → resume` orchestration so two diskful replicas
// don't capture divergent bytes while the application writer
// streams traffic. Bug 351.
//
// Why drbdadm not drbdsetup: drbdsetup's `suspend-io` subcommand
// takes a minor number or `/dev/drbdN` path, not a resource name —
// passing a resource name yields `exit 20: Cannot determine minor
// device number of device '<res>'`. drbdadm resolves the resource
// name to its kernel minor via the local .res file and forwards to
// drbdsetup correctly. Idempotent on a freshly-suspended resource
// — the kernel folds a second suspend-io into a no-op.
func (a *Adm) SuspendIO(ctx context.Context, resource string) error {
	_, err := a.exec.Run(ctx, "drbdadm", "suspend-io", resource)
	if err != nil {
		return errors.Wrapf(err, "drbdadm suspend-io %s", resource)
	}

	return nil
}

// ResumeIO runs `drbdadm resume-io <resource>` — the
// counterpart to SuspendIO. MUST be called on every node the
// controller broadcast SuspendIO to, even on the abort path: a
// partially-acked suspend followed by no resume leaves the
// remaining peers' I/O frozen forever (application traffic
// hangs). The controller-side SnapshotReconciler unconditionally
// flips Spec.SuspendIO=false on Phase 3 (or on any per-node
// Failed) so this fires on every targeted node. Bug 351.
//
// Why drbdadm not drbdsetup: same as SuspendIO above — drbdsetup
// resume-io takes a kernel minor, not a resource name. drbdadm
// resolves res→minor via .res file and forwards to drbdsetup.
//
// Idempotent on a resource that's already running — the kernel
// folds a second resume-io into a no-op, so a retry after a
// crashed satellite never wedges anything.
func (a *Adm) ResumeIO(ctx context.Context, resource string) error {
	_, err := a.exec.Run(ctx, "drbdadm", "resume-io", resource)
	if err != nil {
		return errors.Wrapf(err, "drbdadm resume-io %s", resource)
	}

	return nil
}

// PauseSync runs `drbdadm pause-sync <resource>` — temporarily
// halts an in-flight resync without tearing down the connection.
// Used as an operator throttle: long initial-sync on a fresh
// replica monopolises lower-disk + network I/O; the operator
// pauses it during business hours and resumes it overnight.
// Idempotent: an already-paused resource stays paused.
func (a *Adm) PauseSync(ctx context.Context, resource string) error {
	return a.run(ctx, "pause-sync", resource)
}

// ResumeSync runs `drbdadm resume-sync <resource>` — counterpart
// to PauseSync. Lets a paused resync resume from its checkpoint;
// no work is repeated.
func (a *Adm) ResumeSync(ctx context.Context, resource string) error {
	return a.run(ctx, "resume-sync", resource)
}

// Outdate runs `drbdadm outdate <resource>` — explicitly marks
// the local replica's disk state as Outdated. Used in fencing
// patterns (UG9 §7.6): an external fence agent observes that
// this node lost quorum or got partitioned and stamps Outdated
// so the kernel refuses to serve I/O until a peer brings it back
// UpToDate via resync. No business-logic caller; the satellite
// relies on automatic quorum-driven outdating today, but the
// operator-recovery surface needs a manual override too.
func (a *Adm) Outdate(ctx context.Context, resource string) error {
	return a.run(ctx, "outdate", resource)
}

// ApplyAL runs `drbdadm apply-al <resource>` — manually applies
// the on-disk activity log to the lower disk. Needed before
// promote-after-crash when the kernel surfaces `ERR_NEED_APPLY_AL`
// (drbdsetup exit 167): a dirty activity log from a non-clean
// shutdown must be replayed onto the backing storage before the
// resource can be promoted to Primary, otherwise stale extents
// in the AL would be read as authoritative bytes.
func (a *Adm) ApplyAL(ctx context.Context, resource string) error {
	return a.run(ctx, "apply-al", resource)
}

// WipeMd runs `drbdmeta --force - v09 <device> internal
// wipe-md` — the deliberate-wipe counterpart to CreateMD. Zeroes
// the metadata block on the lower disk so a subsequent CreateMD
// starts from a clean slate. Operator-recovery use case: a
// permanently-removed peer's lower disk is being recycled for a
// new replica and the stale GI/bitmap state must be erased
// before the new metadata is written.
//
// `--force` is required because the in-place mutation rejects
// in-use metadata without it. Caller MUST guarantee the resource
// is not currently loaded in the kernel; running wipe-md on a
// live replica destroys the GI tuple the kernel needs and the
// resource will refuse to come up afterwards.
func (a *Adm) WipeMd(ctx context.Context, resource string, volume int32, device string) error {
	target := fmt.Sprintf("%s/%d", resource, volume)

	_, err := a.exec.Run(ctx,
		"drbdmeta", "--force", drbdmetaNoMinor, "v09", device, "internal",
		"wipe-md")
	if err != nil {
		return errors.Wrapf(err, "drbdmeta wipe-md %s", target)
	}

	return nil
}

// ShowGI runs `drbdmeta --force - v09 <device> internal
// show-gi` and returns the raw stdout — the on-disk generation
// UUID tuple, peer slot table, and bitmap-UUID per peer. Used
// for verification (compare against a peer's view to triage
// split-brain) and as the source data for GetGI.
//
// Output shape (drbdmeta v09 show-gi):
//
//	+--<  Current data generation UUID  >-
//	| 78A0DDDABCDEF000
//	+--<  Bitmap's base data generation UUID  >-
//	| 78A0DDDABCDEF000
//	+--<  Historical generation UUIDs  >-
//	| 0000000000000000
//	...
//
// Callers wanting just the current UUID should prefer GetGI, which
// returns the parsed scalar.
func (a *Adm) ShowGI(ctx context.Context, resource string, volume int32, device string) ([]byte, error) {
	target := fmt.Sprintf("%s/%d", resource, volume)

	out, err := a.exec.Run(ctx,
		"drbdmeta", "--force", drbdmetaNoMinor, "v09", device, "internal",
		"show-gi")
	if err != nil {
		return nil, errors.Wrapf(err, "drbdmeta show-gi %s", target)
	}

	return out, nil
}

// GetGI is the parsed counterpart to ShowGI — runs the same
// `drbdmeta ... internal get-gi` subcommand (the terser variant
// that emits just the GI tuple, suitable for scripted comparison)
// and returns the trimmed string. The tuple shape is
// `<current>:<bitmap>:<history0>:<history1>` matching the format
// SetGI accepts, so callers can round-trip through SetGI after a
// fix-up. Useful for split-brain triage: compare GetGI output on
// each replica, pick a survivor, SetGI the others against it.
func (a *Adm) GetGI(ctx context.Context, resource string, volume int32, device string) (string, error) {
	target := fmt.Sprintf("%s/%d", resource, volume)

	out, err := a.exec.Run(ctx,
		"drbdmeta", "--force", drbdmetaNoMinor, "v09", device, "internal",
		"get-gi", "--node-id", "0")
	if err != nil {
		return "", errors.Wrapf(err, "drbdmeta get-gi %s", target)
	}

	return strings.TrimSpace(string(out)), nil
}

// CurrentGI returns just the current-UUID (the first colon field of
// the GI tuple) for one volume, read from on-disk metadata via
// GetGI. Empty string (not an error) when the tuple can't be parsed,
// so callers can leave an observed CurrentGI unclaimed and keep the
// seed-safety gate conservative.
//
// Why the observer needs this: on DRBD 9.3.2 `drbdsetup events2
// --full` / `status --json` do NOT emit the current-uuid on device
// frames, so the events2-sourced CurrentGI is always empty there. The
// seed-safety gates' day0-sibling discriminator (isDay0SeededVolume)
// compares a peer's observed CurrentGI against the deterministic day0
// value to let a staggered late replica skip the initial sync;
// without an observed CurrentGI it can never fire. The `get-gi
// --node-id 0` read works on an active (kernel-attached) device via
// `--force`; the device-level current-UUID is the same in every
// node-id slot, so node-id 0 is representative.
func (a *Adm) CurrentGI(ctx context.Context, resource string, volume int32, device string) (string, error) {
	tuple, err := a.GetGI(ctx, resource, volume, device)
	if err != nil {
		return "", err
	}

	return currentOfGITuple(tuple), nil
}

// KernelCurrentGI returns the current-UUID the kernel holds for one
// volume, through `drbdsetup get-gi <resource> <peer-node-id>
// <volume>`. drbdsetup answers from the device statistics over
// netlink; it does not open the backing device, so udev sees no close
// and sends no change uevent. drbdmeta does, for the device and each
// of its partitions.
//
// The kernel copy is also the one DRBD acts on. A write that mints a
// new current UUID syncs it to disk at once, but other GI changes
// reach the disk only with md_sync_timer, up to 5 s later.
//
// drbdsetup needs a peer device to name the volume by, so a replica
// with no peer has to be read with CurrentGI. Empty string (not an
// error) when the tuple can't be parsed, as CurrentGI.
func (a *Adm) KernelCurrentGI(ctx context.Context, resource string, peerNodeID, volume int32) (string, error) {
	out, err := a.exec.Run(ctx, "drbdsetup", "get-gi", resource,
		strconv.Itoa(int(peerNodeID)), strconv.Itoa(int(volume)))
	if err != nil {
		return "", errors.Wrapf(err, "drbdsetup get-gi %s/%d peer %d", resource, volume, peerNodeID)
	}

	return currentOfGITuple(strings.TrimSpace(string(out))), nil
}

// currentOfGITuple returns the current-UUID of a get-gi tuple, upper
// case, or empty when the tuple has none.
func currentOfGITuple(tuple string) string {
	current, _, found := strings.Cut(tuple, ":")
	if !found || current == "" {
		return ""
	}

	return strings.ToUpper(current)
}

// StatusResources runs `drbdsetup status` and returns the names of
// every resource the local kernel currently owns. Used by the
// orphan-diskless sweeper (Scenario 5.34) to cross-reference
// kernel-resident resources against Resource CRDs placed on this
// node; anything in the kernel but missing from the CRD set is a
// candidate for `drbdadm down` cleanup.
//
// drbdsetup status output convention: every resource starts at
// column 0 with `<name> role:<role> [...]`; per-volume / per-peer
// lines are indented. We parse the first non-empty whitespace-token
// of every column-0 line — robust against drbdsetup format additions
// (new tail fields don't affect the resource-name slot).
//
// A non-zero exit from drbdsetup with the typical "no resources
// defined" message returns an empty slice + nil error: a kernel
// with no DRBD resources is a valid steady state, not a failure.
func (a *Adm) StatusResources(ctx context.Context) ([]string, error) {
	out, err := a.status(ctx)
	if err != nil {
		// `No currently configured DRBD found.` (kernel module loaded
		// but zero resources) and friends all bubble up non-zero. Treat
		// as "empty kernel" so the sweeper just runs a no-op cycle.
		if strings.Contains(string(out), "No currently configured DRBD") ||
			strings.Contains(err.Error(), "No currently configured DRBD") {
			return nil, nil
		}

		return nil, errors.Wrap(err, "drbdsetup status")
	}

	var names []string

	for line := range strings.SplitSeq(string(out), "\n") {
		// Indented lines describe connections / volumes inside a
		// resource block — skip. Blank lines separate resources.
		if line == "" || line[0] == ' ' || line[0] == '\t' {
			continue
		}

		// First whitespace-token is the resource name.
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}

		// Bug 264 (P3): drbdsetup text output emits `# ...` banner
		// or comment lines in some environments (wrapper scripts,
		// kernel-side configuration hints). Without this guard the
		// column-0 `#` token was misread as a resource named "#"
		// and the orphan-sweeper looped every 5 minutes on
		// `drbdadm down #` — which always failed with
		// `no resources defined!`. Comments have always been the
		// documented convention for drbdsetup text output; the
		// JSON variant has no such ambiguity.
		if strings.HasPrefix(fields[0], "#") {
			continue
		}

		names = append(names, fields[0])
	}

	return names, nil
}

// IsLoaded reports whether the kernel currently owns a DRBD slot
// for the named resource. Used to detect the post-`drbdadm down`
// state where the on-disk .res + `.md-created` marker still
// describe a resource but the kernel slot is gone — running
// `drbdadm adjust` in that state fails with `(158) Unknown
// resource` because adjust only reconciles already-loaded
// kernel state, it doesn't bootstrap missing resources. The
// reconciler consults this probe and falls back to `drbdadm up`
// (which performs new-resource + new-path + attach + connect)
// to revive the slot, then proceeds with adjust as normal.
//
// Convention:
//   - zero exit + non-empty stdout → loaded (true)
//   - non-zero exit OR empty stdout → not loaded (false)
//   - error-text / stdout containing "No currently configured
//     DRBD found" is folded into the not-loaded case too — that's
//     drbdsetup's verbatim message when the kernel module is
//     present but the named resource isn't.
//
// Returning false + nil error is the dominant "absent" signal so
// callers don't need to branch on the error type. A status that did
// not answer is the exception and fails with ErrStatusTimeout: the
// slot may well be loaded and holding its backing disk, and a caller
// that read it as absent would go on to reclaim that disk.
func (a *Adm) IsLoaded(ctx context.Context, resource string) (bool, error) {
	out, err := a.status(ctx, resource)
	if errors.Is(err, ErrStatusTimeout) {
		return false, err
	}

	if err != nil {
		// Any non-zero exit is treated as "absent": the dominant
		// failure mode is `drbdsetup status` returning exit 10 +
		// "No currently configured DRBD found", but other non-zero
		// codes (e.g. transient netlink hiccups) also indicate the
		// kernel doesn't have a usable view of the slot, which is
		// the trigger for the `drbdadm up` recovery path. Surface
		// false + nil so the caller doesn't need to branch.
		return false, nil //nolint:nilerr // non-zero exit is the "kernel slot absent" signal, not a bubble-up error
	}

	return strings.TrimSpace(string(out)) != "", nil
}

// KernelMyNodeID returns the kernel resource's OWN DRBD node-id
// (the my-node-id burned into the slot at `drbdadm up` time) by
// parsing `drbdsetup status <res> --json`. Returns (-1, false) when
// the kernel has no slot for the resource (not loaded) or the status
// is unparseable - callers treat "unknown" as "nothing to reconcile"
// rather than acting on a guess.
//
// Why (Bug 360): `drbdadm up`/`new-resource` burns the .res's local
// `node-id` into kernel state permanently. If first-activation rendered
// the .res with node-id 0 (because the controller had not yet stamped
// Status.DRBDNodeID for the local node), the kernel my-id sticks at 0
// even after the .res is later re-rendered with the correct id -
// `drbdadm adjust` cannot rewrite a loaded resource's my-id. The only
// fix is `down` + re-`up`; the self-heal path needs this reader to
// detect the mismatch (kernel my-id != allocated Status.DRBDNodeID).
func (a *Adm) KernelMyNodeID(ctx context.Context, resource string) (int32, bool) {
	out, err := a.status(ctx, resource, "--json")
	if err != nil {
		return -1, false
	}

	var status drbdsetupStatusRoot

	err = json.Unmarshal(out, &status)
	if err != nil {
		return -1, false
	}

	if len(status) == 0 || status[0].NodeID == nil {
		return -1, false
	}

	return *status[0].NodeID, true
}

// AnyConnectedPeerHasData probes `drbdsetup status <res> --json` and
// reports whether ANY peer connection currently exposes committed data
// — a peer-device in `peer-disk-state` UpToDate / Consistent / Outdated.
//
// Bug 342 force-promote gate: the satellite calls this immediately
// before `drbdadm primary --force` on a fresh replica's first
// activation. Force-primary mints a brand-new Current UUID; if a peer
// already holds the real data + UUID (the relocate / physical-`r d`-
// then-`r c` case) the peer then declines the GI handshake
// (`uuid_compare()=unrelated-data` → `Unrelated data, aborting!`) and
// the new replica wedges StandAlone. When this returns true the
// satellite SKIPS the force-primary so the fresh replica stays
// Inconsistent and SyncTargets from the data-bearing peer (full resync,
// always data-safe).
//
// This is the RACE-FREE backstop to the dispatcher's CRD-status gate
// (anyDiskfulPeerHasData): the .res has already been adjusted+connected
// by the time finishDRBDApply runs, so the peer's disk state is
// observable directly from the kernel — immune to the apiserver
// cache-trail that can leave a freshly-recreated replica's peer Status
// looking empty/Inconsistent at BuildDesired time.
//
// Conservative: returns false on any other probe/parse failure (kernel slot
// absent, status non-zero, malformed JSON) so a genuinely-fresh RD
// — where no peer has data and the probe legitimately finds nothing —
// still force-primaries (Bug 77 / first-replica seed preserved). The
// only states that gate the promote are the three committed-data ones;
// a fresh, never-promoted peer reports Inconsistent (or no connection
// yet) and does NOT block.
//
// A status that did not answer reports true: it says nothing about the
// peers, and the only caller forces primary on false.
func (a *Adm) AnyConnectedPeerHasData(ctx context.Context, resource string) bool {
	out, err := a.status(ctx, resource, "--json")
	if errors.Is(err, ErrStatusTimeout) {
		return true
	}

	if err != nil {
		return false
	}

	var status drbdsetupStatusRoot

	err = json.Unmarshal(out, &status)
	if err != nil || len(status) == 0 {
		return false
	}

	for _, conn := range status[0].Connections {
		for _, pd := range conn.PeerDevices {
			switch DiskState(pd.PeerDiskState) {
			case DiskStateUpToDate, DiskStateConsistent, DiskStateOutdated:
				return true
			case DiskStateDiskless, DiskStateAttaching, DiskStateDetaching,
				DiskStateFailed, DiskStateNegotiating, DiskStateInconsistent,
				DiskStateDUnknown:
				// No committed data on this peer-device; keep scanning.
			default:
				// Unknown/empty state — treat as "no data".
			}
		}
	}

	return false
}

// AnyConnectedPeerHasDataForVolume is the per-volume variant of
// AnyConnectedPeerHasData. It returns true only when at least one
// connected peer's peer-device for the given volume number is in
// `UpToDate` / `Consistent` / `Outdated`. Used by Bug B.4 path:
// `linstor vd c <rd> N` adds a NEW volume to a running RD whose
// existing volumes are already UpToDate on every peer — the
// per-RD probe sees UpToDate peer-devices for the OLD volumes
// and falsely refuses the day0 skip-init-sync seed for the NEW
// volume, leaving it Inconsistent forever. Per-volume scoping
// surfaces the truth: the new volume's peer-devices are
// Inconsistent / not-yet-attached, so the seed proceeds.
//
// Identical conservative semantics to the RD-scoped variant:
// returns false on any probe / parse failure or when the volume
// has no matching peer-devices in any connection (i.e. nobody
// is connected with the new minor yet — that is the "fresh
// volume" steady state, no peer holds data for it).
func (a *Adm) AnyConnectedPeerHasDataForVolume(ctx context.Context, resource string, volNumber int32) bool {
	out, err := a.status(ctx, resource, "--json")
	if err != nil {
		return false
	}

	var status drbdsetupStatusRoot

	err = json.Unmarshal(out, &status)
	if err != nil || len(status) == 0 {
		return false
	}

	for _, conn := range status[0].Connections {
		for _, pd := range conn.PeerDevices {
			if pd.VolumeNumber != volNumber {
				continue
			}

			switch DiskState(pd.PeerDiskState) {
			case DiskStateUpToDate, DiskStateConsistent, DiskStateOutdated:
				return true
			case DiskStateDiskless, DiskStateAttaching, DiskStateDetaching,
				DiskStateFailed, DiskStateNegotiating, DiskStateInconsistent,
				DiskStateDUnknown:
				// No committed data on this peer-device; keep scanning.
			default:
				// Unknown/empty state — treat as "no data".
			}
		}
	}

	return false
}

// LocalVolumeUpToDate reports whether the local disk of the volume is UpToDate
// in the kernel. False when the kernel does not answer.
func (a *Adm) LocalVolumeUpToDate(ctx context.Context, resource string, volNumber int32) bool {
	res, ok := a.kernelState(ctx, resource)

	return ok && localVolumeState(res.Devices, volNumber) == DiskStateUpToDate
}

// NoReplicaHoldsVolume reports whether the kernel sees every replica of the
// volume and none has its data: the local disk is Inconsistent, and each peer
// is Connected with a disk that is Inconsistent, or is configured without one. A
// peer that is not connected, whose disk is still being attached, or who lost
// its disk, may hold the data, so it answers false, as does a kernel that does
// not answer.
func (a *Adm) NoReplicaHoldsVolume(ctx context.Context, resource string, volNumber int32) bool {
	res, ok := a.kernelState(ctx, resource)
	if !ok || localVolumeState(res.Devices, volNumber) != DiskStateInconsistent {
		return false
	}

	for _, conn := range res.Connections {
		if ConnectionState(conn.ConnectionStr) != ConnectionStateConnected || !peerVolumeIsBlank(conn.PeerDevices, volNumber) {
			return false
		}
	}

	return true
}

// peerVolumeIsBlank reports whether a peer has no data of the volume and will
// not turn out to have any: its disk is Inconsistent, or it was never meant to have one.
func peerVolumeIsBlank(devices []drbdsetupStatusPeerDevice, volNumber int32) bool {
	for _, dev := range devices {
		if dev.VolumeNumber == volNumber {
			state := DiskState(dev.PeerDiskState)

			return state == DiskStateInconsistent || state == DiskStateDiskless && dev.PeerClient
		}
	}

	return false
}

// localVolumeState is the local disk state of the volume, "" when the kernel
// has no such volume.
func localVolumeState(devices []drbdsetupStatusDevice, volNumber int32) DiskState {
	for _, dev := range devices {
		if dev.VolumeNumber == volNumber {
			return DiskState(dev.DiskState)
		}
	}

	return ""
}

// SafeForMkfsRetryPromote probes `drbdsetup status <res> --json` and
// reports whether a promote→mkfs→demote retry is provably safe to run
// RIGHT NOW on this node without the dispatcher's auto-primary
// blessing (the BUG-028 latch-free mkfs retry; see the satellite's
// latchFreeMkfsRetryAllowed for the full story of the false
// RD.Spec.Initialized latch that kills the auto-primary election).
//
// Returns true ONLY when ALL hold:
//
//   - the local role is NOT Primary (we are about to promote; an
//     already-Primary local slot means some consumer or a previous
//     dance holds the device — let it finish);
//   - every local volume is diskful UpToDate (the retry exists to add
//     a missing filesystem to a HEALTHY converged replica set, never
//     to promote an Inconsistent local copy);
//   - NO peer is Primary (an external promoter — drbd-reactor's RWX
//     mount loop — may briefly hold the device; the caller simply
//     retries on a later reconcile once it has demoted again);
//   - every connected peer-device is UpToDate or an intentional
//     Diskless witness. UpToDate-while-Connected means the peer is in
//     the SAME data generation as the local volume (bit-identical), so
//     `primary --force` mints nothing unrelated and the subsequent
//     mkfs writes replicate to copies that already equal ours. ANY
//     other peer-disk state (Inconsistent, DUnknown of a disconnected
//     peer, Negotiating, …) vetoes — a disconnected diskful peer could
//     be an offline data holder, and forcing primary against one is
//     exactly the Bug 342 unrelated-data wedge.
//
// Conservative on any probe / parse failure: returns false, the retry
// just waits for the next reconcile.
func (a *Adm) SafeForMkfsRetryPromote(ctx context.Context, resource string) bool {
	out, err := a.status(ctx, resource, "--json")
	if err != nil {
		return false
	}

	var status drbdsetupStatusRoot

	err = json.Unmarshal(out, &status)
	if err != nil || len(status) == 0 {
		return false
	}

	res := status[0]

	if Role(res.Role).IsPrimary() {
		return false
	}

	if !localIsUpToDate(res.Devices) {
		return false
	}

	for _, conn := range res.Connections {
		if Role(conn.PeerRole).IsPrimary() {
			return false
		}

		for _, pd := range conn.PeerDevices {
			switch DiskState(pd.PeerDiskState) {
			case DiskStateUpToDate, DiskStateDiskless:
				// Lock-step sibling or intentional witness — safe.
			case DiskStateConsistent, DiskStateOutdated, DiskStateAttaching,
				DiskStateDetaching, DiskStateFailed, DiskStateNegotiating,
				DiskStateInconsistent, DiskStateDUnknown:
				return false
			default:
				// Unknown/empty token — refuse, conservative.
				return false
			}
		}
	}

	return true
}

// Day0SiblingSetConnected probes `drbdsetup status <res> --json` and
// reports whether the ENTIRE configured replica set is currently
// visible to the kernel as a promote-safe day0 candidate set (the
// BUG-028 first-activation mkfs bypass; the GI-level day0 proof is the
// satellite's, this is only the connectivity/coverage half):
//
//   - the local role is NOT Primary and every local volume is diskful
//     UpToDate (the elected winner seeded UpToDate via set-gi);
//   - NO peer is Primary (an external promoter mid-grab defers the
//     bypass to the latch-free retry, which handles foreign Primaries);
//   - every connected peer-device is UpToDate or Diskless;
//   - a peer-device whose state is still unknown (DUnknown — the
//     connection has not handshaken) is tolerated ONLY when the peer is
//     named in disklessPeers (an intentional diskless witness carries
//     no data by construction). An un-handshaken DISKFUL peer refuses:
//     it could be an offline data holder, and both `primary --force`
//     and mkfs against it are the Bug 342 unrelated-data / data-loss
//     wedge.
//
// Why this exists: the dispatcher's CRD-level PeerHasData treats an
// UpToDate sibling whose CurrentGI has not been OBSERVED yet (the
// get-gi backfill is best-effort) as data-bearing. On a fresh day0
// race that conservatism is FALSE and would permanently cost the
// one-shot first-activation mkfs. The kernel coverage here, combined
// with the satellite's local-GI==day0 proof (a Connected+UpToDate peer
// necessarily shares the local data generation), strictly supersedes
// the CRD signal: every case PeerHasData correctly protects is also
// refused here (a real connected data peer forces local GI != day0; a
// disconnected diskful peer is DUnknown).
//
// Conservative on any probe / parse failure: returns false.
func (a *Adm) Day0SiblingSetConnected(ctx context.Context, resource string, disklessPeers map[string]bool) bool {
	out, err := a.status(ctx, resource, "--json")
	if err != nil {
		return false
	}

	var status drbdsetupStatusRoot

	err = json.Unmarshal(out, &status)
	if err != nil || len(status) == 0 {
		return false
	}

	res := status[0]

	if Role(res.Role).IsPrimary() || !localIsUpToDate(res.Devices) {
		return false
	}

	for _, conn := range res.Connections {
		if Role(conn.PeerRole).IsPrimary() {
			return false
		}

		for _, pd := range conn.PeerDevices {
			switch DiskState(pd.PeerDiskState) {
			case DiskStateUpToDate, DiskStateDiskless:
				// Lock-step sibling or intentional witness — safe.
			case DiskStateDUnknown:
				if !disklessPeers[conn.PeerName] {
					return false
				}
			case DiskStateConsistent, DiskStateOutdated, DiskStateAttaching,
				DiskStateDetaching, DiskStateFailed, DiskStateNegotiating,
				DiskStateInconsistent:
				return false
			default:
				// Unknown/empty token — refuse, conservative.
				return false
			}
		}
	}

	return true
}

// NeedsRecoveryPromote probes the live kernel via `drbdsetup status
// <res> --json` and reports whether THIS node should re-arm the
// auto-primary seed to unstick a fresh RD whose initial sync wedged
// (Bug 366). It is the kernel-truth predicate behind the satellite's
// steady-state recovery-promote self-heal — modelled on the existing
// AnyConnectedPeerHasData backstop, reading observed peer/disk state
// rather than any latched CRD flag.
//
// Why (Bug 366): on a brand-new 3-diskful RD blockstor reaches
// all-UpToDate via two mechanisms BOTH gated on the same predicate
// (a data-bearing diskful peer exists): the day0 skip-initial-sync GI
// seed and the lowest-node-id seed-primary election. When the three
// first-activation reconciles stagger, the replicas that seed first
// flip UpToDate; that flips the predicate true for the late replica,
// which then (a) declines its own day0 seed → comes up Inconsistent,
// and (b) vetoes the seed-primary election → NO replica is ever
// promoted Primary. With no Primary the late replica's resync stalls
// (dual SyncSource collide into resync-suspended:peer / done:0.00) and
// it sits Inconsistent forever (~2 in 7 cold creates).
//
// Returns true ONLY when ALL hold, so EXACTLY ONE node acts and the
// promote is data-safe + self-limiting:
//   - the local replica is diskful AND disk:UpToDate (a viable, fully
//     populated SyncSource — never promote an Inconsistent local);
//   - at least one connected diskful peer is disk:Inconsistent (the
//     wedge symptom — there is a peer that still needs a source);
//   - NO replica anywhere (local role nor any peer-role) is Primary
//     (a Primary already drives the sync; never disturb it);
//   - this node's my-node-id is the LOWEST among the UpToDate diskful
//     replicas (local + every UpToDate peer), so on a multi-UpToDate
//     RD a single deterministic node promotes — no split-brain race.
//
// Data-safety: every replica of a fresh RD shares the synthetic day0
// Current-UUID (the seed gate guarantees no divergence), so
// `drbdadm primary --force` here mints no unrelated UUID and the
// Inconsistent peer simply SyncTargets from this UpToDate source.
//
// Self-limiting: once the peer reaches UpToDate it is no longer
// Inconsistent, so the predicate stops holding and the self-heal never
// re-fires. Conservative on any probe/parse failure (returns false) —
// a missed promote just retries on the next reconcile.
func (a *Adm) NeedsRecoveryPromote(ctx context.Context, resource string) bool {
	out, err := a.status(ctx, resource, "--json")
	if err != nil {
		return false
	}

	var status drbdsetupStatusRoot

	err = json.Unmarshal(out, &status)
	if err != nil || len(status) == 0 || status[0].NodeID == nil {
		return false
	}

	res := status[0]

	// Local must be a fully-populated SyncSource: diskful + UpToDate.
	if !localIsUpToDate(res.Devices) {
		return false
	}

	// Never disturb an existing Primary anywhere in the RD.
	if Role(res.Role).IsPrimary() {
		return false
	}

	// Scan peers for the wedge symptom (a diskful peer Inconsistent), a
	// peer already Primary (veto), and whether any UpToDate peer outranks
	// us (only the lowest my-node-id among UpToDate replicas promotes).
	anyPeerInconsistent, weAreLowestUpToDate, peerPrimary := scanRecoveryPromotePeers(res.Connections, *res.NodeID)
	if peerPrimary {
		return false
	}

	return anyPeerInconsistent && weAreLowestUpToDate
}

// scanRecoveryPromotePeers inspects a resource's peer connections for the
// Bug 366 recovery-promote decision and reports: whether any diskful peer
// is WEDGED Inconsistent (the symptom that needs a forced SyncSource),
// whether this node still holds the lowest my-node-id among the UpToDate
// diskful replicas (so a single deterministic node promotes), and whether
// any peer is already Primary (a veto — a Primary already drives the sync).
//
// An Inconsistent peer that is being ACTIVELY resynced from this node
// (replication-state SyncSource — or WFBitMapS, the bitmap-exchange step
// immediately before it — with resync-suspended "no") is NOT the wedge:
// the sync machinery is already running and will finish on its own.
// Firing the recovery-promote there made every real initial sync
// (e.g. a fresh FILE_THIN 512M create, ~2 min on the loop substrate)
// churn a pointless `primary --force` → `secondary` cycle every throttle
// window for the whole duration. The genuine Bug 366 wedge state — dual
// SyncSource collapsed into resync-suspended:peer at done:0.00 — still
// qualifies, because there resync-suspended is NOT "no".
func scanRecoveryPromotePeers(conns []drbdsetupStatusConnection, myID int32) (bool, bool, bool) {
	var (
		anyPeerInconsistent bool
		weAreLowestUpToDate = true
		peerPrimary         bool
	)

	for _, conn := range conns {
		if Role(conn.PeerRole).IsPrimary() {
			peerPrimary = true
		}

		for _, pd := range conn.PeerDevices {
			switch DiskState(pd.PeerDiskState) {
			case DiskStateInconsistent:
				if !peerDeviceActivelySyncing(pd) {
					anyPeerInconsistent = true
				}
			case DiskStateUpToDate:
				// Another UpToDate diskful replica. The lowest
				// my-node-id among UpToDate replicas is the sole
				// promoter — defer if this peer outranks us.
				if conn.PeerNodeID < myID {
					weAreLowestUpToDate = false
				}
			case DiskStateConsistent, DiskStateOutdated, DiskStateDiskless,
				DiskStateAttaching, DiskStateDetaching, DiskStateFailed,
				DiskStateNegotiating, DiskStateDUnknown:
				// Not the wedge symptom and not a competing UpToDate
				// promoter; ignore.
			default:
				// Unknown/empty state — ignore.
			}
		}
	}

	return anyPeerInconsistent, weAreLowestUpToDate, peerPrimary
}

// peerDeviceActivelySyncing reports whether an Inconsistent peer device
// is already being driven to UpToDate by a live, unsuspended resync
// from this node: replication-state SyncSource (or WFBitMapS — the
// bitmap-exchange handshake step that immediately precedes SyncSource)
// with resync-suspended "no" (an empty token is treated as "no" for
// drbd-utils versions that omit the field when nothing is suspended).
// Such a peer needs no recovery-promote — the kernel finishes the sync
// on its own; promoting mid-sync only churns Primary/Secondary state.
func peerDeviceActivelySyncing(peerDev drbdsetupStatusPeerDevice) bool {
	switch peerDev.ReplicationState {
	case "SyncSource", "WFBitMapS":
	default:
		return false
	}

	return peerDev.ResyncSuspended == "no" || peerDev.ResyncSuspended == ""
}

// NeedsSoloPromote probes the live kernel via `drbdsetup status <res>
// --json` and reports whether THIS node is a lone, peerless diskful
// replica wedged below UpToDate — the case where a force-primary is the
// ONLY way to reach UpToDate because there is no peer to SyncTarget
// from.
//
// Why (solo diskless→diskful toggle wedge): when the operator flips the
// LAST/ONLY replica of an RD from diskless to diskful (r-full Phase 6:
// every prior diskful was deleted, a diskless witness re-added, then
// `r td -s <pool>`), the satellite carves a fresh lower disk and the
// replica comes up Inconsistent. Two upstream-aligned data-safety gates
// then conspire to leave it Inconsistent forever:
//
//   - the dispatcher suppresses the `auto-primary` seed on an
//     INITIALIZED RD (BuildDesired's `!rdInitialized(rd)` gate, the
//     respawn-StandAlone fix), so no force-primary / case-B UpToDate
//     winner seed fires;
//   - resolveVolumeSeed refuses the day0 skip when SkipInitialSync==false
//     (the offline-safety fix), so the replica is seeded to SyncTarget a
//     peer rather than declare itself UpToDate.
//
// Both are correct in their multi-replica intent: never fabricate an
// UpToDate-empty replica while a real data peer exists. But for a SOLO
// replica with ZERO peers there is no other copy to diverge from and no
// SyncSource to wait for — the operator's explicit toggle to diskful IS
// the instruction to make this the authoritative copy. NeedsRecoveryPromote
// cannot cover it: that predicate requires the local to be ALREADY
// UpToDate and a PEER to be Inconsistent — the exact inverse of the solo
// case. Hence this dedicated peerless predicate.
//
// Returns true ONLY when ALL hold, so the promote is data-safe and
// self-limiting:
//   - the kernel slot exists and reports a my-node-id;
//   - there are ZERO peer connections (a genuinely solo replica — never
//     act when any peer slot exists, where the recovery / SyncTarget
//     paths own convergence and a force-primary could mint a divergent
//     Current UUID);
//   - the local role is not already Primary (nothing to do);
//   - the local replica is diskful but NOT UpToDate (Inconsistent /
//     Consistent / Outdated): a diskless local has no disk to promote,
//     and an already-UpToDate local needs no promote.
//
// Self-limiting: once `primary --force` flips the lone slot to UpToDate
// the predicate stops holding, so it never re-fires. Conservative on any
// probe/parse failure (returns false) — a missed promote just retries on
// the next reconcile.
func (a *Adm) NeedsSoloPromote(ctx context.Context, resource string) bool {
	out, err := a.status(ctx, resource, "--json")
	if err != nil {
		return false
	}

	var status drbdsetupStatusRoot

	err = json.Unmarshal(out, &status)
	if err != nil || len(status) == 0 || status[0].NodeID == nil {
		return false
	}

	res := status[0]

	// Solo only: any peer connection means another replica exists, and
	// the recovery-promote / SyncTarget paths own convergence there. A
	// force-primary against a peer could mint a divergent Current UUID
	// and split-brain.
	if len(res.Connections) != 0 {
		return false
	}

	// Never disturb an already-Primary slot.
	if Role(res.Role).IsPrimary() {
		return false
	}

	// Promote only a diskful-but-not-UpToDate local: a diskless local
	// has no disk to promote, an already-UpToDate one needs none.
	return localIsDiskfulBelowUpToDate(res.Devices)
}

// localIsDiskfulBelowUpToDate reports whether the local replica has at
// least one diskful volume and EVERY diskful volume sits below UpToDate
// (Inconsistent / Consistent / Outdated). A Diskless device disqualifies
// the replica (nothing to promote); an empty device list (slot mid-
// negotiation) yields false — conservative. Used by NeedsSoloPromote to
// confirm a lone replica genuinely needs the force-primary nudge.
func localIsDiskfulBelowUpToDate(devices []drbdsetupStatusDevice) bool {
	if len(devices) == 0 {
		return false
	}

	for _, d := range devices {
		switch DiskState(d.DiskState) {
		case DiskStateInconsistent, DiskStateConsistent, DiskStateOutdated:
			// A diskful volume below UpToDate — the promote target.
		case DiskStateUpToDate, DiskStateDiskless, DiskStateAttaching,
			DiskStateDetaching, DiskStateFailed, DiskStateNegotiating,
			DiskStateDUnknown:
			// UpToDate (no promote needed), diskless (nothing to
			// promote), or a transient/failed state — do not act.
			return false
		default:
			return false
		}
	}

	return true
}

// localIsUpToDate reports whether at least one local diskful volume is
// UpToDate and none is in a non-UpToDate diskful state. A diskless
// local replica (no disk to be a SyncSource) yields false. Empty
// device list (slot mid-negotiation) yields false — conservative.
func localIsUpToDate(devices []drbdsetupStatusDevice) bool {
	if len(devices) == 0 {
		return false
	}

	for _, d := range devices {
		switch DiskState(d.DiskState) {
		case DiskStateUpToDate:
			// good
		case DiskStateDiskless, DiskStateInconsistent, DiskStateConsistent,
			DiskStateOutdated, DiskStateAttaching, DiskStateDetaching,
			DiskStateFailed, DiskStateNegotiating, DiskStateDUnknown:
			// Any non-UpToDate diskful volume disqualifies the local
			// replica as a clean SyncSource.
			return false
		default:
			return false
		}
	}

	return true
}

// NeedsLateAddPromote probes the live kernel via `drbdsetup status
// <res> --json` and reports whether THIS node must `primary --force`
// to unstick a LATE-ADDED volume that wedged Inconsistent on every
// diskful replica with no SyncSource (BUG-048, the concurrent two-VD
// add on a ≥3-diskful RD).
//
// Why a separate gate from NeedsRecoveryPromote / NeedsSoloPromote:
//   - NeedsRecoveryPromote requires the LOCAL to be already UpToDate and
//     a PEER Inconsistent — but in this wedge the local volume is ALSO
//     Inconsistent (no replica ever won the volume's UpToDate seed), so
//     that predicate can never fire. It is also gated by the dispatcher's
//     `auto-primary`, which is suppressed on an INITIALIZED RD (every
//     late-add lands on one) so the satellite-side maybeRecoveryPromote
//     short-circuits before even probing.
//   - NeedsSoloPromote requires ZERO peers; here peers exist.
//
// SPLIT-BRAIN SAFETY (the two gates that make this distinct from a day0
// bootstrap — without them the predicate misfired on a fresh RD's vol-0
// and two non-lowest nodes simultaneously force-primaried into
// split-brain):
//
//  1. A LATE-add wedge means the RD is PAST first activation, so at
//     least one local volume is already UpToDate (the earlier
//     volumes). A pure day0 bootstrap has NO UpToDate volume yet —
//     EVERY volume is transiently Inconsistent while the normal winner
//     election + auto-promote run. Requiring a local UpToDate sibling
//     means this predicate can NEVER fire during day0.
//  2. EVERY peer connection must be fully Connected with the wedged
//     volume's peer-disk OBSERVED. The lowest-node-id election is only
//     sound with COMPLETE peer information; at day0 t+1s peers are still
//     StandAlone / Connecting, so each node would see a partial peer set
//     and several could each conclude "I am lowest" → simultaneous
//     force-primary. Deferring until every peer is connected guarantees
//     every node computes the election over the same full set, so
//     EXACTLY ONE (the true lowest id) promotes.
//
// Beyond those, returns true ONLY when ALL hold, so the force-primary is
// data-safe + self-limiting:
//   - the kernel slot exists and reports a my-node-id;
//   - the local role is NOT Primary and NO peer is Primary;
//   - at least one LOCAL diskful volume is Inconsistent, and for EVERY
//     such volume NO connected peer exposes committed data
//     (peer-disk UpToDate / Consistent / Outdated) — the defining wedge;
//     a peer with data means SyncTarget instead (Bug 342 guard);
//   - none of those wedged volumes is already being actively resynced;
//   - this node's my-node-id is the LOWEST among the wedged volume's
//     diskful replicas.
//
// Data-safety: a fresh late-added volume's metadata was seeded at the
// deterministic day0 current-UUID on every replica (the seed path runs
// before bring-up), so `primary --force` here mints no UNRELATED UUID;
// the Inconsistent peers simply SyncTarget from this now-Primary source.
// Self-limiting: once the peers reach UpToDate the predicate stops
// holding. Conservative on any probe/parse failure → false.
func (a *Adm) NeedsLateAddPromote(ctx context.Context, resource string) bool {
	out, err := a.status(ctx, resource, "--json")
	if err != nil {
		return false
	}

	var status drbdsetupStatusRoot

	err = json.Unmarshal(out, &status)
	if err != nil || len(status) == 0 || status[0].NodeID == nil {
		return false
	}

	res := status[0]

	// Never disturb an existing Primary anywhere in the RD.
	if Role(res.Role).IsPrimary() {
		return false
	}

	for _, conn := range res.Connections {
		if Role(conn.PeerRole).IsPrimary() {
			return false
		}
	}

	// Gate 1 (split-brain safety): the RD must be PAST day0 — at least one
	// local volume already UpToDate. A pure day0 bootstrap has none, so
	// the predicate cannot misfire there.
	if !localHasUpToDateVolume(res.Devices) {
		return false
	}

	// Gate 2 (split-brain safety): every peer must be fully connected so
	// the lowest-node-id election runs over COMPLETE peer information.
	if !allPeersConnected(res.Connections) {
		return false
	}

	// Which local diskful volumes are wedged Inconsistent?
	wedged := localInconsistentVolumes(res.Devices)
	if len(wedged) == 0 {
		return false
	}

	// For every wedged volume: no peer may hold data (else SyncTarget),
	// none may be actively resyncing (else let it finish), and we must be
	// the lowest node-id among its non-diskless diskful replicas.
	for vol := range wedged {
		ok := lateAddVolumeNeedsLocalPromote(res.Connections, vol, *res.NodeID)
		if !ok {
			return false
		}
	}

	return true
}

// localHasUpToDateVolume reports whether at least one local device is
// UpToDate — the proof that the RD is past first activation (a day0
// bootstrap has every volume still Inconsistent). Gate 1 of the
// split-brain-safe NeedsLateAddPromote.
func localHasUpToDateVolume(devices []drbdsetupStatusDevice) bool {
	for _, d := range devices {
		if DiskState(d.DiskState) == DiskStateUpToDate {
			return true
		}
	}

	return false
}

// allPeersConnected reports whether EVERY peer connection is in the
// Connected connection-state. Gate 2 of NeedsLateAddPromote: the
// lowest-node-id promoter election is only sound with complete peer
// information, so any StandAlone / Connecting / unconnected peer (the
// day0 t+1s state) defers the self-heal. A resource with zero peer
// connections is NOT covered here (that is NeedsSoloPromote's domain) —
// returns false so the late-add gate never acts peerless.
func allPeersConnected(conns []drbdsetupStatusConnection) bool {
	if len(conns) == 0 {
		return false
	}

	for _, conn := range conns {
		if conn.ConnectionStr != "Connected" {
			return false
		}
	}

	return true
}

// localInconsistentVolumes returns the set of local volume numbers whose
// disk-state is Inconsistent. A volume in any other state (UpToDate,
// Diskless, Negotiating, …) is excluded — only a stuck-Inconsistent
// local volume is a late-add-promote candidate.
func localInconsistentVolumes(devices []drbdsetupStatusDevice) map[int32]struct{} {
	out := map[int32]struct{}{}

	for _, d := range devices {
		if DiskState(d.DiskState) == DiskStateInconsistent {
			out[d.VolumeNumber] = struct{}{}
		}
	}

	return out
}

// lateAddVolumeNeedsLocalPromote reports whether `vol` is a genuine
// late-add wedge that THIS node (myID) must force-primary: no connected
// peer exposes committed data for it, no peer is actively resyncing it,
// and myID is the lowest node-id among the volume's non-diskless diskful
// replicas. Conservative: any peer with data, any active resync, or any
// lower-id non-diskless peer returns false.
func lateAddVolumeNeedsLocalPromote(conns []drbdsetupStatusConnection, vol, myID int32) bool {
	weAreLowest := true

	for _, conn := range conns {
		for _, peerDev := range conn.PeerDevices {
			if peerDev.VolumeNumber != vol {
				continue
			}

			switch DiskState(peerDev.PeerDiskState) {
			case DiskStateUpToDate, DiskStateConsistent, DiskStateOutdated:
				// A peer holds real data — must SyncTarget from it, never
				// force-primary (Bug 342 unrelated-data guard).
				return false
			case DiskStateInconsistent:
				// A fellow wedged diskful replica. It competes for the
				// lowest-id promoter election; if it outranks us, defer.
				if conn.PeerNodeID < myID {
					weAreLowest = false
				}

				if peerDeviceActivelySyncing(peerDev) {
					// A live resync is already driving this volume — let
					// it finish rather than churn a promote.
					return false
				}
			case DiskStateAttaching, DiskStateNegotiating, DiskStateDUnknown:
				// BUG-048 (≥3-replica double-promoter wedge): a freshly
				// late-added volume on a LOWER-id diskful peer passes
				// through Attaching/Negotiating/DUnknown while its kernel
				// slot brings the new volume up — the peer has NOT yet
				// settled to Inconsistent. The old code treated these
				// transient states as "not a competing diskful promoter;
				// ignore", so a HIGHER-id node observing a lower-id peer
				// mid-bring-up wrongly concluded "I am lowest" and force-
				// primaried. Both the higher-id node AND the true-lowest
				// node (once it finished bring-up) then promoted, minting
				// divergent current-UUIDs → the volume wedged PausedSyncS /
				// StandAlone split-brain with no convergence (stand-observed
				// on 3-diskful: node-id 1 and node-id 0 both force-primaried
				// the same late volume). A lower-id peer in a transient
				// bring-up state is a real diskful replica that WILL win the
				// election, so defer to it. DUnknown is also the
				// connection-not-fully-negotiated state of a diskful peer —
				// deferring is the conservative, split-brain-safe choice
				// (the next reconcile re-evaluates once the peer settles).
				if conn.PeerNodeID < myID {
					weAreLowest = false
				}
			case DiskStateDiskless, DiskStateDetaching, DiskStateFailed:
				// Diskless witness (steady-state of a tiebreaker — never a
				// diskful promoter, deferring to it would deadlock the
				// promote) or a failed/detaching local-disk peer that holds
				// no data. Not a competing diskful promoter; ignore.
			default:
				// Unknown/empty — ignore.
			}
		}
	}

	return weAreLowest
}

// LateAddResyncKickVolumes probes the live kernel via `drbdsetup status
// <res> --json` and returns the LOCAL volume numbers whose late-add
// resync is STALLED and recoverable by a local `drbdadm invalidate
// <res>/<vol>` — the ≥3-replica concurrent late-add convergence wedge
// (BUG-048). Empty slice ⇒ nothing to do.
//
// Why `invalidate` and not disconnect/reconnect: every replica of a
// freshly late-added volume shares the deterministic day0 current-UUID,
// so a connection re-handshake (disconnect+adjust/connect) reads "same
// generation ⇒ no resync needed" and ABANDONS the dirty bitmap — leaving
// the volume Established/Inconsistent with out-of-sync frozen, a WORSE
// wedge. `drbdadm invalidate <res>/<vol>` instead explicitly discards the
// (empty, non-authoritative) LOCAL copy of that one volume and forces a
// full SyncTarget FROM an UpToDate peer — it works WITH the bitmap rather
// than re-deriving sync direction from the ambiguous day0 GI.
//
// The two stand-observed wedge signatures both reduce to "a local volume
// is below UpToDate, an UpToDate peer for it EXISTS, yet no live resync is
// pulling it up":
//
//   - "partial stall": one peer reached UpToDate (a real source) but THIS
//     replica is stuck WFBitMapT / PausedSyncT / Established with
//     out-of-sync frozen — the source fed another peer but not us.
//   - "dependency deadlock" (post-promote): once maybeLateAddPromote
//     force-primaries the lowest-id node to UpToDate, the remaining
//     Inconsistent replicas have an UpToDate peer but their resync stays
//     paused (resync-suspended:dependency/peer) — invalidate restarts it.
//
// A volume qualifies ONLY when ALL hold, so the invalidate is data-safe
// and self-limiting:
//   - the kernel slot exists and reports a my-node-id;
//   - NO replica anywhere (local nor any peer-role) is Primary — never
//     invalidate a volume an application may be writing (would discard
//     live data);
//   - at least one local volume is already UpToDate — the RD is PAST
//     first activation (a pure day0 bootstrap is excluded, same as
//     NeedsLateAddPromote gate 1), so this can never fire mid-bring-up;
//   - every peer connection is fully Connected (resync state is only
//     authoritative over a settled connection);
//   - the LOCAL volume is below UpToDate (Inconsistent/Outdated) — only a
//     non-authoritative local copy is ever discarded, never an UpToDate
//     one;
//   - a connected PEER is UpToDate for that SAME volume — the authoritative
//     source `invalidate` will SyncTarget from (without one, invalidate
//     has nothing to pull and would fail; maybeLateAddPromote owns minting
//     the source for the all-Inconsistent case);
//   - the volume is NOT already being actively SyncTarget-pulled
//     (replication-state SyncTarget with resync-suspended "no") — a live
//     resync finishes on its own and must not be churned.
//
// Conservative on any probe/parse failure → empty. Self-limiting: once a
// volume reaches UpToDate it no longer qualifies, so the predicate stops
// returning it.
func (a *Adm) LateAddResyncKickVolumes(ctx context.Context, resource string) []int32 {
	out, err := a.status(ctx, resource, "--json")
	if err != nil {
		return nil
	}

	var status drbdsetupStatusRoot

	err = json.Unmarshal(out, &status)
	if err != nil || len(status) == 0 || status[0].NodeID == nil {
		return nil
	}

	res := status[0]

	// Never invalidate a volume an application may be writing.
	if Role(res.Role).IsPrimary() {
		return nil
	}

	for _, conn := range res.Connections {
		if Role(conn.PeerRole).IsPrimary() {
			return nil
		}
	}

	// Gate: the RD must be PAST day0 (at least one local UpToDate volume),
	// so this can never misfire during a fresh RD's first-activation
	// bring-up where every volume is transiently Inconsistent.
	if !localHasUpToDateVolume(res.Devices) {
		return nil
	}

	// Gate: every peer fully Connected — the resync-state read is only
	// authoritative over a settled connection.
	if !allPeersConnected(res.Connections) {
		return nil
	}

	var kick []int32

	for _, dev := range res.Devices {
		if lateAddVolumeNeedsInvalidate(res.Connections, dev) {
			kick = append(kick, dev.VolumeNumber)
		}
	}

	return kick
}

// lateAddVolumeNeedsInvalidate reports whether THIS node's local `dev` is
// a stalled late-add volume that a local `invalidate` would recover: the
// local copy is below UpToDate (Inconsistent/Outdated), a connected peer
// is UpToDate for the volume (the SyncTarget source), and the volume is
// not already being actively pulled (SyncTarget/resync-suspended:no).
func lateAddVolumeNeedsInvalidate(conns []drbdsetupStatusConnection, dev drbdsetupStatusDevice) bool {
	// Only a genuinely-stuck Inconsistent local copy is invalidated.
	// Outdated is DELIBERATELY excluded: after an invalidate the volume
	// transits Inconsistent → (resync) → Outdated → UpToDate, and a fresh
	// SyncSource peer is briefly Outdated mid-handshake. Re-invalidating an
	// Outdated copy re-dirties a volume that is actually converging, which
	// FLAPS the resync (stand-observed: oos drops to 0, invalidate re-fires,
	// oos jumps back to full). Leaving Outdated alone lets the in-flight
	// resync finish.
	switch DiskState(dev.DiskState) {
	case DiskStateInconsistent:
		// Genuinely below-UpToDate and not a transient post-resync state —
		// the invalidate candidate.
	case DiskStateUpToDate, DiskStateConsistent, DiskStateOutdated,
		DiskStateDiskless, DiskStateAttaching, DiskStateDetaching,
		DiskStateFailed, DiskStateNegotiating, DiskStateDUnknown:
		return false
	default:
		return false
	}

	var (
		peerUpToDate   bool
		activeResyncIP bool
	)

	for _, conn := range conns {
		for _, peerDev := range conn.PeerDevices {
			if peerDev.VolumeNumber != dev.VolumeNumber {
				continue
			}

			if DiskState(peerDev.PeerDiskState) == DiskStateUpToDate {
				peerUpToDate = true
			}

			// Back off if ANY peer-device on this volume has a resync
			// actively in progress (either direction) — an invalidate now
			// would abort/re-dirty a converging resync and flap it.
			if peerDeviceResyncInProgress(peerDev) {
				activeResyncIP = true
			}
		}
	}

	return peerUpToDate && !activeResyncIP
}

// peerDeviceResyncInProgress reports whether this peer-device has a resync
// actively running or starting in EITHER direction — i.e. NOT stalled. A
// volume with any such peer-device is converging on its own and must not be
// invalidated (doing so re-dirties it and flaps the resync). True for
// SyncSource / SyncTarget / StartingSync* and for a WFBitMap* handshake
// that is NOT suspended (resync-suspended "no"/empty — the bitmap exchange
// is proceeding). A WFBitMap* / PausedSync* with a non-"no" resync-suspended
// is the STALLED wedge — that is NOT "in progress", so the kick may fire.
func peerDeviceResyncInProgress(peerDev drbdsetupStatusPeerDevice) bool {
	switch ReplicationState(peerDev.ReplicationState) {
	case ReplicationStateSyncSource, ReplicationStateSyncTarget,
		ReplicationStateStartingSyncS, ReplicationStateStartingSyncT:
		// A resync is actively transferring data — always in progress.
		return true
	case ReplicationStateWFBitMapS, ReplicationStateWFBitMapT,
		ReplicationStateWFSyncUUID:
		// A handshake step: in progress ONLY if not suspended. A non-"no"
		// resync-suspended (dependency/peer/user) is the stalled wedge.
		return peerDev.ResyncSuspended == "" || peerDev.ResyncSuspended == wireNo
	case ReplicationStateOff, ReplicationStateEstablished,
		ReplicationStatePausedSyncS, ReplicationStatePausedSyncT,
		ReplicationStateVerifyS, ReplicationStateVerifyT,
		ReplicationStateAhead, ReplicationStateBehind:
		// Established (done), explicitly paused, or non-resync states — not
		// a resync in progress.
		return false
	}

	return false
}

// DownVeto is the tri-state outcome of the Bug 350 kernel-truth probe
// the satellite consults before committing a `drbdadm down` on the
// INACTIVE path. It separates "definitely safe to down" from "must
// defer the down" so the caller can fail CLOSED on inconclusive
// cold-satellite timing instead of barrelling through.
type DownVeto int

const (
	// DownAllowed: the kernel was probed conclusively and the slot is
	// either genuinely absent (down is a no-op) or loaded-but-quiescent
	// (no peer-device mid-resync). Safe to `drbdadm down`.
	DownAllowed DownVeto = iota

	// DownVetoResync: a peer-device is currently SyncSource/SyncTarget.
	// Downing now aborts the resync and strands the peer Inconsistent
	// forever (out-of-sync=0, never finalizes). Defer.
	DownVetoResync

	// DownVetoInconclusive: the kernel probe failed or returned an
	// ambiguous/empty result that is NOT the verbatim "resource not
	// loaded" branch — the dominant cold-satellite timing failure mode
	// (truncated JSON, netlink hiccup, status timeout) while a slot may
	// still be loaded or mid-bring-up. We cannot confirm INACTIVE is the
	// true desired state, so we fail CLOSED and defer; the next reconcile
	// (warm cache + warm kernel) re-evaluates. NOT returned for a clean
	// not-loaded slot — that yields DownAllowed so a genuinely idle
	// resource still downs and the defer can never spin forever.
	DownVetoInconclusive
)

// EvaluateDownVeto probes the live kernel via `drbdsetup status
// <res> --json` and classifies whether the INACTIVE-path `drbdadm
// down` is safe RIGHT NOW (Bug 350). Unlike the original fail-OPEN
// IsResyncInFlight, this fails CLOSED on an inconclusive probe so a
// transient cold-satellite hiccup can never let a spurious down abort
// a just-reactivated replica's resync.
//
// Classification:
//   - probe error matching the verbatim not-loaded branch
//     (No such resource / Unknown resource / …) → DownAllowed: the slot
//     is conclusively gone, down is a no-op. This is the anti-infinite-
//     defer guard — once the slot is actually down, the probe is
//     conclusive and the caller stops deferring.
//   - any OTHER probe error (timeout, netlink hiccup) → DownVetoInconclusive.
//   - exit 0 but unparseable / empty array → DownVetoInconclusive
//     (drbdsetup emitted partial output for a slot that almost certainly
//     still exists; a truly-absent slot exits non-zero with a not-loaded
//     message, handled above).
//   - parsed, some peer-device SyncSource/SyncTarget → DownVetoResync.
//   - parsed, all peer-devices quiescent → DownAllowed.
func (a *Adm) EvaluateDownVeto(ctx context.Context, resource string) DownVeto {
	out, err := a.status(ctx, resource, "--json")
	if err != nil {
		// Conclusive absence (clean not-loaded) → down is a no-op, allow
		// it so a genuinely idle/downed resource is never deferred
		// indefinitely. Every other error is an inconclusive probe
		// failure → fail closed.
		if isResourceNotLoadedErr(err, out) {
			return DownAllowed
		}

		return DownVetoInconclusive
	}

	var status drbdsetupStatusRoot

	err = json.Unmarshal(out, &status)
	if err != nil || len(status) == 0 {
		// Exit 0 yet no usable resource block: under cold-satellite
		// timing drbdsetup can emit truncated/partial JSON for a slot
		// that is in fact loaded. A truly-absent slot exits non-zero
		// (handled above), so reaching here means "ambiguous, slot
		// likely present" → fail closed.
		return DownVetoInconclusive
	}

	for _, conn := range status[0].Connections {
		for _, pd := range conn.PeerDevices {
			if ReplicationState(pd.ReplicationState).IsSyncing() {
				return DownVetoResync
			}
		}
	}

	return DownAllowed
}

// HasAttachedDisk reports whether any of the named resource's local
// volumes has a disk attached in the kernel: a `disk:` state other
// than Diskless, Detaching or Failed in `drbdsetup status --verbose`.
// A slot with no volume at all, which a diskless replica's slot is
// between `new-resource` and its minors, has none, where
// HasDisklessVolume finds no not-attached volume either and so cannot
// tell it from an attached one. A detach is only for an attached disk:
// drbdadm refuses one on a resource whose configuration has no disk.
//
// The convention matches HasDisklessVolume, except that a failed
// probe is returned: the caller decides what an unknown state means.
// A slot that is not loaded is not a failed probe: drbdsetup says so
// in words ("No such resource" while a down is in flight), and a
// resource the kernel no longer holds has no disk attached, whatever
// the replica's configuration says.
func (a *Adm) HasAttachedDisk(ctx context.Context, resource string) (bool, error) {
	out, err := a.status(ctx, "--verbose", resource)
	if isResourceNotLoadedErr(err, out) {
		return false, nil
	}

	if err != nil {
		return false, errors.Wrapf(err, "drbdsetup status --verbose %s", resource)
	}

	for line := range strings.SplitSeq(string(out), "\n") {
		for field := range strings.FieldsSeq(line) {
			state, local := strings.CutPrefix(field, "disk:")
			if !local {
				continue
			}

			switch state {
			case string(DiskStateDiskless), string(DiskStateDetaching), string(DiskStateFailed):
			default:
				return true, nil
			}
		}
	}

	return false, nil
}

// HasDisklessVolume reports whether any of the named resource's
// volumes are currently in a "not-attached" disk state in the
// kernel — specifically `Diskless`, `Detaching`, or `Failed`. Used
// by the reconciler's runAdjust dispatch to detect the Bug 280
// race window:
//
//   - Operator runs `drbdadm detach --force <rsc>` against the
//     satellite shell. The kernel transitions UpToDate →
//     Detaching → Diskless and emits `change device disk:Diskless`
//     on its events2 stream.
//   - The observer's UpToDate→Diskless gate writes
//     `DrbdOptions/SkipDisk=True` onto Spec.Props and the kernel's
//     Status update fires a parallel reconcile.
//   - A reconcile already in flight when the operator's detach
//     command landed loaded `res` from cache BEFORE the prop write
//     hit the apiserver. Its `dr.Spec.Props` view has SkipDisk
//     absent, runAdjust dispatches plain `drbdadm adjust`, and the
//     disk re-attaches before the operator's poll can observe
//     Diskless.
//
// `HasDisklessVolume` lets runAdjust probe the kernel directly
// — the kernel is the authority on the disk's current state,
// independent of any apiserver cache trail. When the kernel reports
// a not-attached state we coerce the adjust onto `--skip-disk`
// regardless of what the prop view says. Safe because:
//
//   - The first-activation path goes through `drbdadm up`, not
//     adjust; this probe is only consulted by runAdjust, so a
//     not-yet-attached resource (kernel slot absent → status
//     returns non-zero → IsLoaded false → runApplyDRBDVerb routes
//     to Up) never reaches here.
//   - On a healthy steady-state diskful replica the kernel reports
//     disk:UpToDate, the probe returns false, and runAdjust
//     continues onto plain adjust as before.
//   - `--skip-disk` on an already-UpToDate kernel is a no-op for
//     the disk portion (it only skips disk-level reconfig; the
//     connections/peers half still adjusts), so an over-zealous
//     coerce-to-SkipDisk wouldn't break anything either.
//
// Why include `Detaching` (Bug 280 follow-up):
//   - There is a sub-second window after `drbdadm detach --force`
//     where `drbdsetup status` reports `disk:Detaching` rather
//     than `disk:Diskless`. A reconcile that probes during this
//     window would otherwise miss the signal, fall through to
//     plain `drbdadm adjust`, and re-attach via drbd-utils'
//     compare_volume(kern->disk=="none" + conf->disk=<path>) →
//     attach_cmd, racing the operator's recipe and flipping the
//     replica back to UpToDate before any external poll can see
//     Diskless. Detaching is unambiguously "kernel is mid-tear-
//     down of the disk binding" — there is no legitimate reason
//     to schedule attach_cmd in this state.
//
// Why include `Failed`:
//   - The observer already stamps SkipDisk on Failed → Diskless,
//     but until that prop write propagates the kernel probe is
//     the only safety net. A `Failed` lower disk is by definition
//     not safe to reattach via plain adjust — coerce to
//     `--skip-disk` until the operator clears the prop or replaces
//     the disk.
//
// `Attaching` is intentionally NOT included: it's a transient
// state on the way INTO UpToDate, so we're already past the
// detach window. Coercing skip-disk there would be a benign
// no-op for the disk portion but adds nothing of value.
//
// Convention (matches IsLoaded):
//   - non-zero exit from drbdsetup → false + nil (slot absent;
//     not our race window)
//   - no answer → ErrStatusTimeout: the disk state is unknown, and
//     "not diskless" would let the caller release SkipDisk
//   - parses each indented volume line (`disk:<state>`) and returns
//     true on the first match for any of the not-attached states.
func (a *Adm) HasDisklessVolume(ctx context.Context, resource string) (bool, error) {
	out, err := a.status(ctx, "--verbose", resource)
	if errors.Is(err, ErrStatusTimeout) {
		return false, err
	}

	if err != nil {
		// Slot absent / netlink hiccup → not in the race window we
		// care about. Same convention IsLoaded uses (zero value +
		// nil error) so the caller never has to branch on err.
		_ = err

		return false, nil
	}

	// `drbdsetup status --verbose` emits one block per resource;
	// per-volume lines are indented and carry `disk:<state>`. The
	// not-attached states are `Diskless` (steady state post-detach),
	// `Detaching` (sub-second transient during `drbdadm detach
	// --force`), and `Failed` (lower disk returned I/O errors —
	// observer is about to stamp SkipDisk but we can't wait for
	// the prop trail).
	notAttached := []string{"disk:Diskless", "disk:Detaching", "disk:Failed"}

	for line := range strings.SplitSeq(string(out), "\n") {
		for _, token := range notAttached {
			if !strings.Contains(line, token) {
				continue
			}

			// Skip `peer-disk:<state>` lines — that's the remote
			// peer's disk state, not ours. The local-disk line
			// carries the `disk:` token without the `peer-` prefix;
			// match on a leading space (' disk:') to disambiguate
			// from `peer-disk:`.
			peerToken := "peer-" + token

			if strings.Contains(line, peerToken) &&
				!strings.Contains(line, " "+token) {
				continue
			}

			return true, nil
		}
	}

	return false, nil
}

// ParseConfiguredDeviceMinor inspects an error returned by `drbdadm
// create-md` (or `drbdsetup new-minor`) and, when the failure was caused
// by the kernel already owning that minor for a different resource,
// returns the offending minor number and ok=true. Otherwise returns
// (-1, false).
//
// Drbdmeta surfaces this as the line `Device '<minor>' is configured!`
// (typically immediately before `Command 'drbdmeta <minor> ... create-md
// ...' terminated with exit code 20`). This collision is the kernel's
// safety guard: it refuses to overwrite metadata for a minor currently
// attached to another in-flight DRBD resource.
//
// In production the collision happens when a foreign or zombie kernel
// slot from a torn-down test (or a stuck `drbdsetup down` from a
// `blockstor_drbd_stuck_state` D-state holder) still owns the minor the
// allocator just handed to a new multi-volume RD. The allocator scans
// CRD-tracked minors but cannot see kernel-only zombies, so
// LowestFreeMinor returns a value that collides with the orphan on the
// satellite's local node. The caller pairs this signal with
// `ResourceOwningMinor` to identify the zombie and a best-effort
// `drbdsetup down` to free it before retrying.
func ParseConfiguredDeviceMinor(err error) (int32, bool) {
	if err == nil {
		return -1, false
	}

	const marker = "Device '"

	_, rest, ok := strings.Cut(err.Error(), marker)
	if !ok {
		return -1, false
	}

	num, tail, ok := strings.Cut(rest, "'")
	if !ok {
		return -1, false
	}

	// Pattern continues "... is configured!" — confirm to avoid
	// false positives on unrelated `Device '...'` strings.
	if !strings.HasPrefix(tail, " is configured") {
		return -1, false
	}

	minor, parseErr := strconv.ParseInt(num, 10, 32)
	if parseErr != nil {
		return -1, false
	}

	return int32(minor), true
}

// ResourceOwningMinor returns the kernel-resident DRBD resource name
// that currently owns the given device minor, or "" + nil when no
// kernel slot holds it (steady state on a freshly-rebooted node).
//
// Parses `drbdsetup status --verbose` which emits one resource block
// at column 0 followed by indented per-volume lines that include
// `minor:<N>`. The function pairs the most recent column-0 resource
// name with each indented `minor:<N>` token: when the requested minor
// matches, the paired resource name wins.
//
// Used by the create-md collision recovery path: when CreateMD fails
// with "Device '<minor>' is configured!" (see ParseConfiguredDeviceMinor),
// the caller asks who owns the minor and, if that owner is NOT the
// resource being initialised, best-effort `drbdsetup down`s it to free
// the minor and retries create-md.
func (a *Adm) ResourceOwningMinor(ctx context.Context, minor int32) (string, error) {
	dev, err := a.minorDevice(ctx, minor)

	return dev.resource, err
}

// ErrMinorInUse refuses to take a volume out of a resource that is Primary
// or whose device is open: detaching it would leave its consumer without a
// disk while its peers delete theirs.
var ErrMinorInUse = errors.New("DRBD device is in use")

// RemoveMinor takes one volume out of a loaded resource: `drbdsetup detach`
// releases the backing device, then `drbdsetup del-minor` drops the DRBD
// device itself. `drbdadm adjust` does the same for a volume a re-rendered
// .res no longer lists; this is for the case it is not run, a resource
// whose last volume goes, which renders no .res at all.
//
// The check comes before the detach, not after it. DRBD 9 lets an open
// Primary detach while its peers are UpToDate and only del-minor refuses the
// open device, so by then the consumer has already lost its local disk, and
// the peers, seeing the volume gone, delete theirs. A Primary resource or an
// open device is refused here, and a detach that fails on a volume that has
// a disk stops the removal before anything else runs.
func (a *Adm) RemoveMinor(ctx context.Context, minor int32) error {
	return a.removeMinor(ctx, minor, nil)
}

// kernelState reads the resource from `drbdsetup status --json`. ok is false
// when the kernel does not answer or does not know the resource.
func (a *Adm) kernelState(ctx context.Context, resource string) (drbdsetupStatusResource, bool) {
	out, err := a.status(ctx, resource, "--json")
	if err != nil {
		return drbdsetupStatusResource{}, false
	}

	var status drbdsetupStatusRoot

	err = json.Unmarshal(out, &status)
	if err != nil || len(status) == 0 {
		return drbdsetupStatusResource{}, false
	}

	return status[0], true
}

// removeMinor is RemoveMinor with a check run after the detach, right
// before del-minor; an error from it stops the removal there.
func (a *Adm) removeMinor(ctx context.Context, minor int32, beforeDelMinor func(context.Context) error) error {
	m := strconv.Itoa(int(minor))

	dev, err := a.minorDevice(ctx, minor)
	if err != nil {
		return err
	}

	if dev.resource == "" {
		return nil
	}

	if dev.role == string(RolePrimary) || dev.open == "yes" {
		return errors.Wrapf(ErrMinorInUse, "minor %s of %s (role %s, open %s)", m, dev.resource, dev.role, dev.open)
	}

	if dev.disk != string(DiskStateDiskless) {
		_, err = a.exec.Run(ctx, "drbdsetup", "detach", m)
		if err != nil {
			return errors.Wrapf(err, "drbdsetup detach %s", m)
		}
	}

	if beforeDelMinor != nil {
		err = beforeDelMinor(ctx)
		if err != nil {
			return err
		}
	}

	_, err = a.exec.Run(ctx, "drbdsetup", "del-minor", m)
	if err != nil {
		return errors.Wrapf(err, "drbdsetup del-minor %s", m)
	}

	return nil
}

// minorDevice is what `drbdsetup status --verbose` says about one minor:
// the resource that holds it, that resource's role, and the volume's disk
// state and open count where the kernel reports one. A minor no kernel slot
// holds comes back zero.
type minorDevice struct {
	resource string
	role     string
	disk     string
	open     string
}

func (a *Adm) minorDevice(ctx context.Context, minor int32) (minorDevice, error) {
	out, err := a.status(ctx, "--verbose")
	if err != nil {
		// `No currently configured DRBD found.` — kernel has no
		// resources, so no minor is owned. Surface "" + nil.
		if strings.Contains(string(out), "No currently configured DRBD") ||
			strings.Contains(err.Error(), "No currently configured DRBD") {
			return minorDevice{}, nil
		}

		return minorDevice{}, errors.Wrap(err, "drbdsetup status --verbose")
	}

	return parseMinorDevice(string(out), minor), nil
}

func parseMinorDevice(out string, minor int32) minorDevice {
	needle := fmt.Sprintf("minor:%d", minor)

	var current minorDevice

	for line := range strings.SplitSeq(out, "\n") {
		// Column-0 line opens a new resource block.
		if line != "" && line[0] != ' ' && line[0] != '\t' &&
			!strings.HasPrefix(strings.TrimSpace(line), "#") {
			fields := strings.Fields(line)
			if len(fields) > 0 {
				current = minorDevice{resource: fields[0], role: statusField(fields, "role")}
			}

			continue
		}

		// Indented volume line — look for the minor token. Use a
		// space-bounded match so `minor:200` doesn't accidentally
		// fire on `minor:20001`.
		fields := strings.Fields(line)
		if slices.Contains(fields, needle) {
			current.disk = statusField(fields, "disk")
			current.open = statusField(fields, "open")

			return current
		}
	}

	return minorDevice{}
}

// statusField is the value of a `key:value` token, or "".
func statusField(fields []string, key string) string {
	for _, f := range fields {
		if v, ok := strings.CutPrefix(f, key+":"); ok {
			return v
		}
	}

	return ""
}

// run is the single shell-out site so every drbdadm error gets
// uniform context (subcommand + resource) for log triage.
func (a *Adm) run(ctx context.Context, args ...string) error {
	_, err := a.exec.Run(ctx, "drbdadm", args...)
	if err != nil {
		return errors.Wrapf(err, "drbdadm %s", args[0])
	}

	return nil
}

// readOptionSchema asks drbdsetup to describe commands and parses the
// answers into one schema.
func (a *Adm) readOptionSchema(ctx context.Context, commands []string) (*OptionSchema, error) {
	docs := make([][]byte, 0, len(commands))

	for _, cmd := range commands {
		out, err := a.exec.Run(ctx, "drbdsetup", "xml-help", cmd)
		if err != nil {
			return nil, errors.Wrapf(err, "drbdsetup xml-help %s", cmd)
		}

		docs = append(docs, out)
	}

	return ParseOptionSchema(docs...)
}
