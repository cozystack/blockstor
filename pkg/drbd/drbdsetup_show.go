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
	"strings"

	"github.com/cockroachdb/errors"
)

// KernelSlot is the satellite-facing view of one peer connection slot
// the DRBD kernel currently holds for a resource. Captured at probe
// time by Adm.Show via `drbdsetup status -j <rd>`. Consumed by the Bug
// 342 v3 proactive prune in pkg/satellite/kernel_cleanup.go: two
// state-only passes (peer-not-expected and stuck-Connecting/StandAlone-
// with-no-peer-device) drive `drbdadm del-peer` + `drbdmeta forget-peer`
// without touching the previously-rendered .res file (which may not
// exist on a fresh satellite-pod for a relocated replica — the Bug 342
// root scenario).
//
// We probe `drbdsetup status -j`, NOT `drbdsetup show -j`. The latter
// dumps only the static *configuration* (peer names, node-ids, backing
// disks) and carries no `connection-state` field and no per-volume
// peer-device runtime — so the Pass-3 stuck-slot probe (which keys on
// Connecting/StandAlone + missing peer-device) had nothing to act on and
// the prune was dead code. `status -j` is the runtime view: it reports
// `connections[].connection-state`, `connections[].name`,
// `connections[].peer-node-id` and `connections[].peer_devices[].volume`,
// which is exactly the KernelSlot shape.
//
// We model only the fields the v3 prune actually consumes; drbd-utils
// adds tail fields freely and a strict full-shape parser would break
// on every minor bump. Specifically: no PSK, no GI tracking, no
// last-state-change timestamp — debounce lives in-memory in the
// Reconciler, not in the kernel-side observation.
type KernelSlot struct {
	// Name is the peer node name. Mirrors the .res `on <name> {`
	// block. Empty entries (drbd-utils <9.x missing _peer_node_name)
	// are filtered out by the parser — the v3 prune keys on peer
	// name and can't safely act on nameless slots.
	Name string

	// NodeID is the peer's DRBD-9 node-id observed by the kernel.
	// Used as the node-id argument to `drbdsetup forget-peer` when
	// clearing the peer's metadata slot.
	NodeID int32

	// ConnectionState is the `.connections[].connection-state` token
	// from drbdsetup status -j: "Connected", "Connecting",
	// "StandAlone", "BrokenPipe", "NetworkFailure", "Timeout", etc.
	// The Pass-3 stuck-slot probe only acts on Connecting / StandAlone.
	ConnectionState string

	// PeerDevicesByVolNum is a presence set of volume numbers the
	// kernel has registered as peer-devices for this slot. The
	// Pass-3 stuck-slot probe targets the empty case: a connection
	// slot with NO peer-device registered for any volume — that's
	// the Bug 342 signature.
	PeerDevicesByVolNum map[int32]struct{}

	// PeerDiskStates is the peer's disk state per volume as this node's
	// kernel sees it (`peer-disk-state`). A connection that is not
	// established keeps only Inconsistent or Outdated here (DRBD drops
	// anything else to DUnknown), and a new-peer reads Outdated from
	// the node-id's metadata slot.
	PeerDiskStates map[int32]string
}

// IsConnectingOrStandalone reports whether the slot is in a state
// where the Pass-3 stuck-slot probe is allowed to act. Other states
// ("Connected", in-flight transitions) are off-limits — DRBD is
// either healthy or mid-handshake, and tearing down would flap a
// live connection.
func (s *KernelSlot) IsConnectingOrStandalone() bool {
	if s == nil {
		return false
	}

	switch s.ConnectionState {
	case "Connecting", "StandAlone":
		return true
	default:
		return false
	}
}

// HasAnyPeerDeviceConfigured reports whether the kernel has at least
// one of the named volumes registered as a peer-device for this slot.
// Used by the Pass-3 stuck-slot probe to debounce: a slot with one
// configured peer-device (out of N volumes) is a partial-handshake-
// in-progress, not a zombie — let DRBD finish.
//
// nil / empty volumes → returns false; callers should treat that as
// "no zombie" to avoid false positives on volume-less RDs.
func (s *KernelSlot) HasAnyPeerDeviceConfigured(volumes []int32) bool {
	if s == nil || len(volumes) == 0 || len(s.PeerDevicesByVolNum) == 0 {
		return false
	}

	for _, v := range volumes {
		if _, ok := s.PeerDevicesByVolNum[v]; ok {
			return true
		}
	}

	return false
}

// drbdsetupStatusRoot is the top-level shape of `drbdsetup status -j
// <rd>`. drbd-utils emits one array element per resource named on the
// command line; the satellite always invokes with a single resource,
// so we read the first element only.
type drbdsetupStatusRoot []drbdsetupStatusResource

// drbdsetupStatusResource is one resource block from drbdsetup status
// -j. We model only the fields the v3 prune and the Bug 360 my-node-id
// self-heal consume.
type drbdsetupStatusResource struct {
	// Name is the resource name. A status of every resource, the one
	// the snapshot watchdog reads, is keyed by it.
	Name string `json:"name"`
	// NodeID is the kernel slot's OWN my-node-id, burned in at
	// `drbdadm up`/`new-resource` time. Bug 360 reads it to detect a
	// slot whose my-id diverged from the controller-allocated id.
	// Pointer so an absent key is distinguishable from a literal 0.
	NodeID *int32 `json:"node-id"`
	// Role is this node's OWN resource role (`role` in drbdsetup
	// status -j): Primary / Secondary / Unknown. The Bug 366
	// recovery-promote self-heal reads it to confirm the local node
	// is not already Primary before re-arming the auto-primary seed.
	Role string `json:"role"`
	// SuspendedUser is the `suspended-user` flag `drbdsetup
	// suspend-io` sets and `resume-io` clears. SuspendState reads it
	// so a snapshot's resume is only reported once the kernel agrees.
	// Pointer so a drbd-utils that omits the key reads as unknown.
	SuspendedUser *bool `json:"suspended-user"`
	// The other suspension reasons the kernel holds the resource's I/O
	// for. RemoveMinorsKeepingQuorum relaxes the quorum policy only on
	// a resource that has none of them, nor SuspendedUser.
	SuspendedNoData  bool `json:"suspended-no-data"`
	SuspendedFencing bool `json:"suspended-fencing"`
	SuspendedQuorum  bool `json:"suspended-quorum"`
	// Devices is the local per-volume state. The Bug 366
	// recovery-promote reads `disk-state` to confirm THIS node is
	// locally UpToDate (a viable SyncSource) before promoting.
	Devices     []drbdsetupStatusDevice     `json:"devices"`
	Connections []drbdsetupStatusConnection `json:"connections"`
}

// drbdsetupStatusDevice is one local volume entry from drbdsetup
// status -j. Only the fields the Bug 366 recovery-promote consumes
// are modelled.
type drbdsetupStatusDevice struct {
	VolumeNumber int32 `json:"volume"`
	// DiskState is this node's local disk state for the volume
	// (`disk-state`): UpToDate / Inconsistent / Diskless / …
	DiskState string `json:"disk-state"`
	// Minor is the kernel minor number backing this volume (`/dev/drbdN`).
	// Used by the BUG-048 late-add source-mint (MintLateAddSource) to
	// target `drbdsetup new-current-uuid --clear-bitmap <minor>` at the
	// specific stuck volume.
	Minor int32 `json:"minor"`
	// Quorum is whether DRBD counts the volume as having quorum. A
	// pointer, so an output without the key is not read as false or true.
	Quorum *bool `json:"quorum"`
	// Open is whether the volume's device has an opener.
	Open bool `json:"open"`
}

// drbdsetupStatusConnection is one peer connection slot, as emitted by
// `drbdsetup status -j`. Field names mirror the verbatim drbd-utils
// JSON: `peer-node-id`, `name`, `connection-state`, and a nested
// `peer_devices` array (note the underscore — that one key is snake_case
// while its siblings are kebab-case in drbd-utils' output).
type drbdsetupStatusConnection struct {
	PeerNodeID    int32  `json:"peer-node-id"`
	PeerName      string `json:"name"`
	ConnectionStr string `json:"connection-state"`
	// PeerRole is the peer node's resource role (`peer-role`). The
	// Bug 366 recovery-promote reads it so the "no replica anywhere
	// is Primary" precondition covers peers, not just the local node.
	PeerRole    string                      `json:"peer-role"`
	PeerDevices []drbdsetupStatusPeerDevice `json:"peer_devices"`
}

type drbdsetupStatusPeerDevice struct {
	VolumeNumber int32 `json:"volume"`
	// PeerDiskState is the peer's kernel-reported disk state for this
	// volume (`peer-disk-state` in drbdsetup status -j). UpToDate /
	// Consistent / Outdated mean the peer holds committed data; the
	// Bug 342 force-promote gate (AnyConnectedPeerHasData) reads it to
	// refuse `drbdadm primary --force` on a fresh replica when a
	// connected peer already has data.
	PeerDiskState string `json:"peer-disk-state"`
	// PeerClient is true for a peer configured without a disk. A Diskless
	// peer that is not one lost its disk, on an I/O error for example.
	PeerClient bool `json:"peer-client"`
	// ReplicationState is this peer-device's `replication-state` token
	// (SyncSource / SyncTarget / Established / …). The Bug 350
	// down-veto reads it to detect an in-flight resync that a stray
	// `drbdadm down` would abort, stranding the peer Inconsistent.
	ReplicationState string `json:"replication-state"`
	// ResyncSuspended is the peer-device's `resync-suspended` token:
	// "no" when a resync toward/from this peer is free to run,
	// otherwise the suspension reason set ("peer" / "dependency" /
	// "user", comma-joined). The Bug 366 recovery-promote predicate
	// reads it to tell a HEALTHY progressing initial sync (SyncSource
	// with resync-suspended=no — leave it alone) apart from the genuine
	// wedge it exists to unstick (dual SyncSource collapsed into
	// resync-suspended:peer at done:0.00).
	ResyncSuspended string `json:"resync-suspended"`
}

// Show runs `drbdsetup status -j <resource>` and parses the output
// into a map keyed by peer node name.
//
// Despite the name (kept for caller stability), this probes
// `status -j`, not `show -j`: only the status output carries the
// runtime `connection-state` and per-volume peer-device data the
// Bug 342 v3 prune reasons about. `show -j` is config-only.
//
// Tolerant of:
//   - resource not present in kernel (drbdsetup non-zero with
//     "No currently configured DRBD" / "Unknown resource" /
//     "no resources defined" / "No such resource") → nil map + nil error
//   - blank stdout / empty `[]` array → nil map + nil error
//   - malformed JSON → nil map + nil error (degrade to no-op rather
//     than wedge the reconcile path: the v3 prune is best-effort)
//
//nolint:nilnil // nil map IS the empty-result signal; sentinel error would force callers to branch on errors.Is without value.
func (a *Adm) Show(ctx context.Context, resource string) (map[string]KernelSlot, error) {
	out, err := a.status(ctx, "-j", resource)
	if err != nil {
		// "No currently configured DRBD found" / "Unknown resource"
		// / "no resources defined" / "No such resource" are the
		// verbatim drbd-utils messages for the "resource not loaded"
		// branch — treat absence as empty so callers don't need to
		// branch.
		//
		// Bug 350: `drbdsetup status -j <rd>` returns exit 10 with
		// "No such resource: <rd>" when the slot has just been
		// `drbdadm down`-ed (the transient teardown window). Without
		// this substring the error bubbles, and the PruneStaleKernelSlots
		// caller skips the prune entirely — a resync that was about to
		// finalize then never does. Tolerating exit-10 here lets the
		// prune treat the absent slot as "nothing to prune" instead of
		// wedging the reconcile.
		if isResourceNotLoadedErr(err, out) {
			return nil, nil
		}

		return nil, errors.Wrapf(err, "drbdsetup status -j %s", resource)
	}

	return parseShowJSON(out), nil
}

// isResourceNotLoadedErr reports whether a non-zero `drbdsetup status`
// (`-j` or plain) outcome is the verbatim "resource not present in
// the kernel" branch rather than a genuine probe failure. drbd-utils
// emits one of these human messages on a clean not-loaded slot:
//
//   - "No currently configured DRBD found" — kernel module loaded
//     but this resource was never `up`-ed / has been fully `down`-ed.
//   - "Unknown resource" — the resource name is not known to the kernel.
//   - "no resources defined" — no .res files / no volumes for the name.
//   - "No such resource: <rd>" (exit 10) — the transient window right
//     after a `drbdadm down` (Bug 350).
//
// CONCLUSIVE absence: a match here means the slot is genuinely gone,
// which the down-veto treats as "safe to proceed / down is a no-op"
// rather than as an inconclusive probe failure. Any OTHER non-zero
// exit (netlink hiccup, timeout, truncated output under cold-satellite
// timing) does NOT match and is therefore treated as inconclusive by
// the fail-closed down-veto.
func isResourceNotLoadedErr(err error, out []byte) bool {
	if err == nil {
		return false
	}

	errText := err.Error() + " " + string(out)

	return strings.Contains(errText, "No currently configured DRBD") ||
		strings.Contains(errText, "Unknown resource") ||
		strings.Contains(errText, "no resources defined") ||
		strings.Contains(errText, "No such resource")
}

// parseShowJSON does the JSON-unmarshal half of Show. Pulled out so
// unit tests can feed fixtures directly without the FakeExec round-trip.
// Malformed JSON degrades to nil (no-op) — the v3 prune is best-effort
// and we'd rather skip cleanup than wedge a reconcile.
func parseShowJSON(out []byte) map[string]KernelSlot {
	body := strings.TrimSpace(string(out))
	if body == "" {
		return nil
	}

	var root drbdsetupStatusRoot

	err := json.Unmarshal([]byte(body), &root)
	if err != nil {
		return nil
	}

	if len(root) == 0 {
		return nil
	}

	res := root[0]
	slots := make(map[string]KernelSlot, len(res.Connections))

	for i := range res.Connections {
		c := &res.Connections[i]
		// Skip nameless slots — a connection still mid-negotiation can
		// surface with an empty `name`. The v3 prune keys on peer-name
		// to cross-reference K8s expected peers, so an entry with no
		// name is useless to us.
		if c.PeerName == "" {
			continue
		}

		pdv := make(map[int32]struct{}, len(c.PeerDevices))
		pds := make(map[int32]string, len(c.PeerDevices))

		for j := range c.PeerDevices {
			pdv[c.PeerDevices[j].VolumeNumber] = struct{}{}
			pds[c.PeerDevices[j].VolumeNumber] = c.PeerDevices[j].PeerDiskState
		}

		slots[c.PeerName] = KernelSlot{
			Name:                c.PeerName,
			NodeID:              c.PeerNodeID,
			ConnectionState:     c.ConnectionStr,
			PeerDevicesByVolNum: pdv,
			PeerDiskStates:      pds,
		}
	}

	return slots
}

// AttachedVolumes probes `drbdsetup status <res> --json` and returns the
// set of LOCAL volume numbers that are present-and-attached in the kernel —
// i.e. the kernel has a lower disk attached and a valid DRBD-9 metadata
// block for them (disk-state UpToDate / Inconsistent / Consistent /
// Outdated). A volume that is absent from the device list entirely, or
// present but Diskless / DUnknown / mid-transition (Attaching / Detaching /
// Failed / Negotiating), is NOT in the returned set.
//
// DRBD invariant exploited by the BUG-048 resize-deadlock fix: the kernel
// CANNOT attach a lower disk without a valid metadata block, so an attached
// volume ALREADY has metadata — there is nothing for ensurePerVolumeMetadata
// to create-md and a `drbdadm dump-md` probe on it is pointless. That
// dump-md is an md_buffer consumer; firing it on every post-activation
// reconcile contends with an in-flight `vd s` resize (DRBD holds md_buffer
// in change_cluster_wide_device_size / drbd_determine_dev_size), which is
// the reboot-proof cluster-wide deadlock BUG-048's #164 gate widening
// introduced. The reconciler gates the per-volume metadata pass on "some
// DESIRED volume is NOT in this set" so the probe only fires for a genuine
// late-add (a volume that really still needs metadata) and never on a
// converged or resizing RD whose volumes are all attached.
//
// Conservative on any probe/parse failure (kernel slot absent, status
// non-zero, malformed JSON, missing node-id) → empty set. An empty set means
// "nothing is known-attached", so the caller treats every desired volume as
// possibly needing metadata and runs the (idempotent) per-volume pass — the
// fail-toward-correctness direction (the pre-BUG-048 behaviour).
func (a *Adm) AttachedVolumes(ctx context.Context, resource string) map[int32]struct{} {
	devices := a.statusDevices(ctx, resource)
	if devices == nil {
		return nil
	}

	return attachedVolumeSet(devices)
}

// DisklessVolumes returns the local volume numbers of resource the
// kernel holds Diskless: the resource is up and the volume has no lower
// disk attached. It is positive evidence, unlike AttachedVolumes: a
// probe or parse failure, a resource the kernel does not hold, and a
// volume mid-transition all leave the volume out.
func (a *Adm) DisklessVolumes(ctx context.Context, resource string) map[int32]struct{} {
	out := map[int32]struct{}{}

	for _, dev := range a.statusDevices(ctx, resource) {
		if DiskState(dev.DiskState) == DiskStateDiskless {
			out[dev.VolumeNumber] = struct{}{}
		}
	}

	return out
}

// statusDevices returns the local devices `drbdsetup status <res>
// --json` reports, or nil when the probe fails or the kernel does not
// hold the resource.
func (a *Adm) statusDevices(ctx context.Context, resource string) []drbdsetupStatusDevice {
	out, err := a.status(ctx, resource, "--json")
	if err != nil {
		return nil
	}

	var status drbdsetupStatusRoot

	err = json.Unmarshal(out, &status)
	if err != nil || len(status) == 0 {
		return nil
	}

	return status[0].Devices
}

// attachedVolumeSet returns the volume numbers from `devices` whose
// disk-state proves the lower disk is attached with a valid metadata block.
// Split out of AttachedVolumes so unit tests can drive it from fixtures
// without the FakeExec round-trip.
func attachedVolumeSet(devices []drbdsetupStatusDevice) map[int32]struct{} {
	out := map[int32]struct{}{}

	for _, dev := range devices {
		switch DiskState(dev.DiskState) {
		case DiskStateUpToDate, DiskStateInconsistent,
			DiskStateConsistent, DiskStateOutdated:
			// Lower disk attached with metadata — DRBD cannot reach any of
			// these states without a valid DRBD-9 superblock. No create-md /
			// dump-md needed for this volume.
			out[dev.VolumeNumber] = struct{}{}
		case DiskStateDiskless, DiskStateAttaching, DiskStateDetaching,
			DiskStateFailed, DiskStateNegotiating, DiskStateDUnknown:
			// Diskless (no lower disk), or a transient / failed state where
			// the disk is not cleanly attached: treat as still-needing the
			// metadata pass so a genuine late-add or a re-attach is not
			// skipped.
		}
	}

	return out
}

// drbdsetupShowResource is the part of `drbdsetup show <res> --json` the
// quorum recheck reads. drbdsetup leaves an option at its default out, so
// an empty string is the default: quorum off and on-no-quorum suspend-io
// (DRBD_QUORUM_DEF and DRBD_ON_NO_QUORUM_DEF in drbd_limits.h).
type drbdsetupShowResource struct {
	Options struct {
		Quorum     string `json:"quorum"`
		OnNoQuorum string `json:"on-no-quorum"`
	} `json:"options"`
	Connections []struct {
		Net struct {
			Name string `json:"_name"`
		} `json:"net"`
		Volumes []struct {
			Disk struct {
				// Bitmap is false for a peer configured without a disk.
				Bitmap *bool `json:"bitmap"`
			} `json:"disk"`
		} `json:"volumes"`
	} `json:"connections"`
}
