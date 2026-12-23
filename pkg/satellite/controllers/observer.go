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

package controllers

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/drbd"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/storage"
	"github.com/cozystack/blockstor/pkg/store/k8s"
)

// normalizeSuspended collapses DRBD-9's literal "no"/"No" into the
// empty string. The Resource API stores Suspended with omitempty so
// healthy resources have no field at all; the events2 stream emits
// "no" verbatim. Without this collapse, every healthy resource
// stamps "no" and breaks the test contract / wire-shape (Bug 322).
func normalizeSuspended(raw string) string {
	if strings.EqualFold(raw, "no") {
		return ""
	}

	return raw
}

// observation is the satellite-side translation of one parsed
// `drbdsetup events2` line — the minimal shape the
// `ObserverRunnable.writeStatus` SSA patch consumes. Lives in
// this package (rather than `pkg/satellite`) so the gRPC proto
// dependency stays local to the apply chain.
type observation struct {
	ResourceName          string
	probeMissingDiskState bool
	InUse                 bool
	DrbdState             string
	// Role mirrors the kernel-reported DRBD role from the events2
	// resource-frame `role:` field — Primary/Secondary/Unknown.
	// Carried alongside InUse (which is the bool collapsed form of
	// the same signal); Role surfaces the per-replica enum onto
	// Status so e2e tests can read role:Primary without shelling
	// out to drbdsetup. Empty string on event kinds that don't
	// carry the field — mergeResource gates updates on HasResource
	// so cached Role survives connection/peer-device events.
	Role string
	// Suspended mirrors the kernel-reported `suspended:` field on
	// resource frames — No/Quorum/User/NoData/Fencing. Distinguishes
	// a recoverable quorum suspend (auto-clears when quorum returns)
	// from a user-issued or fencing-handler suspend.
	Suspended string
	// PromotionScore and MayPromote mirror the resource-frame
	// `promotion_score:` and `may_promote:` fields. nil when the
	// frame does not carry them, so the cached value survives.
	PromotionScore *int32
	MayPromote     *bool
	// PromotionScoreInvalid marks a frame whose `promotion_score:`
	// token is present but unparsable. LINSTOR drops the score
	// then (DrbdResource.java), so the cached one is cleared rather
	// than reported as current.
	PromotionScoreInvalid bool
	// HasResource marks observations that carry a fresh resource-
	// kind frame (role transition → InUse, disk transition →
	// DrbdState). mergeResource only updates its cache from
	// observations with HasResource=true; for other event kinds it
	// re-emits the cached values so writeStatus' SSA apply keeps
	// the f:inUse / f:drbdState claims alive.
	HasResource bool
	// KernelLoaded carries the lifecycle signal for the
	// `KernelLoaded` Status Condition (Phase 11.3 Stage 3). True on
	// `exists resource` / `change resource` frames — the DRBD
	// kernel slot is present. False on `destroy resource` — the
	// slot is gone. Meaningful only when HasKernelLoaded is true;
	// other event kinds (device, peer-device, connection) leave it
	// at its zero value and the stamper is a no-op.
	KernelLoaded bool
	// HasKernelLoaded gates stamping: only resource-kind frames
	// carry the slot-lifecycle signal, so non-resource events must
	// not drive a Condition write. Without this gate, every
	// connection / peer-device tick would re-stamp KernelLoaded
	// from the volume-cache's zero value and either thrash the
	// listMap entry on the apiserver or (worse) emit False frames
	// the next reconcile would treat as "kernel slot gone".
	HasKernelLoaded bool
	// ForceIOFailures mirrors `force-io-failures:` on resource frames.
	// Not written to Status: only the DRBD workarounds read it, from
	// the cache (workaround_hints.go).
	ForceIOFailures bool
	// Destroyed marks a `destroy resource` frame: the kernel slot is
	// gone, and with it everything the observer knew about it.
	Destroyed   bool
	Volumes     []volumeObservation
	Connections []connectionObservation
}

// volumeObservation carries per-volume DiskState + the
// `current-uuid` value the controller seeds new replicas with
// to skip the full initial-sync (Phase 8.1).
//
// OutOfSyncKib is populated from `peer-device` events (kept
// separately from DiskState/CurrentUUID which come from `device`
// kind frames). When only one of the three sources fires, the
// other fields are left as their zero values — mergeVolumes
// stitches the per-volume picture together so SSA writes carry
// the full known state.
//
// Quorum mirrors the `quorum:yes|no` field in events2 `device`
// frames — the kernel's per-volume quorum view, finer-grained
// than the node-wide `drbd.linbit.com/lost-quorum` taint.
// HasQuorum gates merge: a frame without the field (older
// kernels, peer-device frames) leaves the cached value alone.
type volumeObservation struct {
	VolumeNumber int32
	DiskState    string
	// DiskStateIfUnknown marks a DiskState that is a guess, not a
	// frame's report: the cache takes it only while it holds no disk
	// state for the volume.
	DiskStateIfUnknown bool
	// diskStateNeedsRefresh marks an intermediate state sampled from
	// the kernel while its device event was missing.
	diskStateNeedsRefresh bool
	CurrentUUID           string
	// BackingDev is the lower-disk path from the events2 `device`
	// frame's `backing_dev:` field. Used by the observer to read the
	// on-disk current-UUID via drbdmeta get-gi when events2 doesn't
	// carry it (DRBD 9.3.2). Not published to Status.
	BackingDev string
	// ProbedGI is the current-UUID the last get-gi read for this
	// volume found on disk, kept so a write the volume did not cause
	// (a connection or role frame) still carries it. Only published
	// while DiskState is data-bearing.
	ProbedGI     string
	OutOfSyncKib int64
	HasSync      bool // true when this observation carried out-of-sync stats
	Quorum       bool
	HasQuorum    bool // true when this observation carried a quorum:<yes|no> field
	// DeviceSizeKib is the DRBD device size from the `size:` token of
	// a `device` frame; 0 when the frame did not carry one.
	DeviceSizeKib int64

	// Minor is the `minor:` of the events2 `device` frame, empty when
	// the frame did not carry it. Not published to Status: the resync
	// reads the device size from sysfs by it (refreshDeviceSizes).
	Minor string

	// Open is the `open:yes|no|unknown` of the events2 `device` frame,
	// empty when the frame did not carry it. Not published to Status:
	// only the DRBD workarounds' hints read it (workaround_hints.go).
	Open string

	// SyncPeer is the peer a peer-device frame's out-of-sync count is
	// about (its `conn-name`).
	SyncPeer string
	// PeerOutOfSync is the cached count per peer; OutOfSyncKib is its
	// largest. Kept in the cache only: with the count of whichever
	// peer's frame came last, a replica with one peer in sync and one
	// not flipped between zero and the count on every statistics
	// frame, and each flip was a status write.
	PeerOutOfSync map[string]int64

	// Removed is an internal marker set by translateDeviceEvent for
	// `destroy device` frames (drbdsetup emits one after a volume is
	// torn down from the kernel — e.g. the `vd d` cascade adjusts the
	// resource without that volume). mergeVolumes drops the entry from
	// the per-resource volCache so the observer stops re-emitting the
	// stale Status.Volumes[i] snapshot on every subsequent tick. Without
	// it the cache never forgets the volume (events2 only ever ADDs to
	// the cache otherwise), and the observer keeps re-applying a phantom
	// `vN:Diskless` entry that the controller/satellite purge just
	// removed — a permanent Status flap (Bug 399).
	Removed bool
}

// peerVolumeObservation carries the peer's view of one volume's
// disk_state on a specific connection — `peer-disk:<state>` from
// events2 peer-device frames. Stitched onto
// `connectionObservation.PeerVolumes` so it merges per-peer-per-
// volume under the same listMap key on Status. Distinct from
// volumeObservation because the data plane is different: this is
// the PEER's view of our volume, not our local kernel's view.
//
// Done is the `done:<percent>` token of the same frame: the progress
// of the resync running with this peer. It is per peer on purpose. A
// replica can resync from two peers one after the other, and the
// volume-wide OutOfSyncKib is the largest count over every peer, so
// it says nothing about how far either resync has got.
//
// ReplicationState is the `replication:<state>` token of the same
// frame. DRBD keeps it per peer and per volume; the connection-level
// ReplicationState is whichever volume's frame came last, so `done`
// is only read against this one.
type peerVolumeObservation struct {
	VolumeNumber     int32
	PeerDiskState    string
	Done             string
	ReplicationState string
}

// connectionObservation carries one per-peer DRBD connection state.
// Maps directly onto `ResourceStatus.Connections[i]` — the wire-side
// `linstor r list --faulty` reads `Connected` to color disconnected
// peers red.
//
// `Removed` is an internal marker set by translateEvent for
// `destroy connection` frames (drbdsetup emits one after
// `drbdadm del-peer` resolves) so mergeConnections can prune the
// stale entry from the per-resource cache. Without it, a deleted
// peer's last-known state (typically StandAlone) lingers in
// view/resources forever — `linstor r l` keeps showing the dead
// peer as disconnected.
//
// PeerDRBDNodeID carries the DRBD-9 node-id assigned to the peer in
// this resource's connection table (the events2 `peer-node-id`
// field on connection / peer-device frames). nil means the frame
// did not carry the field — mergeConnections preserves any cached
// non-nil value rather than racing it to nil on partial frames.
//
// PeerVolumes carries the peer's view of this connection's volumes
// (the `peer-disk:<state>` field on peer-device frames) keyed by
// volume number. Stitched per-volume by mergeConnections so a
// peer-device frame covering one volume doesn't blank the cached
// view of the other.
//
// PeerRole is the peer's DRBD role (the `role:` field of connection
// frames), empty when unknown. It is not published. A change of it
// wakes the local replica (lifecycleSignature), and the resync reads it
// to tell whether a day0 GI can still move (giMayMove).
type connectionObservation struct {
	PeerNodeName     string
	Connected        bool
	Message          string
	ReplicationState string
	PeerDRBDNodeID   *int32
	PeerVolumes      []peerVolumeObservation
	PeerRole         string

	Removed bool
}

// translateEvent maps one parsed events2 frame into the
// satellite-side observation shape. Returns ok=false for
// events we shouldn't surface (wrong kind, missing resource
// name, etc.).
//
// Two event kinds matter:
//   - resource: role changes (Primary/Secondary). Drives InUse,
//     which is what the controller's auto-diskful path keys off.
//   - device:   per-volume disk-state changes (UpToDate, Diskless,
//     Failed, …). Drives DrbdState + per-volume DiskState.
func translateEvent(ev drbd.Event) (observation, bool) {
	switch ev.Kind {
	case eventKindResource:
		return translateResourceEvent(ev)
	case eventKindDevice:
		return translateDeviceEvent(ev)
	case eventKindPeerDevice:
		return translatePeerDeviceEvent(ev)
	case eventKindConnection:
		// `drbdsetup events2` emits:
		//   exists connection name:<rd> peer-node-id:<id> conn-name:<peer> connection:<state> ...
		//   change connection name:<rd> peer-node-id:<id> connection:<state> ...
		//   destroy connection name:<rd> peer-node-id:<id> conn-name:<peer>
		// `conn-name` is the LINSTOR peer node name; `connection` is
		// the DRBD-9 state (`Connected`, `StandAlone`, `BrokenPipe`,
		// `Connecting`, `NetworkFailure`, `Timeout`, ...). The Python
		// CLI's `--faulty` filter goes red on anything other than
		// `Connected`. `destroy` arrives after `drbdadm del-peer`
		// resolves — surface it as a removal so mergeConnections can
		// prune the cache, otherwise `view/resources` keeps reporting
		// the deleted peer as StandAlone forever.
		name := ev.Fields["name"]
		peer := ev.Fields["conn-name"]
		state := ev.Fields[eventKindConnection]

		if name == "" || peer == "" {
			return observation{}, false
		}

		if ev.Action == eventActionDestroy {
			return observation{
				ResourceName: name,
				Connections: []connectionObservation{{
					PeerNodeName: peer,
					Removed:      true,
				}},
			}, true
		}

		// A change frame carries only what changed: a peer promoted
		// while connected sends its role alone.
		role := ev.Fields["role"]
		if state == "" && role == "" {
			return observation{}, false
		}

		return observation{
			ResourceName: name,
			Connections: []connectionObservation{{
				PeerNodeName:   peer,
				Connected:      state == drbdStateConnected,
				Message:        state,
				PeerDRBDNodeID: parsePeerNodeID(ev.Fields["peer-node-id"]),
				PeerRole:       role,
			}},
		}, true
	}

	return observation{}, false
}

// translateResourceEvent extracts the resource-kind frame: just
// the role transition (Primary → InUse=true). Helper for
// translateEvent's switch so the gocyclo budget stays under 15.
//
// Phase 11.3 Stage 3: also carries the kernel-slot lifecycle
// signal for the `KernelLoaded` Status Condition. `exists` (initial
// flush after subscribe) and `change` (delta) → KernelLoaded=True;
// `destroy` (slot torn down) → KernelLoaded=False. Always sets
// HasKernelLoaded so handleObservation knows the stamper must
// fire — other event kinds (device, peer-device, connection) don't
// carry the slot lifecycle and must NOT drive a Condition write.
func translateResourceEvent(ev drbd.Event) (observation, bool) {
	name := ev.Fields["name"]
	if name == "" {
		return observation{}, false
	}

	score, scoreInvalid := parsePromotionScore(ev.Fields["promotion_score"])

	return observation{
		ResourceName:          name,
		InUse:                 ev.Fields["role"] == drbdRolePrimary,
		Role:                  ev.Fields["role"],
		Suspended:             normalizeSuspended(ev.Fields["suspended"]),
		PromotionScore:        score,
		PromotionScoreInvalid: scoreInvalid,
		MayPromote:            parseMayPromote(ev.Fields["may_promote"]),
		HasResource:           true,
		KernelLoaded:          normalizeKernelLoaded(ev.Action),
		HasKernelLoaded:       true,
		ForceIOFailures:       ev.Fields["force-io-failures"] == drbdFlagYes,
		Destroyed:             ev.Action == eventActionDestroy,
	}, true
}

// parsePromotionScore reads the events2 `promotion_score:` token.
// An absent token yields (nil, false), which leaves the cached score
// in place, the way LINSTOR's satellite treats a missing label. A
// present but unparsable one yields (nil, true): LINSTOR clears the
// score on it, and so does mergeResource.
func parsePromotionScore(raw string) (*int32, bool) {
	if raw == "" {
		return nil, false
	}

	score, err := strconv.ParseInt(raw, 10, 32)
	if err != nil {
		return nil, true
	}

	out := int32(score)

	return &out, false
}

// The two values the kernel writes for `may_promote:`.
const (
	mayPromoteYes = "yes"
	mayPromoteNo  = "no"
)

// parseMayPromote reads the events2 `may_promote:` token. Absent or
// any other value yields nil.
func parseMayPromote(raw string) *bool {
	var out bool

	switch raw {
	case mayPromoteYes:
		out = true
	case mayPromoteNo:
		out = false
	default:
		return nil
	}

	return &out
}

// normalizeKernelLoaded maps an events2 resource-kind verb to the
// `KernelLoaded` Status Condition value. `exists` (initial sync at
// subscribe time) and `change` (delta) mean the kernel slot is
// loaded; `destroy` means the slot has gone away. Any other verb
// (drbd-9 may grow new ones) is treated conservatively as "slot
// gone" — better a transient False forcing the legacy probe path
// than a stale True hiding a missing slot.
//
// Pure function — pinned by TestNormalizeKernelLoadedConditionPredicate
// so a future drbd-9 verb addition surfaces as a test failure
// rather than a silent regression.
func normalizeKernelLoaded(action string) bool {
	switch action {
	case eventActionExists, eventActionChange, eventActionCreate:
		return true
	default:
		return false
	}
}

// translateDeviceEvent extracts the device-kind frame: per-volume
// DiskState + the current-uuid the controller seeds from.
func translateDeviceEvent(ev drbd.Event) (observation, bool) {
	name := ev.Fields["name"]
	if name == "" {
		return observation{}, false
	}

	disk := ev.Fields["disk"]
	out := observation{ResourceName: name, DrbdState: disk}

	volStr, hasVol := ev.Fields["volume"]
	if !hasVol {
		return out, true
	}

	volNum, err := strconv.Atoi(volStr)
	if err != nil {
		return out, true
	}

	// `destroy device name:<rd> volume:<n>` arrives after the kernel
	// tears the volume slot down — e.g. the `vd d` cascade re-adjusts
	// the resource without that volume. Surface it as a removal so
	// mergeVolumes evicts the entry from the per-resource volCache;
	// otherwise the observer keeps re-emitting a phantom Status.Volumes
	// entry on every subsequent tick and the Status flaps forever
	// (Bug 399). DiskState/UUID on a destroy frame are meaningless —
	// only the volume number matters for the eviction.
	if ev.Action == eventActionDestroy {
		out.Volumes = []volumeObservation{{
			VolumeNumber: int32(volNum), //nolint:gosec // drbd-9 volume numbers fit in int32
			Removed:      true,
		}}

		return out, true
	}

	vol := volumeObservation{
		VolumeNumber: int32(volNum), //nolint:gosec // drbd-9 volume numbers fit in int32
		DiskState:    disk,
		CurrentUUID:  ev.Fields["current-uuid"],
		BackingDev:   ev.Fields["backing_dev"],
		Open:         ev.Fields["open"],
		Minor:        ev.Fields["minor"],
	}

	// `quorum:yes|no` is emitted on every `device` frame on
	// kernels that support per-volume quorum (drbd-9.0.9+). Absent
	// on older kernels — leave HasQuorum=false so mergeVolumes
	// preserves the cached value rather than racing it to zero.
	if q, ok := ev.Fields["quorum"]; ok {
		vol.Quorum = q == drbdQuorumYes
		vol.HasQuorum = true
	}

	// `size:<kib>` rides on device frames under --statistics --full. A
	// device that is neither attached nor connected has no size yet
	// and reports 0, which is not a size worth publishing.
	size, err := strconv.ParseInt(ev.Fields["size"], 10, 64)
	if err == nil && size > 0 {
		vol.DeviceSizeKib = size
	}

	out.Volumes = []volumeObservation{vol}

	return out, true
}

// parsePeerNodeID parses the events2 `peer-node-id:<n>` token into
// the DRBD-9 node-id range (0..15). Returns nil on empty input or
// parse failure — the merge path treats nil as "frame didn't carry
// the field" and preserves any cached non-nil value, so a partial
// frame can't blank a previously-observed id.
func parsePeerNodeID(raw string) *int32 {
	if raw == "" {
		return nil
	}

	parsed, err := strconv.Atoi(raw)
	if err != nil {
		return nil
	}

	id := int32(parsed) //nolint:gosec // drbd-9 peer-node-id range is 0..15, fits in int32

	return &id
}

// peerDeviceVolumeObservation extracts the per-volume sync-stats
// slice for one peer-device events2 frame. Two paths feed the
// cache:
//
//  1. The frame carries `out-of-sync:<kib>` — kernel-authoritative
//     progress counter. Surface verbatim via HasSync=true.
//  2. Bug 329: the frame carries `replication:Established` without
//     an explicit out-of-sync (kernel only signals state change,
//     no fresh counter). Synthesise OutOfSyncKib=0 so the merged
//     cache stops emitting the stale "(NN%)" progress suffix in
//     the REST view's State column (annotateSyncProgress reads
//     OutOfSyncKib and short-circuits on <= 0).
//
// Why defensive clear on Established instead of trusting a later
// out_of_sync:0 frame: drbd-9 emits the `replication:Established`
// change and the final `out-of-sync:0` peer-device frame in
// non-deterministic order, and the client-side aggregator
// (python-linstor) snapshots the wire at any moment — without
// the clear, a reader between the two frames sees stale "(NN%)"
// on what the kernel already considers a settled replica.
func peerDeviceVolumeObservation(ev drbd.Event, volNum int32) []volumeObservation {
	// BUG-045: a peer-device frame can create the volume-cache entry of
	// a Secondary SyncSource before any `device` frame gave it a disk
	// state (the local disk state did not change, so none is emitted),
	// and the CRD status projection then left the source's diskState
	// blank, which the U130 last-copy delete guard reads. A resync
	// source is usually UpToDate, so the frame fills that in, but only
	// where no disk state is known: DRBD also resyncs from an Outdated
	// source to an Inconsistent peer (drbd_state.c handles a SyncSource
	// whose disk is below UpToDate), and overwriting the Outdated the
	// device frame reported showed a volume with no UpToDate replica
	// left as UpToDate until the satellite restarted.
	if ev.Fields["replication"] == drbdReplStateSyncSource {
		obs := volumeObservation{
			VolumeNumber:       volNum,
			DiskState:          drbdDiskStateUpToDate,
			DiskStateIfUnknown: true,
		}

		if oosStr, ok := ev.Fields["out-of-sync"]; ok {
			oos, err := strconv.ParseInt(oosStr, 10, 64)
			if err == nil {
				obs.OutOfSyncKib = oos
				obs.HasSync = true
			}
		}

		return []volumeObservation{obs}
	}

	if oosStr, ok := ev.Fields["out-of-sync"]; ok {
		oos, err := strconv.ParseInt(oosStr, 10, 64)
		if err == nil {
			return []volumeObservation{{
				VolumeNumber: volNum,
				OutOfSyncKib: oos,
				HasSync:      true,
			}}
		}
	}

	if ev.Fields["replication"] == drbdStateEstablished {
		return []volumeObservation{{
			VolumeNumber: volNum,
			OutOfSyncKib: 0,
			HasSync:      true,
		}}
	}

	return nil
}

// translatePeerDeviceEvent extracts the peer-device frame from
// `drbdsetup events2 --statistics`:
//
//	exists peer-device name:<rd> peer-node-id:<id> volume:<v>
//	   conn-name:<peer> replication:<state> peer-disk:<state>
//	   out-of-sync:<kib> ...
//
// Three pieces flow out: out-of-sync stats (for sync-progress %),
// replication state (for the Python CLI's `linstor v l` Repl
// column), and the peer's view of this volume's disk-state
// (`peer-disk`, surfaced via `connectionObservation.PeerVolumes` so
// the per-peer per-volume value lands on
// `Status.Connections[i].PeerVolumes[j].PeerDiskState`). Each goes
// through its own merge cache; the observation produced here
// carries whichever the event provided.
func translatePeerDeviceEvent(ev drbd.Event) (observation, bool) {
	name := ev.Fields["name"]
	volStr, hasVol := ev.Fields["volume"]

	if name == "" || !hasVol {
		return observation{}, false
	}

	volNum, err := strconv.Atoi(volStr)
	if err != nil {
		return observation{}, false
	}

	out := observation{ResourceName: name}

	peer := ev.Fields["conn-name"]

	//nolint:gosec // drbd-9 volume numbers fit in int32
	out.Volumes = peerDeviceVolumeObservation(ev, int32(volNum))
	for i := range out.Volumes {
		out.Volumes[i].SyncPeer = peer
	}

	if peer != "" {
		conn := connectionObservation{
			PeerNodeName:   peer,
			PeerDRBDNodeID: parsePeerNodeID(ev.Fields["peer-node-id"]),
		}

		if repl := ev.Fields["replication"]; repl != "" {
			conn.ReplicationState = repl
		}

		// `peer-disk:<state>` is the peer's kernel-reported disk
		// state for this connection's view of this volume —
		// UpToDate / DUnknown / Outdated / Inconsistent / Diskless.
		// Distinct from `disk:<state>` on device frames (which is
		// this node's local kernel view); under partition the two
		// views diverge, which is exactly what the partition e2e
		// tests assert.
		//
		// The volume's own replication state and resync progress
		// ride on the same entry. A peer-device frame carrying either
		// token is a full statement of that volume's state with that
		// peer (events2 runs with --full), so a missing `done` on it
		// means no resync runs, whether or not it carries peer-disk.
		pd, repl := ev.Fields["peer-disk"], ev.Fields["replication"]
		if pd != "" || repl != "" {
			conn.PeerVolumes = []peerVolumeObservation{{
				VolumeNumber:     int32(volNum), //nolint:gosec // drbd-9 volume numbers fit in int32
				PeerDiskState:    pd,
				Done:             ev.Fields["done"],
				ReplicationState: repl,
			}}
		}

		// Surface the connection only if it carries data beyond
		// the bare PeerNodeName — without ReplicationState,
		// PeerDiskState, or PeerDRBDNodeID, mergeConnections would
		// re-emit the cached PeerNodeName with all other fields
		// blank, racing the connection-kind frame's authoritative
		// Connected/Message claim back to zero.
		if conn.ReplicationState != "" || len(conn.PeerVolumes) > 0 || conn.PeerDRBDNodeID != nil {
			out.Connections = []connectionObservation{conn}
		}
	}

	if len(out.Volumes) == 0 && len(out.Connections) == 0 {
		return observation{}, false
	}

	return out, true
}

// observerEventBuffer bounds the queue between the events2 pipe and
// the goroutine that reads it. drbd-9 reconnect storms can burst dozens of events; 256
// matches the value the retired gRPC observer used.
const observerEventBuffer = 256

const (
	// eventKindResource is the events2 `kind` token for resource-
	// level role/disk transitions. Drives the InUse field.
	eventKindResource = "resource"
	// eventKindDevice is the events2 `kind` token for per-volume
	// disk-state frames (UpToDate, Diskless, Failed, …).
	eventKindDevice = "device"
	// eventKindConnection is the events2 `kind` token for peer
	// connection state-change frames.
	eventKindConnection = "connection"
	// eventKindPeerDevice is the events2 `kind` token for per-
	// (volume, peer) replication-state frames; carries the
	// `out-of-sync` byte counter the UI/CLI turns into a sync-%
	// progress bar.
	eventKindPeerDevice = "peer-device"
	// drbdStateConnected is the DRBD-9 connection-state token
	// meaning "handshake complete, replication active". Anything
	// else (`StandAlone`, `BrokenPipe`, `Connecting`, ...) lands
	// in the Python CLI's `--faulty` set.
	drbdStateConnected = "Connected"
	// drbdStateEstablished is the DRBD-9 per-peer replication-state
	// token meaning "initial sync drained, replicating live writes".
	// Distinct from `Connected` (which describes the connection-kind
	// frame's connection state); `Established` appears on
	// peer-device frames as the `replication:` field after a
	// SyncSource/SyncTarget transition completes. Bug 329 keys off
	// this state to clear cached OutOfSyncKib so the REST view's
	// `annotateSyncProgress` stops decorating bare UpToDate with a
	// stale "(NN%)" suffix.
	drbdStateEstablished = "Established"
	// drbdReplStateSyncSource is the DRBD-9 per-peer replication-state
	// token meaning "this node is feeding the resync of a SyncTarget
	// peer". It is a hard DRBD invariant that a SyncSource's LOCAL
	// disk is UpToDate — a node cannot serve a resync from a disk that
	// is not itself a complete, current copy. The observer uses this
	// to re-stamp the local volume's DiskState=UpToDate off the
	// reliably-emitted peer-device frame, closing the BUG-045 race
	// where the local `device` frame's `disk:UpToDate` is missing or
	// stale on a Secondary SyncSource (see peerDeviceVolumeObservation).
	drbdReplStateSyncSource = "SyncSource"
	// drbdReplStateSyncTarget is the per-peer replication-state token
	// of the replica a resync is writing to.
	drbdReplStateSyncTarget = "SyncTarget"
	// drbdDiskStateUpToDate is the DRBD-9 device disk_state token
	// meaning the local replica holds a complete, current copy. Used
	// as the value the SyncSource invariant stamps onto the local
	// volume's DiskState.
	drbdDiskStateUpToDate = "UpToDate"
	// drbdRolePrimary is the DRBD-9 role token meaning the
	// replica is open for write. Maps to ResourceStatus.InUse.
	drbdRolePrimary = "Primary"
	// eventActionDestroy is the events2 verb emitted after a peer
	// is removed via `drbdadm del-peer`. The observer uses this
	// to prune the connection cache so stale StandAlone entries
	// don't linger on view/resources after a replica delete.
	// Phase 11.3 Stage 3 also reads this on resource-kind frames
	// to flip the KernelLoaded Condition to False.
	eventActionDestroy = "destroy"
	// eventActionExists is the initial-flush verb drbdsetup emits
	// at subscribe time for every kernel slot already present —
	// the backfill mechanism for the KernelLoaded Condition on
	// observer restart (Phase 11.3 Stage 3 step 5).
	eventActionExists = "exists"
	// eventActionChange is the delta verb on subsequent state
	// transitions of an already-known kernel object. KernelLoaded
	// stays True across change frames.
	eventActionChange = "change"
	// eventActionCreate is the "object newly appeared" verb
	// (paired with exists for the same lifecycle slot — the
	// kernel emits create when a slot first materialises after
	// subscribe time). Treated the same as exists for the
	// KernelLoaded signal.
	eventActionCreate = "create"
	// drbdDiskStateFailed is the DRBD-9 device disk_state token
	// the kernel emits when the backing block device (LV / zvol /
	// loopfile / disk hardware) starts returning I/O errors. Two
	// auto-recovery actions key off this state: drbdadm detach to
	// stop bashing the dead device, and the SkipDisk prop write
	// to pin the next adjust onto `--skip-disk` (scenario 5.11).
	// Mirrors upstream LINSTOR's StateSequenceDetector which only
	// stamps DrbdOptions/SkipDisk on Failed → Diskless; the
	// operator-driven `drbdadm detach --force` path (UpToDate →
	// Diskless directly) is the operator's responsibility — they
	// must set DrbdOptions/SkipDisk explicitly before the manual
	// detach, OR accept that the satellite re-attaches on the next
	// reconcile (recoverable).
	drbdDiskStateFailed = "Failed"
	// drbdQuorumYes is the per-volume `quorum` token emitted in
	// events2 `device` frames when the kernel considers the local
	// replica quorate. Any other value (`no`, missing) means the
	// volume has lost quorum — the CSI plugin's mount path keys
	// off this signal.
	drbdQuorumYes = "yes"
	// drbdFlagYes is how events2 prints any set flag, such as
	// `force-io-failures:yes` on resource frames.
	drbdFlagYes = "yes"
)

// newObserverRunnableFromConfig builds the observer the manager runs, so the
// wiring from cfg (the GI record above all, which nothing else would notice
// missing) lives where a unit test can drive it. Production caller:
// manager.go addBackgroundRunnables.
func newObserverRunnableFromConfig(cli client.Client, cfg *Config) *ObserverRunnable {
	return &ObserverRunnable{
		Client:   cli,
		Exec:     cfg.Exec,
		NodeName: cfg.NodeName,
		RecordGI: cfg.Apply.RecordObservedGI,
		// Stamped on every status write, next to the state it reports.
		Incarnation: cfg.Incarnation,
		// Phase 11.7: producer end of the observer-trigger channel.
		// Fires on kernel-state changes (resource lifecycle, role,
		// disk, conn, repl) so the ResourceReconciler wakes even
		// when no apiserver write bumps Generation.
		ReconcileTrigger: cfg.ReconcileTrigger,
	}
}

// ObserverRunnable tails `drbdsetup events2` and writes the parsed
// observations onto matching Resource CRDs' Status subresource
// via SSA. Phase 10.6: replaces the retired gRPC
// `Agent.runObserveLoop` + controller-side
// `pkg/satellitecontroller.Server.applyObserved` chain — the
// satellite now writes Status directly via the apiserver instead
// of streaming ResourceObservedEvent over gRPC.
//
// Implements `manager.Runnable` so the c-r manager owns the
// lifecycle: Start is invoked once when the manager's caches are
// in sync; Start returns when ctx cancels (manager teardown).
type ObserverRunnable struct {
	Client client.Client
	Exec   storage.Exec

	// NodeName is the satellite's own node identity — written
	// onto Resource.Status as the host signal the controller
	// uses to route observations to the right CRD.
	NodeName string

	// RecordGI keeps the GI of every data-bearing volume it is called
	// with in the satellite's own record, which outlives the status
	// field (satellite.Reconciler.RecordObservedGI). Nil records nothing.
	RecordGI func(rdName string, vol int32, gi string)

	// Incarnation is this satellite process's Config.Incarnation,
	// written onto Resource.Status with every state the observer
	// reports. Empty writes none.
	Incarnation string

	// connCache holds the latest observed per-peer connection state
	// keyed by `<resource>/<peer>`. We apply the full snapshot per
	// resource on every connection event because SSA with the same
	// FieldOwner re-applying `Connections=[<one>]` drops the other
	// peers from this owner's claims, deleting them. Aggregating
	// before apply preserves all peers.
	connMu    sync.Mutex
	connCache map[string]map[string]connectionObservation

	// volCache holds the latest observed per-volume aggregate keyed
	// by `<resource>/<volume>`. Same reason as connCache: SSA with
	// the same FieldOwner replaces the slice's per-key field-claims
	// each apply. Two events from different kinds (device-kind sets
	// DiskState; peer-device sets OutOfSyncKib) would otherwise drop
	// each other's fields between applies. Cache the union and emit
	// the full per-resource snapshot.
	volMu    sync.Mutex
	volCache map[string]map[int32]volumeObservation
	// volumePruneVersion invalidates a kernel sample that raced a deletion
	// or a new events2 dump. It is guarded by volMu.
	volumePruneVersion uint64

	// resourceCache holds the latest observed resource-kind fields
	// (InUse, DrbdState) keyed by resource name. Same SSA-merge
	// reason as the other caches: only the resource-kind event
	// carries InUse, but connection / peer-device events still go
	// through writeStatus — without re-emitting cached InUse the
	// next apply (with InUse=false, omitempty-stripped) drops this
	// owner's f:inUse claim and the apiserver deletes the field.
	resMu    sync.Mutex
	resCache map[string]resourceObservation

	// ReconcileTrigger is the channel the observer emits an
	// `event.GenericEvent` onto whenever a kernel-state lifecycle
	// change for a local Resource lands (Phase 11.7). The
	// ResourceReconciler consumes it via
	// `WatchesRawSource(source.Channel(...))` so satellite-side
	// recovery decisions can wake on observed state even when no
	// apiserver write bumps Generation. Nil disables the trigger
	// (unit-test path).
	ReconcileTrigger chan<- event.GenericEvent

	// lifecycleMu / lifecycleCache hold the last-emitted-trigger
	// signature per resource so emitReconcileTrigger only fires on
	// kernel-state lifecycle changes (create/destroy/role/disk/
	// conn/repl). Pure out-of-sync deltas (the dominant
	// statistics-tick traffic) are suppressed — they re-fire at
	// ~1Hz per peer and would defeat the primary-watch predicate's
	// noise filter if every one woke the reconciler.
	lifecycleMu    sync.Mutex
	lifecycleCache map[string]lifecycleSignature

	// appliedMu / applied hold, per resource, the last status this
	// observer applied and the object version the apiserver answered
	// with. writeStatus skips an apply that would send the same
	// status onto that same version: nothing could have changed it.
	appliedMu sync.Mutex
	applied   map[string]appliedStatus

	// pendingMu guards the hand-off from the goroutine reading events2
	// to the one writing status. pending holds, per resource, what the
	// writer owes it; wake tells the writer there is something.
	// holding is set from the start of a stream until its initial dump
	// ends, and nothing is written meanwhile. previous holds the
	// resources the ended stream knew, to find those the new dump no
	// longer has.
	pendingMu sync.Mutex
	pending   map[string]pendingWrite
	wake      chan struct{}
	holding   bool
	previous  map[string]struct{}
	// releasedAt is when releaseWrites ended the hold, until the pass
	// it woke takes it to report how long the node's state took.
	releasedAt time.Time

	// writeMu makes one write pass at a time: a pass reads the caches
	// when it writes a resource, so with passes in turn the newest view
	// is always the last one sent.
	writeMu sync.Mutex

	// startEvents2 starts the kernel event stream; nil runs drbdsetup.
	// restartDelay is the wait before a stream that ended is started
	// again; zero means events2RestartDelay. Both are for tests.
	startEvents2 func(context.Context) (*drbd.Watcher, func(), error)
	restartDelay time.Duration
	// readDeviceSize reads the size of a DRBD minor in KiB; nil reads
	// sysfs. For tests.
	readDeviceSize func(minor string) (int64, error)
	// initialStateQuiet is how long a stream's dump may go without a
	// line before it is taken as ended; zero means
	// observerInitialStateQuiet. For tests.
	initialStateQuiet time.Duration

	// overflow holds the replicas whose wake-up found the trigger
	// channel full, each once, and overflowSending is set while the
	// one goroutine that hands them over runs (sendOverflow).
	overflowMu      sync.Mutex
	overflow        map[string]struct{}
	overflowSending bool
}

// appliedStatus is one entry of ObserverRunnable.applied.
type appliedStatus struct {
	uid             types.UID
	resourceVersion string
	status          blockstoriov1alpha1.ResourceStatus
	at              time.Time
}

// outOfSyncRefresh is how long a replica whose only change is the
// size of a non-zero out-of-sync count goes without a status write.
// DRBD moves that count on every write to a volume whose bitmap a
// peer never cleared, with both sides UpToDate and nothing else
// changing, and the statistics frames carrying it arrive every few
// seconds: written each time, a few such volumes were most of an
// idle satellite's API requests. LINSTOR does not keep the count at
// all. Going to or from zero is written at once, and so is any
// other change, which carries the current count with it. A volume
// that is not UpToDate, or a replica resyncing with a peer, writes
// every change: the REST view and the CLI render the count as the
// percentage in `SyncTarget(NN%)` / `Inconsistent(NN%)`.
const outOfSyncRefresh = 5 * time.Minute

// observerWriters bounds the resources one write pass writes at once.
// The pass that follows a stream's initial dump writes every replica on
// the node, and reads that hide the replicas of a satellite that just
// started show none of them until it has. One at a time, with a status
// write, a get-gi and a Condition write each, that kept every replica
// of a node with ~140 of them Unknown for tens of seconds; LINSTOR
// sends a reconnected node's state in one batch after the full sync.
const observerWriters = 8

// lifecycleSignature is the compact per-resource fingerprint
// emitReconcileTrigger compares to the cached value to decide
// whether the new observation represents a kernel-state lifecycle
// change worth waking the reconciler on. Out-of-sync deltas and
// other statistics-tick values are intentionally NOT part of the
// signature — they fire too often to be a useful trigger, and no
// local decision waits on one. Nothing periodic wakes the reconciler,
// so a field a decision does wait on belongs in the signature.
type lifecycleSignature struct {
	// Role, DrbdState, Suspended come from resource / device kind
	// frames. Role transitions (Secondary → Primary) and disk-state
	// transitions (UpToDate → Inconsistent, Failed → Diskless) are
	// the load-bearing reconciler wake-ups.
	Role      string
	DrbdState string
	Suspended string

	// perVolume is keyed by VolumeNumber and carries each volume's
	// DiskState + Quorum view. A per-volume DiskState transition
	// matters for the multi-volume RD scenario (one volume
	// flipping to Inconsistent while the other stays UpToDate).
	PerVolume map[int32]volumeLifecycle

	// perConnection is keyed by PeerNodeName and carries the
	// per-peer connection / replication / peer-disk view. A peer
	// flapping to StandAlone or a replication state transition
	// (Established → SyncSource → Established) is a lifecycle
	// event the reconciler must wake on.
	PerConnection map[string]connectionLifecycle
}

// volumeLifecycle is the per-volume slice of lifecycleSignature.
// Out-of-sync byte counts deliberately excluded — see comment on
// lifecycleSignature.
type volumeLifecycle struct {
	DiskState string
	Quorum    bool
	HasQuorum bool
}

// connectionLifecycle is the per-peer slice of lifecycleSignature.
//
// PeerRole is in it because several local decisions refuse while a
// peer is Primary (the latch-free mkfs retry, the recovery and late-add
// promotes) and wait for the peer to step down; no other frame and no
// write to the peer's Resource reports that step-down to this node.
type connectionLifecycle struct {
	Connected        bool
	Message          string
	ReplicationState string
	PeerRole         string
	// peerDisk keyed by VolumeNumber. The peer's view of a
	// volume's disk-state matters for partition recovery: a peer
	// disk flipping to Outdated is the signal that triggers our
	// auto-disconnect / fence path.
	PeerDisk map[int32]string
}

// resourceObservation is the cached per-resource state observer
// re-emits on every apply so SSA-merge doesn't drop InUse between
// connection / peer-device events. Role and Suspended ride along
// for the same reason: both come from the resource-kind frame, and
// without caching the next non-resource event would strip f:role /
// f:suspended off the observer's owner claim.
type resourceObservation struct {
	InUse          bool
	DrbdState      string
	Role           string
	Suspended      string
	PromotionScore *int32
	MayPromote     *bool

	// ForceIOFailures and Unloaded feed the DRBD workarounds' hints
	// only (workaround_hints.go); Unloaded marks a resource whose
	// kernel slot was destroyed.
	ForceIOFailures bool
	Unloaded        bool
}

// NeedLeaderElection reports that this runnable does NOT need
// leader election — every satellite must run its own observer
// independently. The c-r manager has leader election disabled
// at the Config level anyway, so this is belt-and-braces.
func (*ObserverRunnable) NeedLeaderElection() bool { return false }

// Start launches the events2 reader, the status writer and the resync
// ticker. Returns when ctx cancels.
//
// The reader never waits on the apiserver: it folds each frame into the
// caches and marks the resource pending. The writer then writes each
// pending resource's whole view once, however many frames it took.
// Writing every frame in the reader, as before, made the reader as slow
// as the apiserver round trips; during a node's resync storm the frames
// queued in the channel, then in the pipe, then in drbdsetup's netlink
// socket, until the kernel dropped notifications and drbdsetup exited.
// LINSTOR likewise reads events2 apart from what it reports.
//
// drbdsetup events2 ends on its own when it falls behind: the kernel
// drops notifications its socket has no room for, and drbdsetup exits
// on that error rather than carry on with a state it knows is
// incomplete. LINSTOR restarts the stream and drops its state
// (DrbdEventService); so does this: the new stream's initial dump
// rebuilds the caches.
func (o *ObserverRunnable) Start(ctx context.Context) error {
	logger := log.FromContext(ctx).WithName("observer")

	o.holdWrites()

	stream, stop, err := o.events2Source()(ctx)
	if err != nil {
		return errors.Wrap(err, "start drbdsetup events2")
	}

	adm := drbd.NewAdm(o.Exec)

	go o.writeLoop(ctx, adm)
	go o.resyncLoop(ctx)

	for {
		o.follow(ctx, logger, stream)
		stop()

		select {
		case <-ctx.Done():
			return nil
		default:
		}

		logger.Info("drbdsetup events2 ended; reading the kernel state afresh",
			"after", o.events2RestartDelay())
		o.forgetObserved()

		var started bool

		stream, stop, started = o.restartEvents2(ctx, logger)
		if !started {
			return nil
		}
	}
}

// follow reads every frame of one events2 stream until it ends.
//
// Until the `exists -` line ends the initial dump, change and destroy
// frames are kept back and replayed after it, as LINSTOR's
// DrbdEventsMonitor does: a change the kernel reported while the dump
// was being written may be newer than the dump's line for the same
// object, and must not be overwritten by it.
//
// The dump comes in one burst. Should its end line never come, writes
// would stay held and the node's replicas hidden for as long as the
// stream runs, so once the stream has sent no line for
// initialStateWait the dump is taken as ended. The rest of the dump
// may still come after that: until its end line does, no resource is
// taken as gone, and a dump line does not overwrite an object a frame
// applied since has set.
func (o *ObserverRunnable) follow(ctx context.Context, logger logr.Logger, stream *drbd.Watcher) {
	events := make(chan drbd.Event, observerEventBuffer)

	go func() {
		watchErr := stream.Watch(ctx, events)
		if watchErr != nil && !errors.Is(watchErr, context.Canceled) {
			logger.Error(watchErr, "events2 watch")
		}
	}()

	dump := &initialDump{o: o}

	quiet := time.NewTimer(o.initialStateWait())
	defer quiet.Stop()

	for {
		select {
		case ev, ok := <-events:
			if !ok {
				return
			}

			if dump.take(ctx, ev) {
				quiet.Reset(o.initialStateWait())
			}
		case <-quiet.C:
			if !dump.dumped {
				logger.Info("drbdsetup events2 sent no end of its initial state; writing the state read so far",
					"quiet", o.initialStateWait(), "held", len(dump.deferred))
				dump.end(ctx, false)
			}
		}
	}
}

// initialDump is where follow is in one stream's initial dump.
type initialDump struct {
	o *ObserverRunnable

	// deferred holds the change and destroy frames kept back behind
	// the dump; dumped is set once it has ended or been taken as ended.
	deferred []drbd.Event
	dumped   bool

	// late is set from when the dump is taken as ended until its end
	// line comes after all.
	late *lateDump
}

// take applies or keeps back one frame, and reports whether the dump
// is still being read, so the quiet timer starts again.
func (d *initialDump) take(ctx context.Context, ev drbd.Event) bool {
	switch {
	case d.late != nil:
		d.late = d.o.ingestLate(ctx, d.late, ev)
	case d.dumped:
		d.o.ingestEvent(ctx, ev)
	case ev.EndsInitialState():
		d.end(ctx, true)
	case ev.Action == eventActionExists:
		d.o.ingestEvent(ctx, ev)

		return true
	default:
		// A change kept back shows the stream is alive as much as a
		// dump line does.
		d.deferred = append(d.deferred, ev)

		return true
	}

	return false
}

// end ends the dump, or takes it as ended (whole false): the frames
// kept back are replayed and writes released.
func (d *initialDump) end(ctx context.Context, whole bool) {
	d.dumped = true

	if !whole {
		d.late = &lateDump{}
	}

	for _, held := range d.deferred {
		d.late.record(held)
		d.o.ingestEvent(ctx, held)
	}

	d.deferred = nil

	d.o.releaseWrites(ctx, whole)
}

// ingestLate applies a frame that came after the dump was taken as
// ended, and returns nil once the dump's end line has come.
func (o *ObserverRunnable) ingestLate(ctx context.Context, late *lateDump, ev drbd.Event) *lateDump {
	switch {
	case ev.EndsInitialState():
		o.clearDeparted()

		return nil
	case ev.Action == eventActionExists:
		if !late.covers(ev) {
			o.ingestEvent(ctx, ev)
		}
	default:
		late.record(ev)
		o.ingestEvent(ctx, ev)
	}

	return late
}

// lateDump holds the objects that frames applied after a dump was
// taken as ended have set, and whether they destroyed them. A dump
// line that comes later for such an object, or for a part of one
// destroyed, is older than the frame.
type lateDump struct {
	set map[dumpObject]bool
}

// dumpObject names the kernel object an events2 frame is about.
type dumpObject struct {
	kind, name, peer, volume, local, remote string
}

func objectOf(ev drbd.Event) dumpObject {
	return dumpObject{
		kind:   ev.Kind,
		name:   ev.Fields["name"],
		peer:   ev.Fields["peer-node-id"],
		volume: ev.Fields["volume"],
		local:  ev.Fields["local"],
		remote: ev.Fields["remote"],
	}
}

// record notes a frame that is not a dump line. A nil lateDump, that
// of a dump which ended whole, records nothing.
func (l *lateDump) record(ev drbd.Event) {
	if l == nil {
		return
	}

	if l.set == nil {
		l.set = map[dumpObject]bool{}
	}

	obj := objectOf(ev)
	l.set[obj] = l.set[obj] || ev.Action == eventActionDestroy
}

// covers reports whether a dump line is older than a frame recorded
// for its object, or for the connection or resource it belongs to and
// that the frame destroyed.
func (l *lateDump) covers(ev drbd.Event) bool {
	obj := objectOf(ev)

	if _, ok := l.set[obj]; ok {
		return true
	}

	if l.set[dumpObject{kind: eventKindResource, name: obj.name}] {
		return true
	}

	return obj.peer != "" && l.set[dumpObject{kind: eventKindConnection, name: obj.name, peer: obj.peer}]
}

// restartEvents2 starts a new stream after the restart delay, retrying
// until it starts (true) or ctx ends (false).
func (o *ObserverRunnable) restartEvents2(ctx context.Context, logger logr.Logger) (*drbd.Watcher, func(), bool) {
	for {
		select {
		case <-ctx.Done():
			return nil, nil, false
		case <-time.After(o.events2RestartDelay()):
		}

		stream, stop, err := o.events2Source()(ctx)
		if err == nil {
			return stream, stop, true
		}

		logger.Error(err, "restart drbdsetup events2")
	}
}

// forgetObserved drops everything the ended stream told the observer
// and holds writes until the new stream's dump ends. A peer or volume
// that went away while no stream ran sends no destroy frame afterwards,
// so a kept entry would be re-written forever; the new stream's initial
// dump restates everything that still exists. The resources the ended
// stream knew are kept by name, so releaseWrites can clear those the
// new dump leaves out.
func (o *ObserverRunnable) forgetObserved() {
	// Wait for a pass in flight: it must not write a view the clearing
	// below has half emptied.
	o.writeMu.Lock()
	defer o.writeMu.Unlock()

	known := o.cachedResourceNames()

	o.pendingMu.Lock()
	o.holding = true
	o.pending = nil

	if o.previous == nil {
		o.previous = map[string]struct{}{}
	}

	// A stream that ended before its own dump did adds to, rather than
	// replaces, what the one before it knew.
	for _, name := range known {
		o.previous[name] = struct{}{}
	}
	o.pendingMu.Unlock()

	o.volMu.Lock()
	o.volCache = nil
	o.volumePruneVersion++
	o.volMu.Unlock()

	o.connMu.Lock()
	o.connCache = nil
	o.connMu.Unlock()

	o.resMu.Lock()
	o.resCache = nil
	o.resMu.Unlock()

	o.lifecycleMu.Lock()
	o.lifecycleCache = nil
	o.lifecycleMu.Unlock()
}

// holdWrites stops the writer until releaseWrites: a stream is about
// to start, and its initial dump is not whole until it ends.
func (o *ObserverRunnable) holdWrites() {
	o.pendingMu.Lock()
	defer o.pendingMu.Unlock()

	o.holding = true
}

// releaseWrites runs when a stream's initial dump has ended, or has
// been taken as ended (whole false). Every resource the dump restated
// is written once from its complete view, and the reconciler is woken
// for each, which the dump's frames did not do while writes were held.
// Only a dump that ended whole tells what went away; for one taken as
// ended, clearDeparted waits for its end line.
func (o *ObserverRunnable) releaseWrites(ctx context.Context, whole bool) {
	current := o.cachedResourceNames()

	o.pendingMu.Lock()

	if o.pending == nil {
		o.pending = map[string]pendingWrite{}
	}

	for _, name := range current {
		entry := o.pending[name]
		entry.probeGI = true
		o.pending[name] = entry
	}

	if whole {
		o.markDepartedLocked(current)
	}

	o.holding = false
	o.releasedAt = time.Now()
	o.pendingMu.Unlock()

	o.signalWriter()

	for _, name := range current {
		o.emitReconcileTrigger(ctx, &observation{ResourceName: name})
	}
}

// clearDeparted runs when the end line of a dump taken as ended comes
// after all, and writes as gone what the dump did not restate.
func (o *ObserverRunnable) clearDeparted() {
	current := o.cachedResourceNames()

	o.pendingMu.Lock()

	if o.pending == nil {
		o.pending = map[string]pendingWrite{}
	}

	o.markDepartedLocked(current)
	o.pendingMu.Unlock()

	o.signalWriter()
}

// markDepartedLocked marks as gone each resource the ended stream knew
// and the new dump did not restate: it went away while no stream ran.
// pendingMu must be held.
func (o *ObserverRunnable) markDepartedLocked(current []string) {
	restated := make(map[string]struct{}, len(current))
	for _, name := range current {
		restated[name] = struct{}{}
	}

	for name := range o.previous {
		if _, ok := restated[name]; !ok {
			o.pending[name] = pendingWrite{departed: true}
		}
	}

	o.previous = nil
}

func (o *ObserverRunnable) isHolding() bool {
	o.pendingMu.Lock()
	defer o.pendingMu.Unlock()

	return o.holding
}

func (o *ObserverRunnable) events2Source() func(context.Context) (*drbd.Watcher, func(), error) {
	if o.startEvents2 != nil {
		return o.startEvents2
	}

	return drbd.StartDrbdsetupEvents2
}

func (o *ObserverRunnable) events2RestartDelay() time.Duration {
	if o.restartDelay > 0 {
		return o.restartDelay
	}

	return events2RestartDelay
}

func (o *ObserverRunnable) initialStateWait() time.Duration {
	if o.initialStateQuiet > 0 {
		return o.initialStateQuiet
	}

	return observerInitialStateQuiet
}

// observerInitialStateQuiet bounds how long writes stay held for a dump
// whose `exists -` line does not come. drbdsetup writes the dump in one
// burst, well under a second on a node with a few hundred replicas, so
// a gap this long means the line is missing, not late. LINSTOR waits
// for it with no bound; a satellite that did would hide its node's
// replicas until the stream next restarts.
const observerInitialStateQuiet = 10 * time.Second

// events2RestartDelay is LINSTOR's RESTART_EVENTS2_STREAM_TIMEOUT.
const events2RestartDelay = 5 * time.Second

// observerResyncInterval is how often the observer re-applies its
// cached per-resource state to the apiserver. Belt-and-braces
// against the race where the first `exists` device frame lands
// before the controller has created the Resource CRD: the SSA
// Patch returns NotFound, the event is silenced, and drbd-9
// never emits a follow-up `change` because the state hasn't
// moved. Without the periodic re-emit, the Resource lives its
// whole lifetime with Status.Volumes[i].diskState blank.
const observerResyncInterval = 5 * time.Second

// resyncLoop ticks every observerResyncInterval and re-applies
// every cached resource's full snapshot. writeStatus sends only the
// replicas whose status differs from the last apply or that someone
// else wrote since; a no-op apply is still a request, and a hundred of
// them every tick crowd out the frames that carry real changes.
func (o *ObserverRunnable) resyncLoop(ctx context.Context) {
	ticker := time.NewTicker(observerResyncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			o.resyncOnce(ctx)
		}
	}
}

// resyncOnce marks every known resource pending and writes them,
// reading afresh the GI of those whose GI may have moved with no frame
// (giMayMove) and every device size (refreshDeviceSizes). The pass waits for one the writer has in flight, and
// writes nothing while a stream's dump is being read.
func (o *ObserverRunnable) resyncOnce(ctx context.Context) {
	o.refreshDeviceSizes()

	for _, name := range o.cachedResourceNames() {
		probe := o.giMayMove(name)
		o.markPending(name, func(entry *pendingWrite) {
			entry.probeGI = entry.probeGI || probe
			entry.probeMissingDiskState = true
		})
	}

	o.flush(ctx, drbd.NewAdm(o.Exec))
}

// giMayMove reports whether the resync has to read the GI of name: a
// data-bearing volume whose GI was never read, or one still at its day0
// GI while some replica of name is Primary.
//
// DRBD moves a GI with no events2 frame: a replica promoted mints a new
// current UUID on its first write after, and its connected peers take
// it then. A GI read once and kept could leave a written volume showing
// day0, and the seed gates (isDay0SeededVolume) would let a new replica
// skip the sync of data written since. That is the only reading of the
// GI that can go wrong, and only from a day0 GI: one that left day0
// never comes back to it, and the gates treat every other GI alike. A
// day0 GI moves only once a replica is Primary, which a frame reports.
// So a volume whose GI left day0, or that no replica writes to, needs
// no read until a frame changes it; reading every data-bearing volume
// every 5 s cost a drbdsetup run per volume, twenty a second on a node
// with a hundred replicas, while nothing happened.
func (o *ObserverRunnable) giMayMove(name string) bool {
	day0 := false

	o.volMu.Lock()

	cache := o.volCache[name]
	for volNum := range cache {
		vol := cache[volNum]
		if !isDataBearingDiskState(drbd.DiskState(vol.DiskState)) || vol.CurrentUUID != "" {
			continue
		}

		if vol.ProbedGI == "" {
			o.volMu.Unlock()

			return true
		}

		if isDay0GI(name, vol.VolumeNumber, vol.ProbedGI) {
			day0 = true
		}
	}

	o.volMu.Unlock()

	return day0 && o.anyPrimary(name)
}

// carriesRole reports whether a frame carried a role, the local
// replica's or a peer's.
func carriesRole(ev *observation) bool {
	if ev.HasResource && ev.Role != "" {
		return true
	}

	for _, c := range ev.Connections {
		if c.PeerRole != "" {
			return true
		}
	}

	return false
}

// isDay0GI reports whether gi is the day0 GI of volume vol of name,
// under either spelling of the name the GI may have been stamped with.
func isDay0GI(name string, vol int32, gi string) bool {
	return strings.EqualFold(gi, drbd.Day0GIFor(name, vol)) ||
		strings.EqualFold(gi, drbd.Day0GIFor(naming.Key(name), vol))
}

// anyPrimary reports whether the local replica of name or a peer it is
// connected to is Primary.
func (o *ObserverRunnable) anyPrimary(name string) bool {
	o.resMu.Lock()
	local := o.resCache[name].Role
	o.resMu.Unlock()

	if strings.EqualFold(local, drbdRolePrimary) {
		return true
	}

	o.connMu.Lock()
	defer o.connMu.Unlock()

	for _, peer := range o.connCache[name] {
		if strings.EqualFold(peer.PeerRole, drbdRolePrimary) {
			return true
		}
	}

	return false
}

// cachedResourceNames returns the union of resource keys held by
// the per-volume, per-connection, and resource-state caches. Used
// by resyncOnce.
func (o *ObserverRunnable) cachedResourceNames() []string {
	seen := map[string]struct{}{}

	o.volMu.Lock()
	for name := range o.volCache {
		seen[name] = struct{}{}
	}
	o.volMu.Unlock()

	o.connMu.Lock()
	for name := range o.connCache {
		seen[name] = struct{}{}
	}
	o.connMu.Unlock()

	o.resMu.Lock()
	for name := range o.resCache {
		seen[name] = struct{}{}
	}
	o.resMu.Unlock()

	out := make([]string, 0, len(seen))
	for name := range seen {
		out = append(out, name)
	}

	return out
}

// snapshotFor returns the full cached observation for one
// resource: every known volume, every known peer connection, and
// the resource-level InUse/DrbdState. Used by resyncOnce to
// rebuild the SSA payload from cache.
func (o *ObserverRunnable) snapshotFor(name string) observation {
	out := observation{ResourceName: name}

	o.volMu.Lock()
	if cache, ok := o.volCache[name]; ok {
		for volNum := range cache {
			out.Volumes = append(out.Volumes, cache[volNum])
		}
	}
	o.volMu.Unlock()

	o.connMu.Lock()
	if peers, ok := o.connCache[name]; ok {
		for _, c := range peers {
			out.Connections = append(out.Connections, c)
		}
	}
	o.connMu.Unlock()

	o.resMu.Lock()
	if r, ok := o.resCache[name]; ok {
		out.InUse = r.InUse
		out.DrbdState = r.DrbdState
		out.Role = r.Role
		out.Suspended = r.Suspended
		out.PromotionScore = r.PromotionScore
		out.MayPromote = r.MayPromote
	}
	o.resMu.Unlock()

	return out
}

// mergePromotion folds a resource frame's promotion tokens into the
// cache. A frame without them keeps the cached values; a `destroy`
// frame clears both, because the slot that had the score is gone and
// LINSTOR drops the volatile state on stream close
// (ResourceStateEventHandler). Keeping them would leave the view
// calling a torn-down replica promotable, which hides it from
// linstor-csi's health check.
func mergePromotion(cur *resourceObservation, ev *observation) {
	if ev.HasKernelLoaded && !ev.KernelLoaded {
		cur.PromotionScore = nil
		cur.MayPromote = nil

		return
	}

	if ev.PromotionScore != nil || ev.PromotionScoreInvalid {
		cur.PromotionScore = ev.PromotionScore
	}

	if ev.MayPromote != nil {
		cur.MayPromote = ev.MayPromote
	}
}

// mergeResource caches the resource-kind observation (InUse,
// DrbdState) so subsequent connection / peer-device event applies
// re-emit them. Without this, an event that doesn't carry InUse
// strips f:inUse off the observer's owner claim and the apiserver
// deletes the field — manifesting as the auto-diskful promotion
// regression where the controller never sees InUse=true even
// though DRBD reports the replica as Primary.
func (o *ObserverRunnable) mergeResource(ev *observation) {
	if ev.ResourceName == "" {
		return
	}

	o.resMu.Lock()
	defer o.resMu.Unlock()

	if o.resCache == nil {
		o.resCache = map[string]resourceObservation{}
	}

	cur := o.resCache[ev.ResourceName]

	// HasResource events (translateResourceEvent) carry an
	// authoritative role transition. Update cached InUse / Role /
	// Suspended only from these; other event kinds leave the
	// fields at zero-value which would falsely clear the cache.
	if ev.HasResource {
		cur.InUse = ev.InUse
		cur.Role = ev.Role
		cur.Suspended = normalizeSuspended(ev.Suspended)
		cur.ForceIOFailures = ev.ForceIOFailures
		cur.Unloaded = ev.HasKernelLoaded && !ev.KernelLoaded

		mergePromotion(&cur, ev)
	}

	// DrbdState flows from device-kind events (translateDeviceEvent
	// sets it from the `disk` field). Update whenever the event
	// carries a non-empty value.
	if ev.DrbdState != "" {
		cur.DrbdState = ev.DrbdState
	}

	o.resCache[ev.ResourceName] = cur

	// Re-emit cached values so writeStatus' apply sees them every
	// time, not just on the event kind that produced them. Without
	// this, a connection event right after a role transition
	// strips the f:inUse / f:role / f:suspended claims and the
	// apiserver deletes the fields.
	ev.InUse = cur.InUse
	ev.DrbdState = cur.DrbdState
	ev.Role = cur.Role
	ev.Suspended = cur.Suspended
	ev.PromotionScore = cur.PromotionScore
	ev.MayPromote = cur.MayPromote
}

// pendingWrite is what the writer owes one resource.
type pendingWrite struct {
	// probeGI reads the GI of the resource's data-bearing volumes from
	// disk: a frame changed a volume, or a resync or a new stream asks
	// for it. Without it the write carries the GI last read.
	probeGI bool
	// probeMissingDiskState checks for gaps in the events2 device view on resync.
	probeMissingDiskState bool
	// detachFailed answers a device frame that reported disk:Failed.
	detachFailed bool
	// kernelLoaded is the KernelLoaded value the last resource frame
	// carried; nil when no resource frame came.
	kernelLoaded *bool
	// departed means the kernel no longer has the resource: a destroy
	// frame, or a new stream's dump that left it out.
	departed bool
}

// ingestEvent folds one events2 frame into the caches.
func (o *ObserverRunnable) ingestEvent(ctx context.Context, ev drbd.Event) {
	obs, ok := translateEvent(ev)
	if !ok {
		return
	}

	o.ingest(ctx, &obs)
}

// ingest folds an observation into the caches, wakes the reconciler on
// a lifecycle change, and marks the resource pending for the writer.
// It does not touch the apiserver or run DRBD tools, so the events2
// reader never waits on either.
//
// Connection observations arrive one peer at a time and volume ones one
// volume at a time; the caches hold the union, and the writer sends it
// whole (completeFromCache).
func (o *ObserverRunnable) ingest(ctx context.Context, ev *observation) {
	if ev.ResourceName == "" {
		return
	}

	if ev.Destroyed {
		o.forgetResource(ev.ResourceName)
		o.markPending(ev.ResourceName, func(entry *pendingWrite) { *entry = pendingWrite{departed: true} })

		if !o.isHolding() {
			o.sendReconcileTrigger(ctx, ev.ResourceName)
		}

		return
	}

	// Read before mergeResource puts the cached disk state on ev.
	failed := ev.DrbdState == drbdDiskStateFailed

	// A frame that carries a role, the local one or a peer's, reads the
	// GI: a replica that wrote while Primary moved the GI with no frame
	// of its own, and once no replica is Primary the resync no longer
	// reads a day0 GI (giMayMove). Read before the merges put the
	// cached roles on ev.
	role := carriesRole(ev)

	// mergeVolumes reads a destroyed connection off ev before
	// mergeConnections replaces ev.Connections with the cached peers.
	o.mergeVolumes(ev)
	o.mergeConnections(ev)
	o.mergeResource(ev)

	// mergeVolumes leaves ev.Volumes empty when the frame changed no
	// volume; a statistics tick then costs no get-gi.
	probe := len(ev.Volumes) > 0 || role

	// Phase 11.7: wake the ResourceReconciler on every kernel-state
	// lifecycle change (resource lifecycle, role, disk, conn, repl).
	// Many recovery decisions (a peer flapping to StandAlone, the local
	// disk going Failed → Diskless) generate no apiserver Spec write,
	// so Generation never bumps and the primary For watch sees
	// nothing. Statistics ticks are filtered by emitReconcileTrigger's
	// signature compare. Not while a dump is being read: the view is
	// partial, and releaseWrites wakes every resource once it is whole.
	if !o.isHolding() {
		o.emitReconcileTrigger(ctx, ev)
	}

	o.markPending(ev.ResourceName, func(entry *pendingWrite) {
		entry.departed = false
		entry.probeGI = entry.probeGI || probe
		entry.detachFailed = entry.detachFailed || failed

		if ev.HasKernelLoaded {
			loaded := ev.KernelLoaded
			entry.kernelLoaded = &loaded
		}
	})
}

// forgetResource drops what the caches hold for a resource the kernel
// destroyed. LINSTOR's tracker removes it the same way; kept, it would
// be re-written by every resync for as long as the satellite runs.
func (o *ObserverRunnable) forgetResource(name string) {
	o.volMu.Lock()
	delete(o.volCache, name)
	o.volumePruneVersion++
	o.volMu.Unlock()

	o.connMu.Lock()
	delete(o.connCache, name)
	o.connMu.Unlock()

	o.resMu.Lock()
	delete(o.resCache, name)
	o.resMu.Unlock()

	o.lifecycleMu.Lock()
	delete(o.lifecycleCache, name)
	o.lifecycleMu.Unlock()
}

// markPending updates what the writer owes name and wakes the writer.
func (o *ObserverRunnable) markPending(name string, update func(*pendingWrite)) {
	o.pendingMu.Lock()

	if o.pending == nil {
		o.pending = map[string]pendingWrite{}
	}

	entry := o.pending[name]
	update(&entry)
	o.pending[name] = entry
	o.pendingMu.Unlock()

	o.signalWriter()
}

// signalWriter wakes the writer without waiting: a wake-up already
// queued covers this one too.
func (o *ObserverRunnable) signalWriter() {
	select {
	case o.wakeChannel() <- struct{}{}:
	default:
	}
}

func (o *ObserverRunnable) wakeChannel() chan struct{} {
	o.pendingMu.Lock()
	defer o.pendingMu.Unlock()

	if o.wake == nil {
		o.wake = make(chan struct{}, 1)
	}

	return o.wake
}

// writeLoop writes pending resources whenever the reader marks some.
func (o *ObserverRunnable) writeLoop(ctx context.Context, adm *drbd.Adm) {
	wake := o.wakeChannel()

	for {
		select {
		case <-ctx.Done():
			return
		case <-wake:
			o.flush(ctx, adm)
		}
	}
}

// flush writes every pending resource once, from its view at the time
// of the write. Frames that arrive meanwhile mark the resource pending
// again for the next pass. Nothing is written while a stream's dump is
// being read; the entries wait for releaseWrites.
//
// The statuses of a pass go out before its KernelLoaded Conditions.
// The pass after a dump writes every replica on the node, and reads
// that hide the replicas of a satellite that just started show each
// one again only once its status is out: with a Condition written
// ahead of each status, they came back at half the rate the satellite
// could write them.
func (o *ObserverRunnable) flush(ctx context.Context, adm *drbd.Adm) {
	o.writeMu.Lock()
	defer o.writeMu.Unlock()

	o.pendingMu.Lock()

	if o.holding {
		o.pendingMu.Unlock()

		return
	}

	batch := o.pending
	o.pending = nil
	released := o.releasedAt
	o.releasedAt = time.Time{}
	o.pendingMu.Unlock()

	names := make([]string, 0, len(batch))
	for name := range batch {
		names = append(names, name)
	}

	sort.Strings(names)

	o.forEachPending(ctx, names, func(name string) { o.writeResource(ctx, adm, name, batch[name]) })

	// A pass cut short by shutdown did not write them all.
	if !released.IsZero() && ctx.Err() == nil {
		log.FromContext(ctx).WithName("observer").Info("DRBD state written after the events2 dump",
			"resources", len(names), "took", time.Since(released))
	}

	o.forEachPending(ctx, names, func(name string) {
		owed := batch[name]
		if owed.kernelLoaded != nil && !owed.departed {
			o.stampKernelLoadedLogged(ctx, log.FromContext(ctx).WithName("observer"), name, *owed.kernelLoaded)
		}
	})
}

// forEachPending runs write for every name, observerWriters at a time,
// and waits for all of them. It stops starting new ones once ctx ends.
func (*ObserverRunnable) forEachPending(ctx context.Context, names []string, write func(name string)) {
	sem := make(chan struct{}, observerWriters)

	var wg sync.WaitGroup

	for _, name := range names {
		if ctx.Err() != nil {
			break
		}

		sem <- struct{}{}

		wg.Go(func() {
			defer func() { <-sem }()

			write(name)
		})
	}

	wg.Wait()
}

// writeResource carries out what the writer owes one resource.
func (o *ObserverRunnable) writeResource(ctx context.Context, adm *drbd.Adm, name string, owed pendingWrite) {
	logger := log.FromContext(ctx).WithName("observer")

	if owed.detachFailed {
		o.detachFailedReplica(ctx, logger, adm, name)
	}

	if owed.departed {
		o.writeDeparted(ctx, logger, name)

		return
	}

	// The KernelLoaded Condition it owes is stamped by flush once the
	// pass's statuses are out.

	view, known := o.cachedView(name)
	if !known {
		return
	}

	if owed.probeGI {
		o.backfillCurrentGI(ctx, adm, &view)
	}

	view.probeMissingDiskState = owed.probeMissingDiskState

	err := o.writeStatus(ctx, &view)

	switch {
	case err == nil:
	case apierrors.IsNotFound(err):
		// Resource CRD not yet created — convergence-pending; the
		// resync writes it once the CRD lands.
	default:
		logger.Error(err, "write Resource.Status", "resource", name)
	}
}

// writeDeparted writes a resource the kernel no longer has: no observed
// state at all, and KernelLoaded=False. Otherwise its status would keep
// the last state seen, Connected and UpToDate, for good.
func (o *ObserverRunnable) writeDeparted(ctx context.Context, logger logr.Logger, name string) {
	err := o.writeStatus(ctx, &observation{ResourceName: name})
	if err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "clear Resource.Status of a departed resource", "resource", name)
	}

	o.forgetApplied(name)
	o.stampKernelLoadedLogged(ctx, logger, name, false)
}

func (o *ObserverRunnable) stampKernelLoadedLogged(ctx context.Context, logger logr.Logger, name string, loaded bool) {
	err := o.stampKernelLoaded(ctx, name, loaded)
	if err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "stamp KernelLoaded Condition", "resource", name)
	}
}

// detachFailedReplica is the backing-device-failure auto-detach
// (kernel-reported disk:Failed → drbdadm detach) plus the SkipDisk prop
// write that pins the next reconcile onto `drbdadm adjust --skip-disk`.
//
// Scenario 5.11 (UG9 §4428-4460): kernel reports `change device
// disk:Failed` when the backing block device starts returning I/O
// errors (LV missing / zvol destroyed / disk physically gone).
// Two side-effects must converge before the resource is usable
// again on this node:
//
//  1. Detach the failed lower disk so the kernel stops bashing
//     dead I/O — this transitions the volume to Diskless (the
//     resource keeps serving I/O via DRBD's network path to
//     UpToDate peers).
//  2. Stamp `DrbdOptions/SkipDisk=True` onto Resource.Spec.Props
//     so the next `drbdadm adjust` call skips disk-level
//     reconfiguration (which would try to re-attach the dead
//     disk). The reconciler reads the prop and appends
//     `--skip-disk` to its Adjust invocation.
//
// Operator clears the prop with
// `linstor r sp <node> <rsc> DrbdOptions/SkipDisk` (no value);
// the existing prop-management path drops the key and the next
// reconcile resumes normal `drbdadm adjust` (which then tries to
// re-attach the disk if the underlying block device is back).
func (o *ObserverRunnable) detachFailedReplica(ctx context.Context, logger logr.Logger, adm *drbd.Adm, name string) {
	err := adm.Detach(ctx, name)
	if err != nil {
		logger.Error(err, "auto-detach on Failed", "resource", name)
	} else {
		logger.Info("auto-detached failed replica", "resource", name)
	}

	err = o.writeSkipDiskProp(ctx, name)

	switch {
	case err == nil:
		logger.Info("set DrbdOptions/SkipDisk on failed replica", "resource", name)
	case apierrors.IsNotFound(err):
		// Resource CRD not yet created — convergence-pending; same
		// silence policy as writeStatus.
	default:
		logger.Error(err, "set SkipDisk prop on Failed", "resource", name)
	}
}

// backfillCurrentGI fills ev.Volumes[].CurrentUUID from the on-disk GI
// (`drbdadm get-gi`) when the events2 frame did not carry it. On DRBD
// 9.3.2 `drbdsetup events2 --full` omits current-uuid on device
// frames, so the events2-sourced CurrentGI is always empty and the
// seed-safety gates' day0-sibling discriminator (isDay0SeededVolume)
// can never recognise a fresh day0 winner — forcing a staggered late
// replica into a needless SyncTarget. Reading get-gi backfills it so
// Status.Volumes[].CurrentGI carries the real current-UUID and the
// gate works.
//
// Only volumes in a data-bearing disk state are probed (UpToDate /
// Consistent / Outdated) — a fresh Inconsistent slot has no
// meaningful GI to publish yet. Best-effort: a get-gi error leaves
// CurrentUUID empty and forgets the GI read before, so a write that
// does not probe publishes none rather than one from an older data
// generation (the gate stays conservative).
func (o *ObserverRunnable) backfillCurrentGI(ctx context.Context, adm *drbd.Adm, ev *observation) {
	for i := range ev.Volumes {
		vol := &ev.Volumes[i]

		if !isDataBearingDiskState(drbd.DiskState(vol.DiskState)) {
			continue
		}

		if vol.CurrentUUID == "" && vol.BackingDev != "" {
			current := o.readCurrentGI(ctx, adm, ev.ResourceName, vol)

			vol.CurrentUUID = current
			o.rememberProbedGI(ev.ResourceName, vol.VolumeNumber, current)
		}

		if vol.CurrentUUID != "" && o.RecordGI != nil {
			o.RecordGI(ev.ResourceName, vol.VolumeNumber, vol.CurrentUUID)
		}
	}
}

// readCurrentGI reads one volume's current-UUID, from the kernel
// when the replica has a peer to name the volume by, else from the
// backing device. It returns empty when neither read found one.
//
// The resync reads the volumes whose GI may have moved with no events2
// frame (giMayMove).
//
// drbdmeta opens the backing device read-write, and udev answers the
// close with a change uevent for the device and each of its
// partitions. Read that way on every resync, a hundred replicas held
// a satellite at its CPU limit, with the disk rescans the uevents set
// off. drbdsetup asks the kernel over netlink and opens nothing.
//
// Every peer the observer holds is asked, not only the lowest: right
// after a replica is deleted the observer still holds the peer the
// kernel just dropped, and asking only that one fell through to
// drbdmeta --force against the attached, in-use backing device of a
// Primary. A replica with peers whose reads all failed publishes no GI
// this time rather than read the disk: the kernel owns the metadata of
// an attached device, and what drbdmeta finds there can trail it. The
// backing device is read only for a replica without peers, which no
// drbdsetup get-gi can name.
func (o *ObserverRunnable) readCurrentGI(ctx context.Context, adm *drbd.Adm, name string, vol *volumeObservation) string {
	peers := o.peerNodeIDs(name)

	for _, peer := range peers {
		current, err := adm.KernelCurrentGI(ctx, name, peer, vol.VolumeNumber)
		if err == nil && current != "" {
			return current
		}
	}

	if len(peers) > 0 {
		return ""
	}

	current, err := adm.CurrentGI(ctx, name, vol.VolumeNumber, vol.BackingDev)
	if err != nil {
		return ""
	}

	return current
}

// peerNodeIDs returns the DRBD node-ids of name's peers the observer
// has seen, lowest first, for naming a peer device to drbdsetup.
func (o *ObserverRunnable) peerNodeIDs(name string) []int32 {
	o.connMu.Lock()
	defer o.connMu.Unlock()

	ids := make([]int32, 0, len(o.connCache[name]))

	for _, peer := range o.connCache[name] {
		if peer.PeerDRBDNodeID != nil {
			ids = append(ids, *peer.PeerDRBDNodeID)
		}
	}

	slices.Sort(ids)

	return ids
}

// rememberProbedGI keeps a get-gi result on the cached volume, so the
// next write that does not probe still publishes it. An empty result
// forgets the one before.
func (o *ObserverRunnable) rememberProbedGI(name string, volume int32, currentUUID string) {
	o.volMu.Lock()
	defer o.volMu.Unlock()

	cached, ok := o.volCache[name][volume]
	if !ok {
		return
	}

	cached.ProbedGI = currentUUID
	o.volCache[name][volume] = cached
}

// isDataBearingDiskState reports whether a DRBD disk state means the
// replica carries real data worth publishing a current-UUID for
// (UpToDate / Consistent / Outdated). A fresh Inconsistent slot has no
// meaningful GI yet.
func isDataBearingDiskState(s drbd.DiskState) bool {
	return s == drbd.DiskStateUpToDate ||
		s == drbd.DiskStateConsistent ||
		s == drbd.DiskStateOutdated
}

// emitReconcileTrigger sends a GenericEvent for the affected
// Resource onto the observer-trigger channel so the
// ResourceReconciler wakes on kernel-state lifecycle changes that
// produce no apiserver Spec write (Phase 11.7).
//
// Lifecycle-only filter: the emit fires when the computed
// lifecycle signature differs from the cached one. Pure
// out-of-sync byte-delta updates do NOT change the signature, so
// statistics ticks (~1Hz per peer) don't wake the reconciler.
// Without this filter, every peer-device statistics frame would
// defeat the primary-watch predicate's noise filter — the trigger
// channel would re-add the very Reconcile noise the predicate
// just removed.
//
// Non-blocking: a wake-up the full channel has no room for waits in
// the overflow set (queueOverflow) rather than back-pressuring the
// events2 loop. Nothing periodic would make up for one dropped here:
// the resync re-stamps Status but wakes no reconcile, and a converged
// replica asks for no further pass.
//
// The emitted object carries only `Name` — the ResourceReconciler's
// SetupWithManager registers the channel as a raw source whose
// handler enqueues the named Resource for reconciliation, no
// per-event field inspection required.
func (o *ObserverRunnable) emitReconcileTrigger(ctx context.Context, ev *observation) {
	if o.ReconcileTrigger == nil || ev == nil || ev.ResourceName == "" {
		return
	}

	want := o.lifecycleSnapshotLocked(ev.ResourceName)

	o.lifecycleMu.Lock()
	if o.lifecycleCache == nil {
		o.lifecycleCache = map[string]lifecycleSignature{}
	}

	cur, hadPrior := o.lifecycleCache[ev.ResourceName]

	if hadPrior && lifecycleSignaturesEqual(cur, want) {
		// No lifecycle change — pure statistics-tick (out-of-sync
		// delta, idempotent re-fire). Drop the trigger; the
		// primary-watch predicate's job is to keep noise off the
		// reconcile queue and we must not undo it.
		o.lifecycleMu.Unlock()

		return
	}

	o.lifecycleCache[ev.ResourceName] = want
	o.lifecycleMu.Unlock()

	o.sendReconcileTrigger(ctx, ev.ResourceName)
}

// sendReconcileTrigger enqueues the replica of rdName on the reconcile
// trigger without waiting.
func (o *ObserverRunnable) sendReconcileTrigger(ctx context.Context, rdName string) {
	if o.ReconcileTrigger == nil {
		return
	}

	name, err := replicaCRName(ctx, o.Client, rdName, o.NodeName)
	if err != nil {
		// The definition or node read failed (a missing object is no
		// error). The signature is already cached, so an identical
		// next frame would be taken for one already delivered: forget
		// it, and the next frame wakes the replica.
		o.lifecycleMu.Lock()
		delete(o.lifecycleCache, rdName)
		o.lifecycleMu.Unlock()

		log.FromContext(ctx).Error(err, "name the local replica to wake", "resource", rdName)

		return
	}

	select {
	case o.ReconcileTrigger <- wakeUp(name):
	default:
		// Channel full. No periodic pass of the replica makes up for a
		// wake-up dropped here, so it waits for room without holding
		// up the events2 reader.
		o.queueOverflow(ctx, name)
	}
}

// wakeUp is the trigger event for the local replica name.
func wakeUp(name string) event.GenericEvent {
	return event.GenericEvent{
		Object: &blockstoriov1alpha1.Resource{
			ObjectMeta: metav1.ObjectMeta{Name: name},
		},
	}
}

// queueOverflow keeps a wake-up the trigger channel had no room for.
// A replica waits in the overflow set at most once, however many
// wake-ups it gets meanwhile, besides the one wake-up being handed
// over, and one goroutine hands the set over: in
// a reconnect storm of hundreds of resources a goroutine per dropped
// wake-up piled up without bound, most of them for the same replicas.
func (o *ObserverRunnable) queueOverflow(ctx context.Context, name string) {
	o.overflowMu.Lock()
	defer o.overflowMu.Unlock()

	if o.overflow == nil {
		o.overflow = map[string]struct{}{}
	}

	o.overflow[name] = struct{}{}

	if o.overflowSending {
		return
	}

	o.overflowSending = true

	go o.sendOverflow(ctx)
}

// sendOverflow hands the overflow set to the trigger channel, waiting
// for room, until the set is empty or ctx ends.
func (o *ObserverRunnable) sendOverflow(ctx context.Context) {
	for {
		o.overflowMu.Lock()

		name, ok := anyKey(o.overflow)
		if !ok {
			o.overflowSending = false
			o.overflowMu.Unlock()

			return
		}

		delete(o.overflow, name)
		o.overflowMu.Unlock()

		select {
		case o.ReconcileTrigger <- wakeUp(name):
		case <-ctx.Done():
			o.overflowMu.Lock()
			o.overflowSending = false
			o.overflowMu.Unlock()

			return
		}
	}
}

// anyKey returns some key of set, and false when it is empty.
func anyKey(set map[string]struct{}) (string, bool) {
	for key := range set {
		return key, true
	}

	return "", false
}

// lifecycleSnapshotLocked builds the current lifecycle signature for
// resource `name` from the merged caches. Reads the resource /
// volume / connection caches under their respective mutexes — does
// NOT hold lifecycleMu (caller takes that after the snapshot so the
// signature compare + cache write are atomic w.r.t. concurrent
// emit calls).
//
// Out-of-sync byte counts are deliberately NOT folded into the
// signature: peer-device statistics frames re-fire at ~1Hz and
// would trigger a wake-up every second on a steady-state sync,
// defeating the primary-watch predicate's noise filter.
func (o *ObserverRunnable) lifecycleSnapshotLocked(name string) lifecycleSignature {
	sig := lifecycleSignature{
		PerVolume:     map[int32]volumeLifecycle{},
		PerConnection: map[string]connectionLifecycle{},
	}

	o.resMu.Lock()
	if r, ok := o.resCache[name]; ok {
		sig.Role = r.Role
		sig.DrbdState = r.DrbdState
		sig.Suspended = r.Suspended
	}
	o.resMu.Unlock()

	o.volMu.Lock()
	if cache, ok := o.volCache[name]; ok {
		for volNum := range cache {
			v := cache[volNum]
			sig.PerVolume[volNum] = volumeLifecycle{
				DiskState: v.DiskState,
				Quorum:    v.Quorum,
				HasQuorum: v.HasQuorum,
			}
		}
	}
	o.volMu.Unlock()

	o.connMu.Lock()
	if peers, ok := o.connCache[name]; ok {
		for peerName, c := range peers {
			peerDisk := map[int32]string{}
			for _, pv := range c.PeerVolumes {
				peerDisk[pv.VolumeNumber] = pv.PeerDiskState
			}

			sig.PerConnection[peerName] = connectionLifecycle{
				Connected:        c.Connected,
				Message:          c.Message,
				ReplicationState: c.ReplicationState,
				PeerRole:         c.PeerRole,
				PeerDisk:         peerDisk,
			}
		}
	}
	o.connMu.Unlock()

	return sig
}

// lifecycleSignaturesEqual returns true when two signatures
// describe the same kernel-state lifecycle. Used by
// emitReconcileTrigger to suppress statistics-tick wake-ups: only
// fields tracked by the signature shape participate, so an
// out-of-sync byte delta does not flip the comparison.
func lifecycleSignaturesEqual(left, right lifecycleSignature) bool {
	if left.Role != right.Role ||
		left.DrbdState != right.DrbdState ||
		left.Suspended != right.Suspended {
		return false
	}

	if !volumeLifecycleMapsEqual(left.PerVolume, right.PerVolume) {
		return false
	}

	return connectionLifecycleMapsEqual(left.PerConnection, right.PerConnection)
}

// volumeLifecycleMapsEqual returns true when two per-volume
// lifecycle maps describe the same volumes with identical
// DiskState / Quorum view. Extracted from
// lifecycleSignaturesEqual so the parent stays under the gocyclo
// budget.
func volumeLifecycleMapsEqual(left, right map[int32]volumeLifecycle) bool {
	if len(left) != len(right) {
		return false
	}

	for key, leftVol := range left {
		rightVol, ok := right[key]
		if !ok {
			return false
		}

		if leftVol.DiskState != rightVol.DiskState ||
			leftVol.Quorum != rightVol.Quorum ||
			leftVol.HasQuorum != rightVol.HasQuorum {
			return false
		}
	}

	return true
}

// connectionLifecycleMapsEqual returns true when two per-peer
// lifecycle maps describe the same peers with identical connection
// / replication / per-volume peer-disk view. Extracted from
// lifecycleSignaturesEqual so the parent stays under the gocyclo
// budget.
func connectionLifecycleMapsEqual(left, right map[string]connectionLifecycle) bool {
	if len(left) != len(right) {
		return false
	}

	for key, leftConn := range left {
		rightConn, ok := right[key]
		if !ok {
			return false
		}

		if leftConn.Connected != rightConn.Connected ||
			leftConn.Message != rightConn.Message ||
			leftConn.ReplicationState != rightConn.ReplicationState ||
			leftConn.PeerRole != rightConn.PeerRole {
			return false
		}

		if !stringMapsEqual(leftConn.PeerDisk, rightConn.PeerDisk) {
			return false
		}
	}

	return true
}

// stringMapsEqual returns true when two int32→string maps describe
// the same key/value set. Helper for lifecycleSignaturesEqual's
// per-connection PeerDisk compare.
func stringMapsEqual(left, right map[int32]string) bool {
	if len(left) != len(right) {
		return false
	}

	for k, v := range left {
		rv, ok := right[k]
		if !ok || rv != v {
			return false
		}
	}

	return true
}

// mergeVolumes folds the per-volume cache so SSA writes carry the
// full per-volume picture. Without this, two separate event kinds
// (`device` for DiskState/CurrentGI, `peer-device` for OutOfSyncKib)
// would each strip the other's field claims when SSA-applying the
// same listMap key — leaving Status.Volumes[i] alternating between
// "has disk-state, no sync" and "has sync, no disk-state".
//
// When the incoming observation changes nothing on the cached
// volumes, mergeVolumes leaves ev.Volumes empty, so backfillCurrentGI
// does not run get-gi for a statistics frame. writeStatus still sends
// every cached volume (completeFromCache): leaving them out of the
// apply would delete them.
func (o *ObserverRunnable) mergeVolumes(ev *observation) {
	if ev.ResourceName == "" {
		return
	}

	o.volMu.Lock()
	defer o.volMu.Unlock()

	if o.volCache == nil {
		o.volCache = map[string]map[int32]volumeObservation{}
	}

	cache, ok := o.volCache[ev.ResourceName]
	if !ok {
		cache = map[int32]volumeObservation{}
		o.volCache[ev.ResourceName] = cache
	}

	changed := false

	for _, conn := range ev.Connections {
		if conn.Removed && forgetPeerOutOfSync(cache, conn.PeerNodeName) {
			changed = true
		}
	}

	for i := range ev.Volumes {
		incoming := &ev.Volumes[i]
		if incoming.Removed {
			o.volumePruneVersion++
			// `destroy device` — evict the volume so the snapshot
			// stops carrying it. Only counts as a change when the
			// entry was actually present (a destroy for an already-
			// unknown volume is a no-op and must not spin a write).
			if _, ok := cache[incoming.VolumeNumber]; ok {
				delete(cache, incoming.VolumeNumber)

				changed = true
			}

			continue
		}

		if mergeVolumeInto(cache, incoming) {
			changed = true
		}
	}

	if !changed {
		ev.Volumes = nil

		return
	}

	snapshot := make([]volumeObservation, 0, len(cache))
	for volNum := range cache {
		snapshot = append(snapshot, cache[volNum])
	}

	ev.Volumes = snapshot
}

// pruneVolumeCacheToDesired converges the per-resource volume cache to
// the RD's current volume set, evicting any cached volume the RD no
// longer declares. This is the destroy-event-independent counterpart
// to the `destroy device` eviction path in mergeVolumes (Bug 399).
//
// Why it's needed: a DISKFUL replica's removed volume is torn down in
// the kernel and drbd-9 emits a `destroy device` frame that mergeVolumes
// uses to evict the cache entry. A DISKLESS / tiebreaker replica has no
// backing disk to tear down, so the kernel does NOT emit a matching
// `destroy device` for it — its `vN:Diskless` device frame simply stops
// arriving. Without a destroy signal the append-only cache keeps the
// stale entry forever and the observer re-emits a phantom
// Status.Volumes[n] on every resync tick: a permanent Status flap that
// oscillates as the controller/satellite purge races the observer's
// re-emit.
//
// The reconciler stamps the live RD volume set onto the Resource CRD's
// `blockstor.org/volume-numbers` annotation on every successful apply
// pass, so it is the authoritative desired set for both diskful and
// diskless replicas. Prune the cache against it: drop every cached
// volume whose number is absent from the annotation.
//
// Safety:
//   - Absent / empty / unparseable annotation → no-op. We only prune
//     when we positively know the desired set; an unknown set must
//     never blank a replica's volumes (early convergence before the
//     first stamp, a corrupted annotation byte, etc.).
//   - vd-c late-add (Bug 384) is safe: the annotation reflects the RD,
//     so a freshly-added volume is already IN the desired set and is
//     never pruned. We only remove volumes the RD has dropped.
//   - Idempotent: rebuilds ev.Volumes only when an entry was actually
//     evicted. A converged replica (cache == desired) is left untouched
//     so the SSA apply for this tick carries whatever mergeVolumes
//     already decided — no apiserver thrash.
func (o *ObserverRunnable) pruneVolumeCacheToDesired(ev *observation, res *blockstoriov1alpha1.Resource) {
	if ev == nil || ev.ResourceName == "" || res == nil {
		return
	}

	nums := parseVolumeNumbers(res.Annotations[blockstoriov1alpha1.ResourceAnnotationVolumeNumbers])
	if len(nums) == 0 {
		// Desired set unknown — never prune on an absent/empty/
		// unparseable annotation. Blanking a replica's volumes on a
		// missing record would be far worse than a stale entry.
		return
	}

	desired := make(map[int32]bool, len(nums))
	for _, n := range nums {
		desired[n] = true
	}

	o.volMu.Lock()
	defer o.volMu.Unlock()

	cache, ok := o.volCache[ev.ResourceName]
	if !ok {
		return
	}

	changed := false

	for volNum := range cache {
		if !desired[volNum] {
			o.volumePruneVersion++

			delete(cache, volNum)

			changed = true
		}
	}

	if !changed {
		return
	}

	// An entry was evicted — rebuild the snapshot from the pruned cache
	// so this tick's SSA apply carries the converged set. Overrides any
	// nil ev.Volumes mergeVolumes left when the kernel frame itself was
	// idempotent: the prune is the change that must reach the apiserver.
	snapshot := make([]volumeObservation, 0, len(cache))
	for volNum := range cache {
		snapshot = append(snapshot, cache[volNum])
	}

	ev.Volumes = snapshot
}

// mergePeerVolumesInto folds the latest peer-device frame's
// per-volume `peer-disk:<state>` view into the cached per-peer
// slice. Returns the merged slice sorted by VolumeNumber so SSA
// applies are deterministic (test stability + idempotent re-emit
// during resync).
//
// Per-volume merge: an incoming PeerDiskState or ReplicationState
// of "" leaves that cached value alone (frame didn't carry the
// token). A non-empty value updates the cached entry for that
// VolumeNumber, adding a new entry if this is the first frame for
// that volume. An entry carrying neither token is not a peer-device
// state and is skipped.
//
// Done is replaced on every entry that is merged, absent included.
// events2 runs with --full, so every peer-device frame carries the
// whole state, and drbdsetup prints `done` on it exactly while a
// resync with that peer runs: a frame without it means the resync
// is over. LINSTOR's DrbdVolume.update clears its done percentage on
// any frame without one the same way.
func mergePeerVolumesInto(cached, incoming []peerVolumeObservation) []peerVolumeObservation {
	byVol := map[int32]peerVolumeObservation{}
	for _, peerVol := range cached {
		byVol[peerVol.VolumeNumber] = peerVol
	}

	for _, peerVol := range incoming {
		if peerVol.PeerDiskState == "" && peerVol.ReplicationState == "" {
			continue
		}

		entry := byVol[peerVol.VolumeNumber]
		entry.VolumeNumber = peerVol.VolumeNumber

		if peerVol.PeerDiskState != "" {
			entry.PeerDiskState = peerVol.PeerDiskState
		}

		if peerVol.ReplicationState != "" {
			entry.ReplicationState = peerVol.ReplicationState
		}

		entry.Done = peerVol.Done
		byVol[peerVol.VolumeNumber] = entry
	}

	if len(byVol) == 0 {
		return nil
	}

	out := make([]peerVolumeObservation, 0, len(byVol))
	for _, peerVol := range byVol {
		out = append(out, peerVol)
	}

	sort.Slice(out, func(i, j int) bool { return out[i].VolumeNumber < out[j].VolumeNumber })

	return out
}

// largestOutOfSync is the out-of-sync count a volume publishes: the
// one of the peer it is furthest behind.
func largestOutOfSync(peers map[string]int64) int64 {
	var largest int64

	for _, kib := range peers {
		largest = max(largest, kib)
	}

	return largest
}

// forgetPeerOutOfSync drops a removed peer's out-of-sync count from
// every cached volume, so a peer that is gone no longer holds the
// volume's count up. Returns true if a published count changed.
func forgetPeerOutOfSync(cache map[int32]volumeObservation, peer string) bool {
	changed := false

	for num := range cache {
		vol := cache[num]
		if _, ok := vol.PeerOutOfSync[peer]; !ok {
			continue
		}

		peers := maps.Clone(vol.PeerOutOfSync)
		delete(peers, peer)
		vol.PeerOutOfSync = peers

		if oos := largestOutOfSync(peers); oos != vol.OutOfSyncKib {
			vol.OutOfSyncKib = oos
			changed = true
		}

		cache[num] = vol
	}

	return changed
}

// mergeOutOfSyncInto records the out-of-sync count of a frame that
// carried one, against its peer when the frame names it, and reports
// whether the count the volume publishes changed.
func mergeOutOfSyncInto(merged, incoming *volumeObservation) bool {
	oos := incoming.OutOfSyncKib

	if incoming.SyncPeer != "" {
		if last, ok := merged.PeerOutOfSync[incoming.SyncPeer]; !ok || last != oos {
			peers := maps.Clone(merged.PeerOutOfSync)
			if peers == nil {
				peers = map[string]int64{}
			}

			peers[incoming.SyncPeer] = oos
			merged.PeerOutOfSync = peers
		}

		oos = largestOutOfSync(merged.PeerOutOfSync)
	}

	if merged.HasSync && merged.OutOfSyncKib == oos {
		return false
	}

	merged.OutOfSyncKib = oos
	merged.HasSync = true

	return true
}

// mergeDiskStateInto takes the disk state incoming reports, unless it
// is only a guess (DiskStateIfUnknown) and a frame already reported
// one, and reports whether the merged state changed.
func mergeDiskStateInto(merged, incoming *volumeObservation) bool {
	if incoming.DiskState == "" || (incoming.DiskStateIfUnknown && merged.DiskState != "") {
		return false
	}

	if merged.DiskState == incoming.DiskState && merged.diskStateNeedsRefresh == incoming.diskStateNeedsRefresh {
		return false
	}

	merged.DiskState = incoming.DiskState
	merged.diskStateNeedsRefresh = incoming.diskStateNeedsRefresh

	return true
}

// mergeVolumeInto folds `incoming` into `cache` for its volume key.
// Returns true if any field actually changed — the caller uses that
// to decide whether to emit a fresh Status snapshot.
func mergeVolumeInto(cache map[int32]volumeObservation, incoming *volumeObservation) bool {
	merged := cache[incoming.VolumeNumber]
	merged.VolumeNumber = incoming.VolumeNumber

	changed := mergeDiskStateInto(&merged, incoming)

	// The GI read from disk belongs to the data the volume held then.
	// A volume that stops holding data, or now sits on another backing
	// device, must not publish it again: a new replica could skip a
	// sync it needed on the strength of it (isDay0SeededVolume).
	if !isDataBearingDiskState(drbd.DiskState(merged.DiskState)) ||
		(incoming.BackingDev != "" && merged.BackingDev != incoming.BackingDev) {
		merged.ProbedGI = ""
	}

	if incoming.CurrentUUID != "" && merged.CurrentUUID != incoming.CurrentUUID {
		merged.CurrentUUID = incoming.CurrentUUID
		changed = true
	}

	if incoming.HasSync && mergeOutOfSyncInto(&merged, incoming) {
		changed = true
	}

	// Quorum updates only when this frame actually carried the
	// field (HasQuorum). Without the gate, a peer-device frame
	// (which never carries quorum) would race the cached value to
	// false and SSA would flip Status.Volumes[i].Quorum on every
	// statistics tick.
	if incoming.HasQuorum && (!merged.HasQuorum || merged.Quorum != incoming.Quorum) {
		merged.Quorum = incoming.Quorum
		merged.HasQuorum = true
		changed = true
	}

	if mergeDeviceSizeInto(&merged, incoming) {
		changed = true
	}

	mergeHelperFieldsInto(&merged, incoming)

	cache[incoming.VolumeNumber] = merged

	return changed
}

// mergeHelperFieldsInto carries the fields the cache keeps for its own
// readers rather than for Status, so they never mark the volume changed.
func mergeHelperFieldsInto(merged, incoming *volumeObservation) {
	// BackingDev is carried in the cache (so the snapshot the backfill
	// reads has the lower-disk path) but never marks the volume
	// `changed` on its own — it is an internal helper field, not a
	// Status field, so a backing_dev-only frame must not trigger a
	// Status SSA write.
	if incoming.BackingDev != "" {
		merged.BackingDev = incoming.BackingDev
	}

	// Open, like BackingDev, is cached for the workarounds' hints only
	// and never marks the volume changed.
	if incoming.Open != "" {
		merged.Open = incoming.Open
	}

	if incoming.Minor != "" {
		merged.Minor = incoming.Minor
	}
}

// mergeDeviceSizeInto takes the device size a frame carried; a frame
// without one leaves the cached size alone.
func mergeDeviceSizeInto(merged, incoming *volumeObservation) bool {
	if incoming.DeviceSizeKib <= 0 || merged.DeviceSizeKib == incoming.DeviceSizeKib {
		return false
	}

	merged.DeviceSizeKib = incoming.DeviceSizeKib

	return true
}

// mergeConnections updates the per-resource peer-state cache from
// the latest event and replaces ev.Connections with the full
// snapshot the SSA apply must emit. Volume / role events still pass
// through their existing paths — only connection state needs
// aggregation because every peer is a separate listMap key under
// the same FieldOwner.
func (o *ObserverRunnable) mergeConnections(ev *observation) {
	if ev.ResourceName == "" {
		return
	}

	o.connMu.Lock()
	defer o.connMu.Unlock()

	if o.connCache == nil {
		o.connCache = map[string]map[string]connectionObservation{}
	}

	peers, ok := o.connCache[ev.ResourceName]
	if !ok {
		peers = map[string]connectionObservation{}
		o.connCache[ev.ResourceName] = peers
	}

	// Field-wise merge so the two event-kinds (connection-kind sets
	// Connected/Message; peer-device-kind sets ReplicationState +
	// PeerVolumes) don't clobber each other's contributions.
	// `Removed` (from `destroy connection`) drops the peer entirely
	// so a deleted replica stops appearing in view/resources — and
	// also removes its per-volume `peer-disk` view, so the partition
	// e2e tests don't see a stale PeerDiskState lingering on a peer
	// that has been del-peer'd.
	for i := range ev.Connections {
		mergeConnectionInto(peers, &ev.Connections[i])
	}

	// Only overwrite the slice when this event actually carried
	// connection data. writeStatus sends every cached peer either way
	// (completeFromCache).
	if len(ev.Connections) == 0 {
		return
	}

	snapshot := make([]connectionObservation, 0, len(peers))
	for _, c := range peers {
		snapshot = append(snapshot, c)
	}

	ev.Connections = snapshot
}

// mergeConnectionInto folds connection frame c into peers.
func mergeConnectionInto(peers map[string]connectionObservation, c *connectionObservation) {
	if c.Removed {
		delete(peers, c.PeerNodeName)

		return
	}

	merged, known := peers[c.PeerNodeName]
	if !known && c.Message == "" && c.ReplicationState == "" && len(c.PeerVolumes) == 0 {
		// A role alone does not make a peer: the frame that
		// creates the connection carries its state.
		return
	}

	merged.PeerNodeName = c.PeerNodeName

	if c.Message != "" {
		merged.Connected = c.Connected
		merged.Message = c.Message
	}

	merged.PeerRole = mergePeerRole(merged.PeerRole, c)

	if c.ReplicationState != "" {
		merged.ReplicationState = c.ReplicationState
	}

	// PeerDRBDNodeID arrives on both connection-kind and
	// peer-device-kind frames. nil means "frame didn't carry
	// the field" — preserve the cached value so a partial
	// peer-device frame after a connection event doesn't
	// blank the id.
	if c.PeerDRBDNodeID != nil {
		merged.PeerDRBDNodeID = c.PeerDRBDNodeID
	}

	// PeerVolumes merges per-volume so a peer-device frame
	// covering volume 0 doesn't blank the cached peer-disk
	// view of volume 1 on the same peer. Stitch by
	// VolumeNumber into a per-peer map and re-emit a sorted
	// slice deterministically (test predictability).
	if len(c.PeerVolumes) > 0 {
		merged.PeerVolumes = mergePeerVolumesInto(merged.PeerVolumes, c.PeerVolumes)
	}

	peers[c.PeerNodeName] = merged
}

// mergePeerRole is the peer role cached after frame c: the role c
// carries, none once c reports the peer out of reach without one, else
// the cached one.
func mergePeerRole(cached string, c *connectionObservation) string {
	switch {
	case c.PeerRole != "":
		return c.PeerRole
	case c.Message != "" && !c.Connected:
		return ""
	default:
		return cached
	}
}

// completeFromCache replaces ev's state with everything the observer
// holds for the resource at the moment of the write. Every status apply
// goes out under one field manager, and server-side apply removes any
// field that manager set before and leaves out now: an apply carrying
// only the frame's own part (a connection, a role, or no volume at all
// when a statistics frame changed nothing on it) deleted the disk
// state, GI and quorum of a healthy replica, or its connections, until
// the next resync put them back. Reading the caches here rather than
// trusting ev also keeps a resync pass that took its snapshot before a
// newer frame from writing the older state over it.
//
// ev keeps only what the caches cannot know: a current-UUID the
// caller just read from disk. A resource the caches do not hold at all
// (a direct call) is written from ev as it is.
func (o *ObserverRunnable) completeFromCache(ev *observation) {
	view, known := o.cachedView(ev.ResourceName)
	if !known {
		return
	}

	read := make(map[int32]string, len(ev.Volumes))
	for i := range ev.Volumes {
		vol := &ev.Volumes[i]
		if vol.CurrentUUID != "" {
			read[vol.VolumeNumber] = vol.CurrentUUID
		}
	}

	for i := range view.Volumes {
		vol := &view.Volumes[i]
		if vol.CurrentUUID != "" {
			continue
		}

		if gi, ok := read[vol.VolumeNumber]; ok {
			vol.CurrentUUID = gi
		} else if isDataBearingDiskState(drbd.DiskState(vol.DiskState)) {
			vol.CurrentUUID = vol.ProbedGI
		}
	}

	ev.Volumes = view.Volumes
	ev.Connections = view.Connections
	ev.InUse = view.InUse
	ev.DrbdState = view.DrbdState
	ev.Role = view.Role
	ev.Suspended = view.Suspended
	ev.PromotionScore = view.PromotionScore
	ev.MayPromote = view.MayPromote
}

// cachedView is snapshotFor in a stable order, plus whether any cache
// holds the resource. The order matters: the apiserver keeps a list in
// the order it is sent, so the same state in a new map order would be
// a real write.
func (o *ObserverRunnable) cachedView(name string) (observation, bool) {
	view := o.snapshotFor(name)

	o.volMu.Lock()
	_, haveVolumes := o.volCache[name]
	o.volMu.Unlock()

	o.connMu.Lock()
	_, haveConnections := o.connCache[name]
	o.connMu.Unlock()

	o.resMu.Lock()
	_, haveResource := o.resCache[name]
	o.resMu.Unlock()

	sort.Slice(view.Volumes, func(i, j int) bool { return view.Volumes[i].VolumeNumber < view.Volumes[j].VolumeNumber })
	sort.Slice(view.Connections, func(i, j int) bool {
		return view.Connections[i].PeerNodeName < view.Connections[j].PeerNodeName
	})

	return view, haveVolumes || haveConnections || haveResource
}

// writeStatus applies the observation onto the matching Resource
// CRD's Status subresource via SSA. Replaces the retired
// controller-side `pkg/satellitecontroller.applyObserved` body:
// same field owner, same `+listType=map +listMapKey=volumeNumber`
// merge semantics for per-volume DiskState / CurrentGI.
//
// `NotFound` on the Get is normal during convergence — the
// satellite may observe state for a resource the controller
// hasn't yet created. Surface it so handleObservation drops
// the event without noise.
func (o *ObserverRunnable) writeStatus(ctx context.Context, ev *observation) error {
	if ev.ResourceName == "" {
		return nil
	}

	name, err := replicaCRName(ctx, o.Client, ev.ResourceName, o.NodeName)
	if err != nil {
		return err
	}

	// Best-effort lookup for `Spec.StoragePool` so the observer's
	// per-volume Status entries carry the pool name on every tick
	// (Bug 75). NotFound / lookup error → leave the pool empty; the
	// SSA apply payload's `omitempty` keeps the observer from racing
	// the satellite-stamp owner on the same listMap entry. The
	// satellite-stamp path remains the primary writer.
	var storagePool string

	var lookup blockstoriov1alpha1.Resource

	lookupErr := o.Client.Get(ctx, client.ObjectKey{Name: name}, &lookup)
	if lookupErr == nil {
		storagePool = lookup.Spec.StoragePool

		// Bug 399 (diskless/tiebreaker facet): converge the cached
		// volume set to the RD's current volume set, evicting any
		// volume that no longer exists. The diskful path is fixed by
		// the `destroy device` eviction, but a DISKLESS replica has no
		// local backing disk to tear down — drbd-9 does not emit a
		// `destroy device` frame for it the way it does for the
		// diskful peers, so the cached `vN:Diskless` entry is never
		// evicted by the event path and the observer re-emits a
		// phantom Status.Volumes[n] on every tick (a permanent flap).
		// The reconciler stamps the authoritative live volume set on
		// `blockstor.org/volume-numbers`; prune the cache against it so
		// the diskless replica's Status.Volumes converges to exactly
		// the surviving set without waiting for a destroy event that
		// never comes. Idempotent: rebuilds ev.Volumes only when the
		// prune actually evicted an entry, so a converged replica does
		// not thrash the apiserver.
		o.pruneVolumeCacheToDesired(ev, &lookup)

		if ev.probeMissingDiskState {
			o.refreshMissingDiskStates(ctx, ev.ResourceName, &lookup)
		}
	}

	o.completeFromCache(ev)

	// No prior Get on the apply payload itself: SSA Patch is the
	// existence check. The cached client's local cache trails the
	// apiserver during the first seconds of a fresh Resource's
	// life; a Get round-trip through the cache returned NotFound,
	// the satellite silenced it, and the apply for the UpToDate
	// device-kind frame never reached the apiserver — leaving
	// Status.Volumes[i].diskState blank for the rest of the
	// lifetime. SSA Patch on a not-yet-existing Resource returns
	// NotFound which we silence the same way the Get used to.
	apply := &blockstoriov1alpha1.Resource{
		TypeMeta:   metav1.TypeMeta{Kind: resourceKind, APIVersion: blockstoriov1alpha1.GroupVersion.String()},
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: blockstoriov1alpha1.ResourceStatus{
			InUse:          ev.InUse,
			DrbdState:      ev.DrbdState,
			Role:           ev.Role,
			Suspended:      normalizeSuspended(ev.Suspended),
			PromotionScore: ev.PromotionScore,
			MayPromote:     ev.MayPromote,
			Volumes:        buildObserverVolumeStatus(ev, storagePool),
			Connections:    buildObserverConnectionStatus(ev),

			SatelliteIncarnation: o.Incarnation,
		},
	}

	// The resync re-sends every replica every 5 s. On a node with about
	// a hundred replicas that is a write pass of round trips, each also
	// a burst of CPU on a satellite held to a fraction of a core, and
	// the frames carrying a running resync's progress queued behind it:
	// `SyncTarget(x%)` trailed the kernel by several seconds. The
	// client itself has no rate limit (ctrl.GetConfig leaves it to the
	// apiserver's priority and fairness). Skip what the apiserver
	// provably holds already; any other writer's change bumps the
	// version and brings the apply back, so a clobbered field is still
	// restored on the next pass.
	if lookupErr == nil && o.alreadyApplied(ev.ResourceName, &lookup, &apply.Status) {
		return nil
	}

	sent := apply.Status.DeepCopy()

	// No ForceOwnership: observer only owns the runtime-state
	// subfields (diskState / currentGi / connections / inUse /
	// drbdState / outOfSyncKib / replicationState). The
	// reconciler-stamp owns devicePath under the same listMap key
	// volumes[volumeNumber=0]; ForceOwnership on either side would
	// kick the other's subfield claims off the listMap entry.
	// SSA's per-field merge already covers what we need.
	err = o.Client.Status().Patch(ctx, apply,
		client.Apply, //nolint:staticcheck // SA1019: applyconfiguration-gen output not yet available
		client.FieldOwner(k8s.SatelliteFieldOwner))
	if err != nil {
		o.forgetApplied(ev.ResourceName)

		return errors.Wrapf(err, "ssa apply Resource.Status %s", name)
	}

	o.rememberApplied(ev.ResourceName, apply, sent)

	return nil
}

// alreadyApplied reports whether status is what this observer last
// applied to the replica and the replica has not been written since.
func (o *ObserverRunnable) alreadyApplied(name string, current *blockstoriov1alpha1.Resource, status *blockstoriov1alpha1.ResourceStatus) bool {
	o.appliedMu.Lock()
	defer o.appliedMu.Unlock()

	last, ok := o.applied[name]
	if !ok || last.uid != current.UID || last.resourceVersion != current.ResourceVersion {
		return false
	}

	if equality.Semantic.DeepEqual(&last.status, status) {
		return true
	}

	if time.Since(last.at) >= outOfSyncRefresh {
		return false
	}

	return equality.Semantic.DeepEqual(&last.status, withAppliedOutOfSync(status, &last.status))
}

// withAppliedOutOfSync returns a copy of status in which each UpToDate
// volume of a replica that resyncs with no peer carries the
// out-of-sync count last applied, when that count and the new one are
// both non-zero. If the copy equals the applied status, the only
// change is the size of such a count, which can wait.
func withAppliedOutOfSync(status, applied *blockstoriov1alpha1.ResourceStatus) *blockstoriov1alpha1.ResourceStatus {
	out := status.DeepCopy()

	if resyncRunning(status) {
		return out
	}

	for i := range out.Volumes {
		vol := &out.Volumes[i]
		if vol.DiskState != drbdDiskStateUpToDate || vol.OutOfSyncKib == 0 {
			continue
		}

		for j := range applied.Volumes {
			prev := &applied.Volumes[j]
			if prev.VolumeNumber == vol.VolumeNumber && prev.OutOfSyncKib != 0 {
				vol.OutOfSyncKib = prev.OutOfSyncKib
			}
		}
	}

	return out
}

// resyncRunning reports whether the replica is the source or the
// target of a resync with any peer: the states in which the REST view
// renders the out-of-sync count as progress.
func resyncRunning(status *blockstoriov1alpha1.ResourceStatus) bool {
	for i := range status.Connections {
		switch status.Connections[i].ReplicationState {
		case drbdReplStateSyncSource, drbdReplStateSyncTarget:
			return true
		}
	}

	return false
}

// rememberApplied records what was sent and the version the apiserver
// answered with; the apply decodes the response into written.
func (o *ObserverRunnable) rememberApplied(name string, written *blockstoriov1alpha1.Resource, sent *blockstoriov1alpha1.ResourceStatus) {
	o.appliedMu.Lock()
	defer o.appliedMu.Unlock()

	if o.applied == nil {
		o.applied = map[string]appliedStatus{}
	}

	o.applied[name] = appliedStatus{
		uid: written.UID, resourceVersion: written.ResourceVersion, status: *sent, at: time.Now(),
	}
}

func (o *ObserverRunnable) forgetApplied(name string) {
	o.appliedMu.Lock()
	defer o.appliedMu.Unlock()

	delete(o.applied, name)
}

// skipDiskPropKey is the LINSTOR-compatible property path
// upstream's DrbdAdm.adjust consults. Matches
// `ApiConsts.NAMESPC_DRBD_OPTIONS + "/" + ApiConsts.KEY_DRBD_SKIP_DISK`
// from upstream's StateSequenceDetector (which auto-stamps the
// prop on the same Failed→Diskless transition path we trigger off
// here). The value is upstream's `ApiConsts.VAL_TRUE = "True"` —
// match the literal so a same-cluster heterogeneous upgrade
// (some controllers still on upstream) reads consistent state.
const skipDiskPropKey = "DrbdOptions/SkipDisk"

// skipDiskPropValue is the literal upstream uses for the SkipDisk
// flag. Case-sensitive on write; upstream reads it
// case-insensitively (`VAL_TRUE.equalsIgnoreCase`) so the
// satellite's reconciler matches either spelling, but on write we
// pin the canonical form.
const skipDiskPropValue = "True"

// observerSkipDiskFieldOwner is the distinct SSA field-manager
// the observer uses for SkipDisk prop writes. Distinct from
// SatelliteFieldOwner (which owns Status fields) so a SkipDisk
// claim never collides with the reconciler's other Spec.Props
// writes — the reconciler is a different field-owner and SSA's
// per-key merge on the map keeps both alive. Operator clearing the
// prop via `r sp <n> <r> DrbdOptions/SkipDisk` (no value) is
// expected to use the controller's FieldOwner; without a distinct
// observer owner the apiserver would either reject the clear (key
// owned elsewhere) or silently re-apply on the next observer tick.
const observerSkipDiskFieldOwner = "blockstor-satellite-skipdisk"

// observerKernelLoadedFieldOwner is the distinct SSA field-manager
// the observer uses to stamp `Status.Conditions[type=KernelLoaded]`
// off the events2 stream. Distinct from metadataCreatedFieldOwner
// and filesystemFormattedFieldOwner so the apiserver's listMap
// merge on `type` keeps each Condition writer's claim isolated —
// re-applying KernelLoaded never blanks the MetadataCreated /
// FilesystemFormatted entries authored by their respective
// stampers. Phase 11.3 Stage 3.
const observerKernelLoadedFieldOwner = "blockstor-satellite-kernel-loaded"

// kernelLoadedReasonLoaded / kernelLoadedReasonDestroyed are the
// `Reason` values the observer stamps onto the KernelLoaded
// Condition for the True / False states. Named constants because
// the test file mirrors the strings and golangci's goconst would
// otherwise flag the duplicate.
const (
	kernelLoadedReasonLoaded    = "KernelSlotLoaded"
	kernelLoadedReasonDestroyed = "KernelSlotDestroyed"
)

// writeSkipDiskProp SSA-applies `Spec.Props["DrbdOptions/SkipDisk"]
// = "True"` onto the matching Resource CRD. Uses a distinct
// FieldOwner so the prop can be cleared by the operator's
// controller-side prop-management path (which uses
// ControllerFieldOwner) without an observer re-broadcast
// resurrecting the key.
//
// SSA on Spec.Props (a map) merges per-key — the apply object
// carries ONLY the SkipDisk key, so other Spec.Props entries
// owned by the controller-side reconciler stay untouched. The
// apiserver's NotFound on a not-yet-created Resource is surfaced
// to the caller; handleObservation silences it the same way
// writeStatus does.
func (o *ObserverRunnable) writeSkipDiskProp(ctx context.Context, resourceName string) error {
	if resourceName == "" {
		return nil
	}

	name, err := replicaCRName(ctx, o.Client, resourceName, o.NodeName)
	if err != nil {
		return err
	}

	// Read the existing Resource so the SSA apply object can carry
	// the immutable required scalars (`resourceDefinitionName`,
	// `nodeName`) without claiming a new value for them — the
	// reconciler upstream of us authored those fields and SSA
	// validation will reject an apply that doesn't include them
	// (kubebuilder marks both `+required`, no `omitempty`).
	// Mirrors the pattern node_label_sync_controller.go uses when
	// SSA-applying Aux props onto Node.Spec.
	//
	// NotFound here is the convergence-pending case — Resource CRD
	// not yet created. Bubble up so handleObservation's
	// IsNotFound branch silences the event.
	var existing blockstoriov1alpha1.Resource

	err = o.Client.Get(ctx, client.ObjectKey{Name: name}, &existing)
	if err != nil {
		return errors.Wrapf(err, "get Resource %s", name)
	}

	// Unstructured (not the typed Resource) so the serialised SSA
	// apply object carries ONLY the SkipDisk key under
	// `spec.props` PLUS the immutable required scalars. Building
	// from the typed struct without omitempty on
	// resourceDefinitionName/nodeName would force claims even when
	// fields are omitted; unstructured gives us per-field shape
	// control.
	apply := &unstructured.Unstructured{}
	apply.SetGroupVersionKind(blockstoriov1alpha1.GroupVersion.WithKind(resourceKind))
	apply.SetName(name)
	apply.Object["spec"] = map[string]any{
		specFieldResourceDefinitionName: existing.Spec.ResourceDefinitionName,
		specFieldNodeName:               existing.Spec.NodeName,
		specFieldProps: map[string]any{
			skipDiskPropKey: skipDiskPropValue,
		},
	}

	// ForceOwnership: the SkipDisk key conflicts with the
	// controller-side FieldOwner ("blockstor-controller") which
	// authored Spec.Props from the dispatcher's resolve pass. The
	// SkipDisk gate is the satellite's auto-action on a kernel
	// disk-failure event — it MUST win against the resolved bag
	// the controller installed seconds before, otherwise the prop
	// flips back on the next dispatcher cycle and the SkipDisk
	// auto-recovery never takes hold. The required scalars stay
	// owned by their original writer because we don't change
	// their value (SSA's "value didn't change" merge leaves
	// ownership untouched).
	err = o.Client.Patch(ctx, apply,
		client.Apply, //nolint:staticcheck // SA1019: applyconfiguration-gen output not yet available
		client.FieldOwner(observerSkipDiskFieldOwner),
		client.ForceOwnership)
	if err != nil {
		return errors.Wrapf(err, "ssa apply Resource.Spec.Props SkipDisk %s", name)
	}

	return nil
}

// stampKernelLoaded SSA-patches the `KernelLoaded` Status Condition
// onto the matching Resource CRD's Status.Conditions list. Mirrors
// the shape of MetadataCreatedStamper / FilesystemFormattedStamper
// but lives inline on the observer because the observer already
// owns the apiserver Status write path for Resources — same
// FieldOwner discipline, separate key (KernelLoaded vs
// MetadataCreated / FilesystemFormatted) keeps each Condition
// writer's claim isolated under SSA's listMap merge on `type`.
//
// `loaded=true` stamps `Status=True / Reason=KernelSlotLoaded`;
// `loaded=false` stamps `Status=False / Reason=KernelSlotDestroyed`
// — same Condition `type`, opposite `status`, so the apiserver
// updates LastTransitionTime only on the genuine flip and leaves a
// repeat True→True (or False→False) at the cached transition
// timestamp. Phase 11.3 Stage 3.
//
// Idempotent — SSA's listMap merging on `type` means a repeat
// patch with the same fields is a no-op at the apiserver level.
// NotFound bubbles up so handleObservation can silence the
// convergence-pending case (Resource CRD not yet created — the
// 5-second resync ticker plus the next events2 frame re-stamp once
// the CRD lands).
func (o *ObserverRunnable) stampKernelLoaded(ctx context.Context, resourceName string, loaded bool) error {
	if resourceName == "" {
		return nil
	}

	name, err := replicaCRName(ctx, o.Client, resourceName, o.NodeName)
	if err != nil {
		return err
	}

	status := metav1.ConditionFalse
	reason := kernelLoadedReasonDestroyed
	message := "events2 destroy resource frame observed"

	if loaded {
		status = metav1.ConditionTrue
		reason = kernelLoadedReasonLoaded
		message = "events2 exists/change resource frame observed"
	}

	apply := &blockstoriov1alpha1.Resource{
		TypeMeta: metav1.TypeMeta{
			Kind:       resourceKind,
			APIVersion: blockstoriov1alpha1.GroupVersion.String(),
		},
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: blockstoriov1alpha1.ResourceStatus{
			Conditions: []metav1.Condition{
				{
					Type:               blockstoriov1alpha1.ConditionKernelLoaded,
					Status:             status,
					Reason:             reason,
					Message:            message,
					LastTransitionTime: metav1.Now(),
				},
			},
		},
	}

	// No ForceOwnership: SSA's listMap merge on `type` lets this
	// writer own only the KernelLoaded entry. The MetadataCreated
	// and FilesystemFormatted stampers keep their own entries
	// alive under their own field-managers.
	err = o.Client.Status().Patch(ctx, apply,
		client.Apply, //nolint:staticcheck // SA1019: applyconfiguration-gen output not yet available
		client.FieldOwner(observerKernelLoadedFieldOwner))
	if err != nil {
		return errors.Wrapf(err, "ssa KernelLoaded Condition on Resource %s", name)
	}

	return nil
}

// buildObserverVolumeStatus packs the per-volume observations
// from `ev` into the SSA-shaped Status.Volumes payload. Only
// non-empty fields propagate so the apply object stays narrow
// — broader claims would steal field ownership from other
// writers (controller-side seed allocator, etc.).
//
// `storagePool` carries `Resource.Spec.StoragePool` so the
// observer's listMap entries don't blank out the pool name the
// satellite-stamp owner authored on the same `volumeNumber` key
// (Bug 75). An empty `storagePool` (e.g. parent Resource not yet
// resolvable) is intentionally not claimed — the `omitempty` on
// the wire field keeps SSA from staking a claim on `""`, which
// would race the satellite-stamp owner.
func buildObserverVolumeStatus(ev *observation, storagePool string) []blockstoriov1alpha1.ResourceVolumeStatus {
	if len(ev.Volumes) == 0 {
		return nil
	}

	out := make([]blockstoriov1alpha1.ResourceVolumeStatus, 0, len(ev.Volumes))

	for i := range ev.Volumes {
		vol := &ev.Volumes[i]
		out = append(out, blockstoriov1alpha1.ResourceVolumeStatus{
			VolumeNumber:  vol.VolumeNumber,
			StoragePool:   storagePool,
			DiskState:     vol.DiskState,
			CurrentGI:     vol.CurrentUUID,
			OutOfSyncKib:  vol.OutOfSyncKib,
			Quorum:        vol.Quorum,
			DeviceSizeKib: vol.DeviceSizeKib,
		})
	}

	// Every snapshot is built from a map, and SSA keeps the order of
	// the list it is sent: unsorted, an unchanged volume set is a real
	// write whenever the map comes out in a different order.
	slices.SortFunc(out, func(left, right blockstoriov1alpha1.ResourceVolumeStatus) int {
		return cmp.Compare(left.VolumeNumber, right.VolumeNumber)
	})

	return out
}

// buildObserverConnectionStatus packs the per-peer DRBD connection
// observations onto Status.Connections. With listMapKey=peerNodeName
// SSA merges per-peer — a single connection-changed event updates
// just that peer's entry, leaving others untouched.
//
// PeerDRBDNodeID and PeerVolumes ride along for the Phase 11.5.b P1
// surface: e2e tests can read `Status.Connections[i].peerDrbdNodeId`
// and `…peerVolumes[j].peerDiskState` via kubectl instead of
// shelling out to `drbdsetup status --verbose`. PeerDRBDNodeID is a
// pointer so `omitempty` elides the field on observations that
// never carried a `peer-node-id` token (older kernels, partial
// frames) — keeping the SSA payload narrow and the field's
// ownership claim conditional.
func buildObserverConnectionStatus(ev *observation) []blockstoriov1alpha1.ResourceConnectionStatus {
	if len(ev.Connections) == 0 {
		return nil
	}

	out := make([]blockstoriov1alpha1.ResourceConnectionStatus, 0, len(ev.Connections))

	for _, c := range ev.Connections {
		out = append(out, blockstoriov1alpha1.ResourceConnectionStatus{
			PeerNodeName:     c.PeerNodeName,
			Connected:        c.Connected,
			Message:          c.Message,
			ReplicationState: c.ReplicationState,
			PeerDRBDNodeID:   c.PeerDRBDNodeID,
			PeerVolumes:      buildPeerVolumeStatus(c.PeerVolumes),
		})
	}

	// Sorted here, where every path to the apply passes (the event
	// merge and the 5 s resync both snapshot a map): SSA keeps the
	// order of the list it is sent, so an unchanged peer set in a new
	// map order is a real write, and it wakes every other informer
	// watching Resources.
	slices.SortFunc(out, func(left, right blockstoriov1alpha1.ResourceConnectionStatus) int {
		return cmp.Compare(left.PeerNodeName, right.PeerNodeName)
	})

	return out
}

// buildPeerVolumeStatus packs a connection's per-volume `peer-disk`
// observations onto Status.Connections[i].PeerVolumes. Returns nil
// (not an empty slice) when no peer-volume data has been observed
// yet so the SSA payload's `omitempty` keeps the observer from
// staking an empty-list claim on the listMap key.
func buildPeerVolumeStatus(in []peerVolumeObservation) []blockstoriov1alpha1.PeerVolumeStatus {
	if len(in) == 0 {
		return nil
	}

	out := make([]blockstoriov1alpha1.PeerVolumeStatus, 0, len(in))
	for _, peerVol := range in {
		out = append(out, blockstoriov1alpha1.PeerVolumeStatus{
			VolumeNumber:     peerVol.VolumeNumber,
			PeerDiskState:    peerVol.PeerDiskState,
			Done:             peerVol.Done,
			ReplicationState: peerVol.ReplicationState,
		})
	}

	return out
}

// Compile-time check that we satisfy the runnable contract.
var _ manager.Runnable = (*ObserverRunnable)(nil)
