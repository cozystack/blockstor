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

// Package intent hosts the in-process value objects the controller
// dispatcher passes to the satellite apply chain. Phase 10.6 retired
// the gRPC wire that lived under `pkg/satellite/proto`; these types
// are plain Go structs the controller-runtime reconcilers, the
// satellite `Reconciler`, and `dispatcher.BuildDesired` exchange
// in-process.
//
// Getter methods (`GetX`) are kept so the migration from the
// generated-proto shape was a no-op at every call site.
package intent

// DesiredPeer carries one peer Resource's identity into the satellite
// apply chain. Name + NodeID were always present (the .res renderer
// needs them).
type DesiredPeer struct {
	// Name is the peer's node name. Mirrors .res `on <name> {`.
	Name string
	// NodeID is the peer's DRBD-9 node-id, mirrors .res `node-id N`.
	// Sourced from the peer Resource's Status.DRBDNodeID. Bug 342 C3:
	// pointer-typed so a genuinely-unallocated peer (nil) is
	// distinguishable from a peer legitimately allocated node-id 0
	// (LowestFreeNodeID hands out 0 for the first/freed slot). A plain
	// int32 zero-value collided with the valid id 0 and made the
	// dispatcher emit `new-peer ... 0`. nil == not yet stamped:
	// callers MUST skip the peer (omit from the rendered .res);
	// non-nil (incl. 0) == a real id callers act on.
	NodeID *int32
}

// DesiredResource is the satellite-facing apply payload for one
// per-node Resource: which RD, which node, the flags
// (DISKLESS/EVICTED/...), the resolved DRBD options + peer list +
// per-volume slots, and the layer composition.
type DesiredResource struct {
	Name        string
	NodeName    string
	Flags       []string
	Props       map[string]string
	Volumes     []*DesiredVolume
	Peers       []DesiredPeer
	DrbdOptions map[string]string

	// LayerStack is the resolved composition (["DRBD","STORAGE"]
	// = default; ["LUKS","STORAGE"] = no DRBD; ["STORAGE"] =
	// single-replica local mode). Empty == default.
	LayerStack []string

	// Connections carries the explicit multi-path entries the
	// dispatcher decoded off RD.Spec.Props (scenario 3.7,
	// UG9 §"Creating multiple DRBD paths with LINSTOR"). Empty when
	// the RD has no explicit per-peer paths — the satellite then
	// falls back to drbd-9's default single-host-pair render.
	Connections []DesiredConnection

	// MetadataCreated mirrors the `MetadataCreated` Status Condition
	// on the parent Resource CRD. True means `drbdmeta create-md`
	// has previously succeeded on this node for this RD; the
	// satellite reconciler's `firstActivation` predicate flips false
	// when this is set. Cache of on-disk metadata state — the
	// authoritative source is the kernel-side `drbdmeta dump-md`
	// probe (`Adm.HasMD`). Phase 11.3 Stage 1.
	MetadataCreated bool

	// FilesystemFormatted mirrors the `FilesystemFormatted` Status
	// Condition on the parent Resource CRD. True means the RG-driven
	// auto-mkfs path (scenario 9.W14) has previously reported every
	// diskful volume of this RD as carrying a filesystem on this
	// node; the satellite reconciler's `needsAutoMkfsRetry` predicate
	// and the `runAutoMkfs` fast-path skip the per-volume blkid
	// probe when this is set. Hot-path optimisation — NOT the
	// double-mkfs safety net. The authoritative guard against
	// re-formatting a populated volume remains the per-volume
	// `blkid -o export` probe inside `runAutoMkfs`. Phase 11.3
	// Stage 2.
	FilesystemFormatted bool

	// KernelLoaded mirrors the `KernelLoaded` Status Condition on
	// the parent Resource CRD. True means the observer's events2
	// stream most recently saw an `exists resource <name>` frame
	// (and no subsequent `destroy resource`) for this RD on this
	// node — i.e. the DRBD kernel slot is loaded. The satellite
	// reconciler's `observeForFsm` reads this to short-circuit the
	// `drbdsetup status` round-trip inside the hot path. Hot-path
	// optimisation only — the kernel-direct probe via Adm.IsLoaded
	// remains the authoritative fallback when the Condition is
	// absent (cluster just upgraded, observer restarting). Phase
	// 11.3 Stage 3.
	KernelLoaded bool

	// PeerHasData is the dispatcher's observation that at least one
	// diskful PEER already holds committed data (a volume in
	// UpToDate/Consistent/Outdated — see dispatcher.anyDiskfulPeerHasData,
	// read fresh off the peers' Status.Volumes[].DiskState every
	// reconcile). The satellite's resolveSeedGI consults this to
	// REFUSE any GI seed (day0 synthetic OR controller-supplied
	// SeedFromGI) on a fresh diskful replica when a data-bearing peer
	// exists: seeding a GI in that case would let DRBD skip the
	// initial resync against a peer whose evolved Current UUID is
	// unrelated to the synthetic seed → `uuid_compare()=unrelated-data`
	// → StandAlone (the relocate / physical-r-d-then-r-c case). With a
	// data peer present the only data-safe action is "no seed →
	// Inconsistent → SyncTarget from the peer" (full resync). When no
	// diskful peer holds data (genuinely-fresh RD) this is false and
	// the Bug 77 day0 skip-sync stays enabled.
	//
	// Read fresh from peer CRD Status on EVERY reconcile, so the
	// satellite decision is self-sufficient and does NOT race a
	// controller stamp landing in time (the SeedFromGI write-race that
	// could otherwise drop the satellite back to the unsafe day0
	// fallback).
	PeerHasData bool

	// SkipInitialSync mirrors the controller-authoritative, persisted
	// Resource.Spec.SkipInitialSync (skip-init-sync hardening). It is the
	// AUTHORITATIVE source for the satellite's day0 skip-initial-sync
	// decision in resolveVolumeSeed, replacing the unsafe live-kernel
	// AnyConnectedPeerHasData probe (which only sees CONNECTED peers, so
	// an offline data-holder let a fresh replica skip → falsely UpToDate
	// while empty).
	//
	//   - *bool true  → the controller decided this replica may skip
	//     (born into a genuinely-fresh, never-initialized RD). day0 skip
	//     seed → instant UpToDate, no SyncTarget.
	//   - *bool false → the controller decided this replica MUST sync
	//     (joined an already-initialized RD: relocate / migrate-disk /
	//     extra replica). No skip → SyncTarget — even if the data-holder
	//     is offline at seed time (the decision is read from the persisted
	//     RD latch, not live peer state).
	//   - nil → not yet stamped, or a CRD predating the field. Conservative
	//     default: do NOT skip (full sync).
	//
	// Pointer (not bool) so the satellite distinguishes "controller said
	// skip=false" from "controller hasn't stamped yet": both are non-skip,
	// but keeping the tri-state matches the clusterIP append-only model
	// and lets a future caller tell them apart.
	SkipInitialSync *bool

	// PeerSlots is the replica's DRBD peer-slot count, the count its
	// metadata is created with and its lower disk is sized for. nil is
	// a replica created before blockstor recorded one, read as 15
	// (drbd.EffectivePeerSlots) until its superblock says otherwise.
	PeerSlots *int32

	// MetadataPeerSlots is the peer-slot count the replica's superblock
	// holds, as the satellite read it before; nil until then. A grow
	// sizes the metadata for it.
	MetadataPeerSlots *int32

	// ReadMetadataPeerSlots asks for the peer-slot count of the
	// replica's superblock: a diskful replica whose count nobody has
	// read yet. The apply result carries it back
	// (ResourceApplyResult.MetadataPeerSlots).
	ReadMetadataPeerSlots bool

	// Deleting is true when this replica or its definition is on its way
	// out: either carries a deletion timestamp, the replica is flagged
	// DELETE or DELETING, or the definition is flagged DELETE. A replica that is being deleted is never promoted
	// by a self-heal: losing its peers is the intended end state of the
	// delete, not a wedge to repair. LINSTOR never promotes a resource
	// it is deleting either.
	Deleting bool

	// OtherDiskfulReplica is true when the definition has a diskful
	// replica on another node, counted over every sibling Resource:
	// deactivated ones, ones being deleted and ones the allocator has not
	// stamped yet included, all of which Peers leaves out. Any of them
	// holds, or may hold, data this replica does not, so a replica that
	// has one is never force-promoted as the definition's only copy.
	OtherDiskfulReplica bool
}

// DesiredConnection is one (peer-pair, paths) entry on a
// DesiredResource. The satellite's `.res` renderer turns each entry
// into one `connection { … }` block carrying one `path { … }`
// sub-block per Path.
//
// DrbdOptions carries the resource connection's own DRBD props, keyed
// as the client set them (`DrbdOptions/Net/allow-two-primaries`). They
// override the resource-wide options for this one connection only; the
// renderer emits the Net ones as the connection's `net { … }` block.
type DesiredConnection struct {
	NodeA       string
	NodeB       string
	Paths       []DesiredConnectionPath
	DrbdOptions map[string]string
}

// DesiredConnectionPath is one path inside a DesiredConnection.
// Name is operator-facing (path1, path2, …) and not emitted into
// the .res file — drbd identifies paths positionally.
type DesiredConnectionPath struct {
	Name     string
	AddressA string
	AddressB string
}

// GetName returns the RD name. Nil-safe.
func (x *DesiredResource) GetName() string {
	if x == nil {
		return ""
	}

	return x.Name
}

// GetNodeName returns the satellite node name. Nil-safe.
func (x *DesiredResource) GetNodeName() string {
	if x == nil {
		return ""
	}

	return x.NodeName
}

// GetFlags returns the flag list (DISKLESS, EVICTED, ...).
func (x *DesiredResource) GetFlags() []string {
	if x == nil {
		return nil
	}

	return x.Flags
}

// GetProps returns the Props bag.
func (x *DesiredResource) GetProps() map[string]string {
	if x == nil {
		return nil
	}

	return x.Props
}

// GetVolumes returns the per-volume slots.
func (x *DesiredResource) GetVolumes() []*DesiredVolume {
	if x == nil {
		return nil
	}

	return x.Volumes
}

// GetPeers returns the full DesiredPeer list (name + node-id).
// Nil-safe. Callers that only need names should use GetPeerNames() —
// it's faster (no allocation) and reads more clearly at the call site.
func (x *DesiredResource) GetPeers() []DesiredPeer {
	if x == nil {
		return nil
	}

	return x.Peers
}

// GetPeerNames returns the peer node names, in the same order as
// GetPeers. Backward-compat shim for the many call sites (renderer,
// seedPerPeerGI, etc.) that only need the name set — keeps the
// migration from `Peers []string` to `Peers []DesiredPeer` a no-op
// at every renderer / seed call site. Nil-safe.
func (x *DesiredResource) GetPeerNames() []string {
	if x == nil || len(x.Peers) == 0 {
		return nil
	}

	out := make([]string, len(x.Peers))
	for i, p := range x.Peers {
		out[i] = p.Name
	}

	return out
}

// GetDrbdOptions returns the resolved DRBD options bag.
func (x *DesiredResource) GetDrbdOptions() map[string]string {
	if x == nil {
		return nil
	}

	return x.DrbdOptions
}

// GetLayerStack returns the resolved layer composition.
func (x *DesiredResource) GetLayerStack() []string {
	if x == nil {
		return nil
	}

	return x.LayerStack
}

// GetConnections returns the explicit multi-path connection list.
// Nil-safe; empty slice == no overrides (satellite falls back to the
// default single-host-pair render).
func (x *DesiredResource) GetConnections() []DesiredConnection {
	if x == nil {
		return nil
	}

	return x.Connections
}

// GetMetadataCreated returns whether the parent Resource CRD carries
// a `MetadataCreated=True` Status Condition — the cache flag the
// satellite reconciler reads to short-circuit `firstActivation`.
// Nil-safe.
func (x *DesiredResource) GetMetadataCreated() bool {
	if x == nil {
		return false
	}

	return x.MetadataCreated
}

// GetFilesystemFormatted returns whether the parent Resource CRD
// carries a `FilesystemFormatted=True` Status Condition — the cache
// flag the satellite reconciler reads to short-circuit the
// `needsAutoMkfsRetry` probe and the `runAutoMkfs` fast-path.
// Nil-safe. Phase 11.3 Stage 2.
func (x *DesiredResource) GetFilesystemFormatted() bool {
	if x == nil {
		return false
	}

	return x.FilesystemFormatted
}

// GetKernelLoaded returns whether the parent Resource CRD carries a
// `KernelLoaded=True` Status Condition — the cache flag the
// satellite reconciler reads to short-circuit the kernel-side
// `drbdsetup status` probe inside `observeForFsm`. Nil-safe.
// Phase 11.3 Stage 3.
func (x *DesiredResource) GetKernelLoaded() bool {
	if x == nil {
		return false
	}

	return x.KernelLoaded
}

// GetPeerHasData returns whether the dispatcher observed at least one
// diskful peer already holding committed data (UpToDate/Consistent/
// Outdated). resolveSeedGI reads this to refuse any GI seed on a fresh
// replica that must instead full-resync (SyncTarget) from the peer.
// Nil-safe.
func (x *DesiredResource) GetPeerHasData() bool {
	if x == nil {
		return false
	}

	return x.PeerHasData
}

// GetDeleting reports whether this replica or its definition is being
// deleted. Nil-safe.
func (x *DesiredResource) GetDeleting() bool {
	if x == nil {
		return false
	}

	return x.Deleting
}

// GetOtherDiskfulReplica reports whether the definition has a diskful
// replica on another node, whatever its state. Nil-safe.
func (x *DesiredResource) GetOtherDiskfulReplica() bool {
	if x == nil {
		return false
	}

	return x.OtherDiskfulReplica
}

// GetSkipInitialSync returns the controller-authoritative skip-initial-
// sync decision (true → may skip, false → must SyncTarget, nil → not
// yet stamped). Nil-safe at the receiver level; the *bool tri-state is
// preserved so callers can distinguish "skip=false" from "unset". See
// the field doc on DesiredResource.SkipInitialSync.
func (x *DesiredResource) GetSkipInitialSync() *bool {
	if x == nil {
		return nil
	}

	return x.SkipInitialSync
}

// GetPeerSlots returns the replica's recorded peer-slot count, nil when
// it has none. Nil-safe.
func (x *DesiredResource) GetPeerSlots() *int32 {
	if x == nil {
		return nil
	}

	return x.PeerSlots
}

// GetMetadataPeerSlots returns the peer-slot count read from the
// replica's superblock, nil when it was not read. Nil-safe.
func (x *DesiredResource) GetMetadataPeerSlots() *int32 {
	if x == nil {
		return nil
	}

	return x.MetadataPeerSlots
}

// GetReadMetadataPeerSlots reports whether the apply is to read the
// peer-slot count of the replica's superblock. Nil-safe.
func (x *DesiredResource) GetReadMetadataPeerSlots() bool {
	if x == nil {
		return false
	}

	return x.ReadMetadataPeerSlots
}

// DesiredVolume describes one of an RD's volumes from the apply
// payload's perspective: which volume number, what size, which
// pool to provision on, and (Phase 8.1) the GI seed an existing
// UpToDate peer offered so the satellite can pre-seed DRBD
// metadata and skip the full initial-sync.
type DesiredVolume struct {
	VolumeNumber int32
	SizeKib      int64
	StoragePool  string
	SeedFromGI   string

	// Minor is the /dev/drbd<N> device minor for THIS volume, sourced
	// from the parent RD's Spec.VolumeDefinitions[].DRBDMinor (the
	// authoritative per-volume identity in the identity-to-spec
	// model). The satellite's .res renderer emits this exact minor for
	// the volume rather than deriving base+volumeNumber, so adoption
	// can preserve arbitrary non-contiguous LINSTOR minors. 0 means
	// "not yet allocated / unknown" — the renderer then falls back to
	// the DrbdOptions["minor"] base + volumeNumber derivation for
	// backward-compat with mid-upgrade clusters.
	Minor int32
	// SourceSnapshot, when non-empty, tells the satellite to
	// materialise this volume by cloning the named snapshot via the
	// provider's RestoreVolumeFromSnapshot instead of CreateVolume.
	// Carries the SOURCE RD + snapshot name in `<rd>:<snap>` form;
	// the satellite splits before issuing the storage call. Used by
	// the CSI clone + snapshot-restore-resource paths.
	SourceSnapshot string

	// Restored says that this volume's data came from a snapshot, also
	// after SourceSnapshot is gone: the marker is taken off the definition
	// when the snapshot is deleted, and a replica that was behind then
	// creates the volume blank.
	Restored bool

	// MetaPool, when non-empty, names the storage pool the satellite
	// must provision a SECOND backing volume on to hold this DRBD
	// volume's activity-log + bitmap + GI state. Set by the
	// dispatcher when the resolved props carry
	// `StorPoolNameDrbdMeta` (UG9 §"Using external DRBD metadata",
	// scenario 6.18). Empty == internal metadata (default).
	//
	// The satellite carves a sibling volume named
	// `<rd>_<vol>_meta` on this pool BEFORE the data volume's
	// drbdadm create-md so the `meta-disk <path>;` line in the .res
	// file points at an already-existing block device. The path is
	// then propagated via the .res renderer's Volume.MetaDisk field.
	MetaPool string

	// ObservedGI is the current generation identifier the satellite last
	// reported for this volume on this replica (Resource status), empty
	// when none was ever reported. It is the per-volume record that this
	// replica's lower disk carried established metadata: a dirty activity
	// log on a volume with one is a crash to repair with apply-al, not a
	// foreign superblock to re-initialise over.
	ObservedGI string

	// DiskOptions are the volume's own DRBD disk options, keyed by bare
	// option name (block-size, rs-discard-granularity): those set on its
	// volume definition or volume group, resolved by
	// effectiveprops.VolumeDiskOptions. The .res renders them inside the
	// volume, where they override the resource-scope disk section.
	DiskOptions map[string]string

	// FileSystem are the volume's FileSystem/* props (FileSystem/Type,
	// FileSystem/MkfsParams), resolved over every level LINSTOR reads
	// them from by effectiveprops.VolumeFileSystemProps. Nil when the
	// payload carries none per volume; the satellite then reads the
	// resource's Props.
	FileSystem map[string]string

	// DeviceSizeKib is the largest DRBD device size, in KiB, any replica
	// of the definition reports for this volume; 0 when none reports
	// one. A new lower disk must hold at least this much: the kernel
	// refuses to attach a disk smaller than the device the resource
	// already exposes, and a volume adopted from LINSTOR exposes a few
	// KiB more than its definition.
	DeviceSizeKib int64

	// AppliedSizeKib is the size this replica last finished applying
	// (Resource status), 0 when none was reported. While it is below
	// SizeKib a grow is still pending here: the satellite grows the
	// backing to what the layers need, runs `drbdadm resize` again when
	// the backing needs no growing on this pass, so a resize that failed
	// after the backing grew is retried rather than forgotten, and
	// reports the size only once the device shows it.
	AppliedSizeKib int64
}

// GetDiskOptions returns the volume's own disk options.
func (x *DesiredVolume) GetDiskOptions() map[string]string {
	if x == nil {
		return nil
	}

	return x.DiskOptions
}

// GetFileSystem returns the volume's own FileSystem/* props, nil when
// the payload carries none.
func (x *DesiredVolume) GetFileSystem() map[string]string {
	if x == nil {
		return nil
	}

	return x.FileSystem
}

// GetDeviceSizeKib returns the largest DRBD device size any replica
// reports for this volume, or 0.
func (x *DesiredVolume) GetDeviceSizeKib() int64 {
	if x == nil {
		return 0
	}

	return x.DeviceSizeKib
}

// GetAppliedSizeKib returns the size last applied on this replica, or 0.
func (x *DesiredVolume) GetAppliedSizeKib() int64 {
	if x == nil {
		return 0
	}

	return x.AppliedSizeKib
}

// GetObservedGI returns the GI last reported for this volume, or "".
func (x *DesiredVolume) GetObservedGI() string {
	if x == nil {
		return ""
	}

	return x.ObservedGI
}

// GetVolumeNumber returns the per-RD volume index.
func (x *DesiredVolume) GetVolumeNumber() int32 {
	if x == nil {
		return 0
	}

	return x.VolumeNumber
}

// GetMinor returns the per-volume /dev/drbd<N> minor, or 0 when not
// yet allocated (caller falls back to the base+volumeNumber
// derivation). Nil-safe.
func (x *DesiredVolume) GetMinor() int32 {
	if x == nil {
		return 0
	}

	return x.Minor
}

// GetSizeKib returns the volume size in KiB.
func (x *DesiredVolume) GetSizeKib() int64 {
	if x == nil {
		return 0
	}

	return x.SizeKib
}

// GetStoragePool returns the target pool name.
func (x *DesiredVolume) GetStoragePool() string {
	if x == nil {
		return ""
	}

	return x.StoragePool
}

// GetSeedFromGI returns the GI an existing peer offered as the
// seed for skip-initial-sync, or "" when no seed was found.
func (x *DesiredVolume) GetSeedFromGI() string {
	if x == nil {
		return ""
	}

	return x.SeedFromGI
}

// GetSourceSnapshot returns the `<rd>:<snap>` clone source, or
// "" when this volume should be created blank.
func (x *DesiredVolume) GetSourceSnapshot() string {
	if x == nil {
		return ""
	}

	return x.SourceSnapshot
}

// GetRestored reports whether the volume's data came from a snapshot.
func (x *DesiredVolume) GetRestored() bool {
	return x != nil && (x.Restored || x.SourceSnapshot != "")
}

// GetMetaPool returns the external-metadata pool name (scenario
// 6.18 / StorPoolNameDrbdMeta), or "" when this volume should use
// internal metadata.
func (x *DesiredVolume) GetMetaPool() string {
	if x == nil {
		return ""
	}

	return x.MetaPool
}

// ResourceApplyResult is the per-resource outcome of one
// Reconciler.Apply call.
type ResourceApplyResult struct {
	Name     string
	NodeName string
	Ok       bool
	Message  string

	// WaitingForController is set on a result that is not Ok only
	// because the apply waits for the controller to stamp the replica
	// (satellite.ErrWaitingForController): a wait, not a failed apply.
	WaitingForController bool

	// ReconnectedPeers names the peers whose StandAlone connection this
	// apply set up again because the kernel held it with a peer
	// configuration the resource no longer has.
	ReconnectedPeers []string

	// Volumes carries per-volume DevicePath the satellite materialised
	// during this apply. Empty when the resource is DISKLESS or the
	// apply chain failed before assigning a device. The c-r reconciler
	// surfaces these via SSA into Resource.Status.Volumes[i].devicePath
	// so linstor-csi / consumers reading the CRD can resolve the
	// backing /dev path without an extra round-trip.
	Volumes []*ResourceApplyVolumeResult

	// DroppedOptions says why each option the satellite left out of the
	// resource's .res went: drbdadm would have refused the whole file
	// over it. The c-r reconciler reports each as a Warning Event on the
	// Resource, since the operator set it and it does not take effect.
	DroppedOptions []string

	// GrowPending reports a volume whose grow has not reached its device
	// yet, typically because a peer's backing has not grown: the pass
	// is to be repeated so the size applied is reported once it has.
	GrowPending bool

	// MetadataPeerSlots is the peer-slot count the replica's superblock
	// holds, the least over its volumes, when the apply was asked for
	// it (DesiredResource.ReadMetadataPeerSlots) and could read it;
	// zero otherwise.
	MetadataPeerSlots int32
}

// GetMetadataPeerSlots returns the superblock's peer-slot count the
// apply read, or 0.
func (x *ResourceApplyResult) GetMetadataPeerSlots() int32 {
	if x == nil {
		return 0
	}

	return x.MetadataPeerSlots
}

// GetGrowPending reports a volume whose grow has not reached its device.
func (x *ResourceApplyResult) GetGrowPending() bool {
	if x == nil {
		return false
	}

	return x.GrowPending
}

// ResourceApplyVolumeResult is the per-volume slice item the
// satellite emits for the consumer side. Only the fields the
// satellite owns end up here — DRBD-side state (DiskState,
// CurrentGI) flows via the separate events2 observer.
type ResourceApplyVolumeResult struct {
	VolumeNumber int32
	DevicePath   string

	// AppliedSizeKib is the volume definition size this pass applied
	// through every layer: the definition size when no grow was pending
	// or the device has grown to it, the size reported before otherwise.
	// Set only on a pass that succeeded.
	AppliedSizeKib int64
}

// GetAppliedSizeKib returns the size this pass applied, or 0.
func (v *ResourceApplyVolumeResult) GetAppliedSizeKib() int64 {
	if v == nil {
		return 0
	}

	return v.AppliedSizeKib
}

// GetWaitingForController reports whether the result is only a wait
// for the controller's stamp — nil-safe.
func (x *ResourceApplyResult) GetWaitingForController() bool {
	if x == nil {
		return false
	}

	return x.WaitingForController
}

// GetReconnectedPeers returns the peers this apply reconnected after
// the kernel dropped them — nil-safe.
func (x *ResourceApplyResult) GetReconnectedPeers() []string {
	if x == nil {
		return nil
	}

	return x.ReconnectedPeers
}

// GetVolumes returns the per-volume slice — nil-safe.
func (x *ResourceApplyResult) GetVolumes() []*ResourceApplyVolumeResult {
	if x == nil {
		return nil
	}

	return x.Volumes
}

// GetVolumeNumber returns the volume index — nil-safe.
func (v *ResourceApplyVolumeResult) GetVolumeNumber() int32 {
	if v == nil {
		return 0
	}

	return v.VolumeNumber
}

// GetDevicePath returns the materialised device — nil-safe.
func (v *ResourceApplyVolumeResult) GetDevicePath() string {
	if v == nil {
		return ""
	}

	return v.DevicePath
}

// GetName returns the resource name the result refers to.
func (x *ResourceApplyResult) GetName() string {
	if x == nil {
		return ""
	}

	return x.Name
}

// GetNodeName returns the satellite node the result refers to.
func (x *ResourceApplyResult) GetNodeName() string {
	if x == nil {
		return ""
	}

	return x.NodeName
}

// GetOk reports whether the apply succeeded.
func (x *ResourceApplyResult) GetOk() bool {
	if x == nil {
		return false
	}

	return x.Ok
}

// GetMessage returns the error/diagnostic message when Ok=false.
func (x *ResourceApplyResult) GetMessage() string {
	if x == nil {
		return ""
	}

	return x.Message
}

// DeleteVolumesRequest asks the satellite to delete some volumes of a
// replica it keeps: the ones whose volume definition is flagged DELETE.
type DeleteVolumesRequest struct {
	// Name is the resource's kernel and storage name.
	Name string

	// Volumes are the volumes to delete.
	Volumes []VolumeToDelete

	// DeletedSuffix is the rename suffix recorded for this replica's
	// zvols; see storage.SuffixedDeleter.
	DeletedSuffix string
}

// VolumeToDelete is one volume of a DeleteVolumesRequest.
type VolumeToDelete struct {
	VolumeNumber int32

	// Minor is the volume's DRBD minor; nil when the resource has no
	// DRBD layer or the minor was never allocated.
	Minor *int32

	// StoragePool is the pool the volume lives in; empty on a diskless
	// replica, which has no storage to delete.
	StoragePool string
}

// DeleteResourceRequest is the apply chain's input for tearing
// down a Resource on one satellite. Carries the RD name, the
// pool the volumes were provisioned on, and the per-RD volume
// numbers the satellite-side `DeleteVolume` chain walks.
type DeleteResourceRequest struct {
	Name          string
	StoragePool   string
	VolumeNumbers []int32

	// DeletedSuffix is the rename suffix recorded for this replica's
	// zvols; see storage.SuffixedDeleter.
	DeletedSuffix string
}

// GetDeletedSuffix returns the recorded rename suffix.
func (x *DeleteResourceRequest) GetDeletedSuffix() string {
	if x == nil {
		return ""
	}

	return x.DeletedSuffix
}

// GetName returns the RD name.
func (x *DeleteResourceRequest) GetName() string {
	if x == nil {
		return ""
	}

	return x.Name
}

// GetStoragePool returns the pool the satellite's DeleteVolume
// chain routes through. Empty for DISKLESS replicas.
func (x *DeleteResourceRequest) GetStoragePool() string {
	if x == nil {
		return ""
	}

	return x.StoragePool
}

// GetVolumeNumbers returns the per-RD volume numbers the
// satellite should drop.
func (x *DeleteResourceRequest) GetVolumeNumbers() []int32 {
	if x == nil {
		return nil
	}

	return x.VolumeNumbers
}

// DeleteResourceResponse mirrors ResourceApplyResult for the
// delete path.
type DeleteResourceResponse struct {
	Ok      bool
	Message string
}

// GetOk reports whether the teardown succeeded.
func (x *DeleteResourceResponse) GetOk() bool {
	if x == nil {
		return false
	}

	return x.Ok
}

// GetMessage returns the diagnostic when Ok=false.
func (x *DeleteResourceResponse) GetMessage() string {
	if x == nil {
		return ""
	}

	return x.Message
}

// CreateSnapshotRequest carries the per-RD snapshot create
// parameters into Reconciler.CreateSnapshot.
type CreateSnapshotRequest struct {
	ResourceName  string
	SnapshotName  string
	VolumeNumbers []int32
}

// GetResourceName returns the source RD name.
func (x *CreateSnapshotRequest) GetResourceName() string {
	if x == nil {
		return ""
	}

	return x.ResourceName
}

// GetSnapshotName returns the snapshot name.
func (x *CreateSnapshotRequest) GetSnapshotName() string {
	if x == nil {
		return ""
	}

	return x.SnapshotName
}

// GetVolumeNumbers returns the volume numbers to snapshot.
// Empty == snapshot every RD volume.
func (x *CreateSnapshotRequest) GetVolumeNumbers() []int32 {
	if x == nil {
		return nil
	}

	return x.VolumeNumbers
}

// CreateSnapshotResponse mirrors ResourceApplyResult for the
// snapshot-create path. The optional CreateTimestampUnix is
// stamped on success so callers can surface "snapshot taken at"
// in upstream-LINSTOR Status responses.
//
// Terminal carries the satellite reconciler's verdict on whether
// a follow-up Reconcile would have any chance of succeeding. True
// means "do not retry": the failure is a missing parent volume,
// an unknown resource, or a provider-level ErrTerminal. False on
// an Ok=false body means "transient — back off and try again"
// (lvm temporary lock, busy dataset, exec wrapper failure).
// SnapshotReconciler stamps Status.Flags=["FAILED"] only when
// Terminal=true; transient failures keep the snapshot in the
// Incomplete state and rely on controller-runtime's rate limiter
// for backoff.
type CreateSnapshotResponse struct {
	Ok                  bool
	Terminal            bool
	Message             string
	CreateTimestampUnix int64
	// StoragePool is the pool the copy was taken in, set when Ok.
	StoragePool string
}

// GetStoragePool returns the pool the copy was taken in.
func (x *CreateSnapshotResponse) GetStoragePool() string {
	if x == nil {
		return ""
	}

	return x.StoragePool
}

// GetOk reports whether the snapshot create succeeded.
func (x *CreateSnapshotResponse) GetOk() bool {
	if x == nil {
		return false
	}

	return x.Ok
}

// GetTerminal reports whether the failure is dead-letter (true) or
// transient (false). Meaningless when Ok=true.
func (x *CreateSnapshotResponse) GetTerminal() bool {
	if x == nil {
		return false
	}

	return x.Terminal
}

// GetMessage returns the diagnostic when Ok=false.
func (x *CreateSnapshotResponse) GetMessage() string {
	if x == nil {
		return ""
	}

	return x.Message
}

// DeleteSnapshotRequest carries the per-RD snapshot teardown
// parameters into Reconciler.DeleteSnapshot.
type DeleteSnapshotRequest struct {
	ResourceName string
	SnapshotName string

	// StoragePools are the satellite's diskful pools, asked when the
	// satellite does not know the resource's pool: after the replica was
	// deleted, or after a restart before the replica was applied again.
	StoragePools []string

	// DeletedSuffix is the rename suffix recorded on the Snapshot for
	// this node; see storage.Snapshot.DeletedSuffix.
	DeletedSuffix string
}

// GetDeletedSuffix returns the recorded rename suffix.
func (x *DeleteSnapshotRequest) GetDeletedSuffix() string {
	if x == nil {
		return ""
	}

	return x.DeletedSuffix
}

// GetStoragePools returns the pools to search when the resource's own
// pool is not known.
func (x *DeleteSnapshotRequest) GetStoragePools() []string {
	if x == nil {
		return nil
	}

	return x.StoragePools
}

// GetResourceName returns the source RD name.
func (x *DeleteSnapshotRequest) GetResourceName() string {
	if x == nil {
		return ""
	}

	return x.ResourceName
}

// GetSnapshotName returns the snapshot name.
func (x *DeleteSnapshotRequest) GetSnapshotName() string {
	if x == nil {
		return ""
	}

	return x.SnapshotName
}

// DeleteSnapshotResponse mirrors ResourceApplyResult for the
// snapshot-delete path.
type DeleteSnapshotResponse struct {
	Ok      bool
	Message string
}

// GetOk reports whether the snapshot teardown succeeded.
func (x *DeleteSnapshotResponse) GetOk() bool {
	if x == nil {
		return false
	}

	return x.Ok
}

// GetMessage returns the diagnostic when Ok=false.
func (x *DeleteSnapshotResponse) GetMessage() string {
	if x == nil {
		return ""
	}

	return x.Message
}
