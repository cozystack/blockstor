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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ConditionMetadataCreated is a Status Condition stamped by the
// satellite after `drbdmeta create-md` succeeds on this node. It
// caches the on-disk metadata state so the reconciler's
// `firstActivation` predicate and the FSM shadow's
// `Observation.MetadataExists` can be derived from the apiserver
// view without round-tripping through the kernel.
//
// Authoritative source of truth remains kernel-side `drbdmeta
// dump-md` (via `Adm.HasMD`) — this Condition is a cache. On
// satellite startup, every Resource on this node whose Condition
// is absent but whose kernel probe returns true gets the Condition
// backfilled, closing the upgrade gap for clusters that pre-date
// Phase 11.3 Stage 1.
//
// Migrates the legacy `<rd>.md-created` file marker
// (`StateDir/<rd>.md-created`). The marker file is still written
// for one release as belt-and-braces — both readers consult the
// Condition first and fall back to the file presence when the
// Condition is absent.
const ConditionMetadataCreated = "MetadataCreated"

// ConditionStorageLost is True on a replica whose storage pool was
// declared lost (docs/storage-pool-lost.md 4.1): the satellite runs
// nothing on it and the replica waits for its deletion.
const ConditionStorageLost = "StorageLost"

// Reasons of a true ConditionMetadataCreated. They tell a replica whose
// metadata this satellite created apart from one whose metadata was
// already on the volume, such as a replica adopted from LINSTOR, where
// create-md never ran.
const (
	// MetadataCreatedReasonCreateMd: `drbdadm create-md` ran on at
	// least one volume of the replica.
	MetadataCreatedReasonCreateMd = "CreateMdSucceeded"

	// MetadataCreatedReasonFound: `drbdadm dump-md` found metadata on
	// every volume, so create-md was not run on that pass. The startup
	// backfill also stamps it on a replica whose create-md stamp failed,
	// since all it can see is that metadata is there; the satellite log
	// of the create-md pass records which it was.
	MetadataCreatedReasonFound = "MetadataFound"
)

// ConditionFilesystemFormatted is a Status Condition stamped by the
// satellite after the RG-driven auto-mkfs path (scenario 9.W14)
// reports every diskful volume of this Resource as carrying a
// filesystem — either freshly mkfs'd or adopted via the per-volume
// `blkid -o export` probe. Caches the "we already finished mkfs"
// state so the reconciler's auto-mkfs fast path and the Bug 311
// retry gate (`needsAutoMkfsRetry`) can short-circuit from the
// apiserver view without a stat on the on-disk
// `<rd>.mkfs.done` marker.
//
// SAFETY: the Condition is a hot-path optimisation, NOT the
// double-mkfs safety net. The per-volume `blkid` probe inside
// `runAutoMkfs` stays as the authoritative guard — re-running
// mkfs on a populated filesystem silently destroys data, and a
// stale / lost Condition must never let that happen. The blkid
// probe sees an empty device only when it really is empty.
//
// Migrates the legacy `<rd>.mkfs.done` file marker
// (`StateDir/<rd>.mkfs.done`). The marker file is still written
// for one release as belt-and-braces — both readers consult the
// Condition first and fall back to the file presence when the
// Condition is absent. Phase 11.3 Stage 2.
const ConditionFilesystemFormatted = "FilesystemFormatted"

// ConditionKernelLoaded is True when the DRBD kernel slot for this
// Resource is loaded (events2 `exists resource` has fired) and not
// yet destroyed. Cached from the observer's events2 stream so the
// reconciler's hot path can skip the `drbdsetup status` round-trip.
//
// SAFETY: for the reconciler, like other Phase 11.3 Conditions, this
// is a hot-path optimisation. A stale True value can only cause an
// extra adjust (idempotent); a stale False causes the legacy probe
// path which is correct but slow. The authoritative source remains
// the kernel-direct probe (drbdsetup status / drbdmeta dump-md).
//
// The reads also answer a replica with no satellite state when this
// is False, as LINSTOR does a replica whose kernel resource is gone,
// but only while the stored status carries no disk state and no peer
// link either. Nothing rewrites the Condition between events2
// resource frames, so a False that outlived its replica's return
// stays; every status write the observer makes carries the replica's
// disk states, which keeps a stale False from hiding a running replica.
const ConditionKernelLoaded = "KernelLoaded"

// ConditionEncryptionKeyIgnored is stamped True when the parent
// ResourceDefinition pins its own LUKS key through
// `spec.encryption.passphraseSecretRef`, a field blockstor declares
// but does not implement (docs/encryption-keys.md). The volume's
// password is wrapped under the CLUSTER master key instead, so the
// operator holds a Secret that opens nothing.
//
// It is a Condition rather than a refusal on purpose. Refusing the
// apply would wedge resource definitions that reconcile correctly
// today: the field has always been inert, so a cluster may well carry
// RDs that set it and run fine on the cluster key. Moving a working
// volume to a failing one to punish a misleading field is the wrong
// trade in a storage system. The volume keeps working; the object now
// says why the operator's key is not the one in use.
//
// Cleared (False) when the reference is removed, so the Condition
// tracks the live spec rather than latching on the first sighting.
const ConditionEncryptionKeyIgnored = "EncryptionKeyIgnored"

// ConditionPeerSlotsKnown is False on a new replica that has waited
// longer than the controller's limit for the peer-slot count of its
// definition's replicas, naming the replicas whose count is missing, and
// True once the replica has its count. The replica gets no DRBD node id
// while it waits: stamped with a guess, its metadata would be created
// with it for good. Written by the controller, under its own field
// manager.
const ConditionPeerSlotsKnown = "PeerSlotsKnown"

// ResourceAnnotationVolumeNumbers is the metadata.annotation key the
// satellite reconciler stamps on a Resource CRD after every successful
// apply pass. The value is a comma-separated list of int32 volume
// numbers sourced from the parent ResourceDefinition's
// `spec.volumeDefinitions[].volumeNumber` at apply time.
//
// Bug 107: when `linstor rd delete` cascades the parent RD CRD via
// owner refs, the per-Resource satellite finalizer runs `handleDelete`
// AFTER the RD CRD is already gone. The pre-fix `lookupVolumeNumbers`
// read the volume-number list straight from `rd.Spec.VolumeDefinitions`
// — with the RD gone it returned empty, the per-volume DeleteVolume
// loop iterated over zero items, and the backing `.img` / ZVOL / LV
// stayed on disk forever. This annotation is the surviving record that
// lets handleDelete fall back to the last-known volume-number set when
// the RD lookup hits NotFound.
//
// Stamped only on successful apply so the annotation never claims
// volumes that haven't been materialised yet. Comma-separated rather
// than JSON so a human operator can `kubectl get resource <r> -o
// yaml | grep volume-numbers` and read it without parsing.
const ResourceAnnotationVolumeNumbers = "blockstor.org/volume-numbers"

// ResourceDefinitionAnnotationLiveMigrateToken is the token a live
// migration's make-available writes onto the definition in the same patch
// as its dual-Primary props. ResourceAnnotationLiveMigrateApplied is where
// a satellite copies the token it found on the definition after an apply
// pass that succeeded, so it has rendered and adjusted the .res those
// props produce. make-available waits for both ends of the migration to
// report the token before it answers, as LINSTOR waits for its
// satellites, because linstor-csi starts the migration on the answer and
// the target cannot become Primary before allow-two-primaries is in
// effect on both ends.
const (
	ResourceDefinitionAnnotationLiveMigrateToken = "blockstor.org/live-migrate-token" //nolint:gosec // an annotation name, not a credential
	ResourceAnnotationLiveMigrateApplied         = "blockstor.org/live-migrate-applied"
)

// ResourceSpec is the desired state of one replica of a ResourceDefinition
// placed on a node. The composite key is (resourceDefinitionName, nodeName);
// metadata.name encodes that as `<rd>.<node>`.
type ResourceSpec struct {
	// resourceDefinitionName is the parent ResourceDefinition.
	// +required
	ResourceDefinitionName string `json:"resourceDefinitionName"`

	// nodeName is the satellite hosting this replica.
	// +required
	NodeName string `json:"nodeName"`

	// props is the LINSTOR per-resource property map.
	// +optional
	Props map[string]string `json:"props,omitempty"`

	// flags carries the user-controlled placement flags.
	// +optional
	Flags []string `json:"flags,omitempty"`

	// drbdOptions is the typed DRBD configuration applied to this
	// specific replica. Overrides the parent RD's drbdOptions
	// field-by-field. Rare — most config lives at RD or RG scope.
	// Phase 10.3.
	// +optional
	DRBDOptions *DRBDOptions `json:"drbdOptions,omitempty"`

	// extraProps carries upstream-LINSTOR property keys we have not
	// yet typed into structured fields. Forward-compat shim populated
	// only by the REST shim when golinstor sends an unknown key.
	// Phase 10.3.
	// +optional
	ExtraProps map[string]string `json:"extraProps,omitempty"`

	// storagePool is the LINSTOR storage pool name this replica
	// allocates from. Replaces `Spec.Props["StorPoolName"]` (which
	// the dispatcher's buildVolumes already prefers when set).
	// Phase 10.3 step.
	// +optional
	StoragePool string `json:"storagePool,omitempty"`

	// volumes carries per-volume seed configuration that the
	// satellite applies once on first activation of this replica.
	// Today the only field is SeedFromGI (Phase 8.1) — when set,
	// the satellite stamps the new replica's DRBD metadata with
	// this generation identifier before `drbdadm up` so the GI
	// handshake sees the new device as already-in-sync with that
	// peer, skipping the full initial-sync.
	// +listType=map
	// +listMapKey=volumeNumber
	// +optional
	Volumes []ResourceVolumeSpec `json:"volumes,omitempty"`

	// toggleDiskCancel asks the satellite reconciler to abort an
	// in-flight diskless→diskful conversion and roll back to the
	// pre-toggle Diskless state. Set by the REST shim when the
	// operator passes `?cancel=true` to PUT toggle-disk (upstream
	// LINSTOR's `linstor r td --cancel` shape). Bug 40.
	//
	// The reconciler observes this flag in conjunction with a
	// "partial diskful" state (storage carved, DRBD not yet Up or
	// not yet UpToDate) and unwinds by:
	//
	//   1. drbdadm down (idempotent if the kernel resource is
	//      already gone),
	//   2. DeleteVolume on the storage provider,
	//   3. re-stamping the DISKLESS flag on Spec.Flags,
	//   4. clearing this flag and Status.ToggleDiskRetries.
	//
	// Once cleared the satellite resumes normal reconcile loops
	// against the (now diskless) Spec. A cancel issued against a
	// Resource that's already past the partial-state window (DRBD
	// is Up and Volumes report UpToDate) is a no-op — the operator
	// must issue a fresh toggle-disk to demote.
	// +optional
	ToggleDiskCancel bool `json:"toggleDiskCancel,omitempty"`

	// drbdPort is the TCP port THIS replica listens on for the RD's
	// DRBD replication mesh. PER-NODE (per-replica): the allocator's
	// taken-set is the ports already used by OTHER Resources ON THE
	// SAME NODE, so the same port number is freely reused across
	// different nodes — this scales to 1000+ resources per node
	// instead of exhausting a cluster-unique 20000-20999 window at
	// ~1000 resources cluster-wide. The optional RD.Spec.DRBDPort
	// preferred seed is tried first on each node.
	//
	// clusterIP-style allocation (Service.spec.clusterIP model): nil
	// means "controller, allocate one for me"; non-nil is
	// authoritative and is NEVER overwritten — that is what makes a
	// `kubectl get -o yaml` backup + `kubectl apply` restore preserve
	// the port with no flap. The pointer distinguishes "unset" from a
	// valid port 0 (never allocated, but kept for type symmetry). The
	// .res renderer puts each peer's own Spec.DRBDPort into that
	// peer's `on <node>` block.
	// +optional
	// +kubebuilder:validation:XValidation:rule="!oldSelf.hasValue() || self == oldSelf.value()",optionalOldSelf=true,message="drbdPort is settable-once: it may go from unset to a value but not be changed once set"
	DRBDPort *int32 `json:"drbdPort,omitempty"`

	// drbdNodeID is the DRBD-9 node-id assigned to this replica.
	// Per-replica, allocated once and stable for the replica's life —
	// re-numbering a live replica re-maps its DRBD bitmaps and
	// corrupts peer-to-peer resync. Range 0..31 (DRBD 9 node ids).
	//
	// clusterIP-style allocation: nil means "controller, allocate";
	// non-nil is authoritative and NEVER overwritten (restore-safe).
	// Pointer distinguishes "unset" from a valid node-id 0
	// (LowestFreeNodeID hands out 0 for the first/freed slot).
	// +optional
	// +kubebuilder:validation:XValidation:rule="!oldSelf.hasValue() || self == oldSelf.value()",optionalOldSelf=true,message="drbdNodeID is settable-once: it may go from unset to a value but not be changed once set"
	DRBDNodeID *int32 `json:"drbdNodeID,omitempty"`

	// peerSlots is the DRBD peer-slot count this replica's metadata is
	// created with (`create-md --max-peers`) and its lower disk is sized
	// for. The controller copies it from the definition when it
	// allocates the replica's identities, as LINSTOR copies the
	// definition's count to each replica it creates, so changing the
	// definition's count later leaves the replicas already there alone.
	//
	// Unset means a replica created before blockstor recorded a count:
	// by blockstor with 15, or by LINSTOR, whose count only the
	// superblock tells (status.metadataPeerSlots). The controller
	// records it from there. Settable once: the metadata on disk does
	// not change with it.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=31
	// +kubebuilder:validation:XValidation:rule="!oldSelf.hasValue() || self == oldSelf.value()",optionalOldSelf=true,message="peerSlots is settable-once: the replica's metadata was created with it"
	PeerSlots *int32 `json:"peerSlots,omitempty"`

	// skipInitialSync is the controller-authoritative, persisted decision
	// of whether THIS replica may skip the DRBD initial sync (come up
	// instantly UpToDate via the day0 `set-gi` seed) or MUST run a real
	// SyncTarget from a data-bearing peer. Stamped ONCE at first reconcile
	// (append-only, set-if-nil, never mutated) as
	// `!ResourceDefinition.Spec.Initialized`:
	//
	//   - true  → the replica was created while its RD was still a
	//     genuinely-fresh, never-written initial set (RD.Spec.Initialized
	//     nil/false). It is safe to seed the day0 skip → instant UpToDate,
	//     out_of_sync=0, no SyncTarget. The whole initial replica set is
	//     stamped true together, so a fresh 2-/3-replica deployment skips
	//     in lock-step (invariant 1).
	//   - false → the replica joined an RD that had ALREADY held committed
	//     data (RD.Spec.Initialized==true): relocate, migrate-disk, or an
	//     extra replica. It MUST NOT skip — it comes up Inconsistent and
	//     SyncTargets the real data from a peer (invariant 2). This holds
	//     EVEN IF the sole data-holder is offline at seed time, because
	//     the decision is read from the persisted RD latch, NOT from live
	//     kernel/peer state (offline-safety + the core fix).
	//
	// This REPLACES the satellite's live-kernel AnyConnectedPeerHasData
	// probe as the authoritative skip decision (that probe is unsafe: it
	// only sees CONNECTED peers, so an offline data-holder made a fresh
	// replica skip → falsely UpToDate while EMPTY). The probe is retained
	// only as a defense-in-depth secondary veto.
	//
	// clusterIP-style: nil means "controller, decide and stamp me"
	// (conservative pre-upgrade / pre-stamp default in resolveVolumeSeed:
	// do NOT skip — full sync, invariant 5). A non-nil value is
	// authoritative and NEVER overwritten — restore-safe (invariant 3)
	// and 3-way-merge-safe (the user never sets it → it is never in their
	// last-applied → `kubectl apply` / golinstor REST that omit it never
	// strip it; invariant 4).
	// +optional
	// +kubebuilder:validation:XValidation:rule="!oldSelf.hasValue() || self == oldSelf.value()",optionalOldSelf=true,message="skipInitialSync is settable-once: it may go from unset to a value but not be changed once set"
	SkipInitialSync *bool `json:"skipInitialSync,omitempty"`
}

// ResourceVolumeSpec is one volume's per-replica configuration knobs.
// Distinct from ResourceVolumeStatus: this carries one-shot seeding
// hints the satellite consumes during first activation, the Status
// counterpart carries observed runtime state.
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.luksKey) || (has(self.luksKey) && self.luksKey == oldSelf.luksKey)",message="luksKey is set once: it may go from unset to a value but not be changed or removed, the replica's data is readable only with it"
type ResourceVolumeSpec struct {
	// volumeNumber matches the corresponding ResourceDefinition
	// VolumeDefinition. +required when this struct is populated.
	VolumeNumber int32 `json:"volumeNumber"`

	// seedFromGI pre-seeds the DRBD-9 generation identifier of this
	// replica's metadata block before the first `drbdadm up`. When
	// set to the CurrentGI of an existing UpToDate peer, DRBD's GI
	// handshake on first connect sees the match and skips the full
	// initial-sync — turning hours of resync on multi-TiB volumes
	// into instant. Phase 8.1.
	//
	// Consumed once on first activation; subsequent reconciles
	// ignore it (the satellite checks `drbdmeta show-gi` before
	// re-stamping).
	// +optional
	SeedFromGI string `json:"seedFromGI,omitempty"`

	// luksKey is this replica's LUKS password, wrapped under the cluster
	// master key. It is the only key in the volume's LUKS header, so it
	// lives in spec, where backups restore it, and it is set once.
	// +optional
	LUKSKey *LUKSKey `json:"luksKey,omitempty"`
}

// LUKSKeyOrigin says where a volume password came from.
// +kubebuilder:validation:Enum=Generated;LinstorImport
type LUKSKeyOrigin string

const (
	// LUKSKeyOriginGenerated is a password blockstor generated before
	// formatting the volume.
	LUKSKeyOriginGenerated LUKSKeyOrigin = "Generated"

	// LUKSKeyOriginLinstorImport is a password linstor-migrate carried
	// over from LINSTOR's database.
	LUKSKeyOriginLinstorImport LUKSKeyOrigin = "LinstorImport"
)

// LUKSKey is one volume password wrapped under a master key.
type LUKSKey struct {
	// keyID is the public ID of the master key the password is wrapped
	// under.
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{16}$`
	// +required
	KeyID string `json:"keyID"`

	// The schema declares wrapped a plain standard-base64 string, not
	// format byte: the API server's CEL decodes format byte as URL-safe
	// base64, so the set-once rules over it would fail on nearly every
	// real key ('+' or '/') and refuse every write to the object, its
	// finalizer strip on delete included.

	// wrapped is nonce || AES-256-GCM ciphertext || tag.
	// +kubebuilder:validation:Format=""
	// +kubebuilder:validation:Pattern=`^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$`
	// +kubebuilder:validation:MinLength=1
	// +required
	Wrapped []byte `json:"wrapped"`

	// origin says where the password came from.
	// +required
	Origin LUKSKeyOrigin `json:"origin"`
}

// ResourceSharedState is a node's attachment state of a shared volume.
// +kubebuilder:validation:Enum=Inactive;Activating;Active;Deactivating
type ResourceSharedState string

const (
	// ResourceSharedStateInactive: nothing of the volume is mapped here.
	ResourceSharedStateInactive ResourceSharedState = "Inactive"
	// ResourceSharedStateActivating: the node recorded its intent to map
	// and may already have mapped.
	ResourceSharedStateActivating ResourceSharedState = "Activating"
	// ResourceSharedStateActive: the volume is mapped and served here.
	ResourceSharedStateActive ResourceSharedState = "Active"
	// ResourceSharedStateDeactivating: the node is letting go.
	ResourceSharedStateDeactivating ResourceSharedState = "Deactivating"
)

// ResourceSharedHolder is what the processes that hold a node's device
// of a qcow2 volume hold on it, by QEMU's image locks
// (docs/shared-lun-qcow2.md 9.2, QN8).
// +kubebuilder:validation:Enum=NoHolder;WriteLocked;WriteReleased;Unlocked;NoLocksSeen;Unknown;Pending
type ResourceSharedHolder string

const (
	// ResourceSharedHolderNone: no process holds the device.
	ResourceSharedHolderNone ResourceSharedHolder = "NoHolder"
	// ResourceSharedHolderWriteLocked: a holder has QEMU's write lock:
	// a QEMU that runs the guest.
	ResourceSharedHolderWriteLocked ResourceSharedHolder = "WriteLocked"
	// ResourceSharedHolderWriteReleased: the holder dropped the write
	// lock and keeps the device open: a migration source that flushed.
	ResourceSharedHolderWriteReleased ResourceSharedHolder = "WriteReleased"
	// ResourceSharedHolderUnlocked: held without the write lock: an
	// incoming migration target before the switchover, or a probe.
	ResourceSharedHolderUnlocked ResourceSharedHolder = "Unlocked"
	// ResourceSharedHolderNoLocks: held for a while and never locked:
	// QEMU with locking=off, or a consumer that is not QEMU.
	ResourceSharedHolderNoLocks ResourceSharedHolder = "NoLocksSeen"
	// ResourceSharedHolderUnknown: the holders or their locks could not
	// be read (no host PID namespace, no CAP_SYS_PTRACE, a read error).
	// Never taken for "no locks".
	ResourceSharedHolderUnknown ResourceSharedHolder = "Unknown"
	// ResourceSharedHolderPending: the node's pod reads the locks, but
	// has not read them for this device yet.
	ResourceSharedHolderPending ResourceSharedHolder = "Pending"
)

// ResourceSharedStatus is a node's confirmation about its attachment of a
// volume in a shared pool. It never shows less than the truth: intent is
// written before the act, release after it.
type ResourceSharedStatus struct {
	// volumeNumber is the volume of the definition the report is about;
	// each volume is its own SharedVolume and its own LV.
	// +kubebuilder:validation:Minimum=0
	// +required
	VolumeNumber int32 `json:"volumeNumber"`

	// observedEpoch is the attach epoch this report was made under.
	// +kubebuilder:validation:Minimum=0
	// +optional
	ObservedEpoch int64 `json:"observedEpoch,omitempty"`

	// state is the attachment state on this node.
	// +optional
	State ResourceSharedState `json:"state,omitempty"`

	// releasedEpoch is the highest epoch at which this node finished
	// letting go.
	// +kubebuilder:validation:Minimum=0
	// +optional
	ReleasedEpoch int64 `json:"releasedEpoch,omitempty"`

	// imageOpenEpoch is, for qcow2, the epoch under which this node's
	// storage daemon has the image open; absent when it has not.
	// +kubebuilder:validation:Minimum=0
	// +optional
	ImageOpenEpoch *int64 `json:"imageOpenEpoch,omitempty"`

	// forwardStoppedEpoch is, for a qcow2 second consumer, the epoch at
	// which its forwarding daemon has exited.
	// +kubebuilder:validation:Minimum=0
	// +optional
	ForwardStoppedEpoch int64 `json:"forwardStoppedEpoch,omitempty"`

	// refreshedSizeKib is the LV size this node's mapping reflects.
	// +kubebuilder:validation:Minimum=0
	// +optional
	RefreshedSizeKib int64 `json:"refreshedSizeKib,omitempty"`

	// requestedPhysicalSizeKib is, for the qcow2 writer, its growth
	// request.
	// +kubebuilder:validation:Minimum=0
	// +optional
	RequestedPhysicalSizeKib int64 `json:"requestedPhysicalSizeKib,omitempty"`

	// allocatedKib is, for the qcow2 writer, how far into the LV its
	// image has written: the seed of the growth loop of the next attach
	// and the image's fill. The volume's allocatedKib is the LV's size,
	// what the pool has given up.
	// +kubebuilder:validation:Minimum=0
	// +optional
	AllocatedKib int64 `json:"allocatedKib,omitempty"`

	// waiting is, for qcow2, true when requests wait on this node's
	// standby device and ask for the image (docs/shared-lun-qcow2.md
	// 9.2). The controller moves writerNode to a node that reports it
	// once the writer reports that it gave the image up.
	// +optional
	Waiting bool `json:"waiting,omitempty"`

	// holder is, for qcow2, what the holders of this node's device hold
	// on it by QEMU's image locks (docs/shared-lun-qcow2.md 9.2, QN8).
	// Requests waiting on a node ask for the image only while its holder
	// has the write lock, unless the writer's holder takes no locks or
	// nothing holds the writer's device; a writer whose holder dropped
	// the write lock gives the image up. Empty when the node's qsd pod
	// does not read the locks.
	// +optional
	Holder ResourceSharedHolder `json:"holder,omitempty"`

	// forwardEndpoint is, for the qcow2 writer, the address a migration
	// target reads and writes through.
	// +kubebuilder:validation:MaxLength=512
	// +optional
	ForwardEndpoint string `json:"forwardEndpoint,omitempty"`

	// topID is, for qcow2, the id of the top that refreshedSizeKib,
	// requestedPhysicalSizeKib and allocatedKib were measured on; the
	// coordinator and the controller ignore them for any other top
	// (docs/shared-lun-snapshots.md S21). Empty for a volume without a
	// spec.top.
	// +kubebuilder:validation:MaxLength=8
	// +optional
	TopID string `json:"topID,omitempty"`

	// layers is, for the qcow2 writer, the growth of frozen layers it
	// writes: the base of an intermediate commit (8.2), apart from the
	// top's.
	// +kubebuilder:validation:MaxItems=4
	// +listType=map
	// +listMapKey=id
	// +optional
	Layers []ResourceSharedLayerStatus `json:"layers,omitempty"`

	// cut is, for the qcow2 writer, the end of the cut of the volume's
	// spec.cut (docs/shared-lun-snapshots.md S24, S44).
	// +optional
	Cut *ResourceSharedCut `json:"cut,omitempty"`

	// merge is, for the qcow2 writer, how the job of the volume's
	// spec.merge stands in its daemon (docs/shared-lun-snapshots.md
	// 8.2). The controller changes the chains only on a report of Done
	// for the volume's spec.merge at its current epoch.
	// +optional
	Merge *ResourceSharedMerge `json:"merge,omitempty"`
}

// ResourceSharedMergeState is how a merge job stands in the writer's
// daemon.
// +kubebuilder:validation:Enum=Running;Paused;Done;Failed
type ResourceSharedMergeState string

const (
	// ResourceSharedMergeRunning: the job runs.
	ResourceSharedMergeRunning ResourceSharedMergeState = "Running"
	// ResourceSharedMergePaused: the job is paused, while the consumer's
	// device is held for growth or until the LV it writes grew.
	ResourceSharedMergePaused ResourceSharedMergeState = "Paused"
	// ResourceSharedMergeDone: the job completed and the daemon's graph
	// lacks the merged layer; the record still has it until the
	// controller writes the result.
	ResourceSharedMergeDone ResourceSharedMergeState = "Done"
	// ResourceSharedMergeFailed: the job ended with an error; it is
	// started again later, from the beginning.
	ResourceSharedMergeFailed ResourceSharedMergeState = "Failed"
)

// ResourceSharedMerge is the writer's report of a merge job, by layer
// ids as the volume's spec.merge names it.
type ResourceSharedMerge struct {
	// kind is the merge's kind.
	// +required
	Kind SharedVolumeMergeKind `json:"kind"`

	// layer is the id of the layer merged away.
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{8}$`
	// +kubebuilder:validation:MaxLength=8
	// +required
	Layer string `json:"layer"`

	// into is the id of the layer whose content survives the merge.
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{8}$`
	// +kubebuilder:validation:MaxLength=8
	// +required
	Into string `json:"into"`

	// state is how the job stands.
	// +required
	State ResourceSharedMergeState `json:"state"`

	// message says why a job failed.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	Message string `json:"message,omitempty"`
}

// ResourceSharedCutResult is how a cut of a group snapshot ended.
// +kubebuilder:validation:Enum=Taken;Failed
type ResourceSharedCutResult string

const (
	// ResourceSharedCutTaken: every volume of the cut switched while all
	// were suspended, and each reads back the recorded graph.
	ResourceSharedCutTaken ResourceSharedCutResult = "Taken"
	// ResourceSharedCutFailed: the cut did not run, or its deadline
	// passed before every volume switched.
	ResourceSharedCutFailed ResourceSharedCutResult = "Failed"
)

// ResourceSharedCut is the writer's report of a cut.
type ResourceSharedCut struct {
	// id is the cut's id, spec.cut.id.
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{8,32}$`
	// +kubebuilder:validation:MaxLength=32
	// +required
	ID string `json:"id"`

	// result is how the cut ended.
	// +required
	Result ResourceSharedCutResult `json:"result"`

	// message says why a cut failed.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	Message string `json:"message,omitempty"`
}

// ResourceSharedLayerStatus is the growth of one frozen layer a writer
// writes.
type ResourceSharedLayerStatus struct {
	// id is the layer's id.
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{8}$`
	// +kubebuilder:validation:MaxLength=8
	// +required
	ID string `json:"id"`

	// requestedPhysicalSizeKib is the writer's growth request.
	// +kubebuilder:validation:Minimum=0
	// +optional
	RequestedPhysicalSizeKib int64 `json:"requestedPhysicalSizeKib,omitempty"`

	// allocatedKib is how far into the LV the image has written.
	// +kubebuilder:validation:Minimum=0
	// +optional
	AllocatedKib int64 `json:"allocatedKib,omitempty"`

	// refreshedSizeKib is the LV size the node's mapping has.
	// +kubebuilder:validation:Minimum=0
	// +optional
	RefreshedSizeKib int64 `json:"refreshedSizeKib,omitempty"`
}

// ResourceStatus is the observed state of a placed resource.
type ResourceStatus struct {
	// inUse is whether DRBD reports the resource as primary anywhere.
	// On a pool of a shared kind it is whether the node's device has a
	// non-zero open count.
	// +optional
	InUse bool `json:"inUse,omitempty"`

	// shared is the node's report about its attachment of each volume in
	// a pool of a shared kind (SHARED_LVM, SHARED_LVM_QCOW2), one entry per
	// volume number. Each epoch in an entry names the epoch of that
	// volume's SharedVolume.spec.attach the report answers; a report for
	// an older epoch confirms nothing (docs/shared-lun.md, 6.1).
	// +listType=map
	// +listMapKey=volumeNumber
	// +kubebuilder:validation:MaxItems=128
	// +optional
	Shared []ResourceSharedStatus `json:"shared,omitempty"`

	// drbdState is the current resource-level DRBD state reported by
	// `drbdsetup events2` — `UpToDate`, `Outdated`, `Connected`,
	// `Failed`, etc. Phase 10.2: written by the satellite via the
	// Status subresource so a concurrent Spec mutation
	// (auto-diskful, resize) can't clobber it.
	// +optional
	DrbdState string `json:"drbdState,omitempty"`

	// drbdNodeID is a read-only mirror of the authoritative
	// Spec.DRBDNodeID, kept so observers/REST/tests that still read
	// Status during the migration window don't break. The allocator
	// writes Spec.DRBDNodeID; the reconciler mirrors it here. nil
	// means not yet allocated.
	// +optional
	DRBDNodeID *int32 `json:"drbdNodeID,omitempty"`

	// drbdPort is a read-only mirror of the authoritative
	// Spec.DRBDPort (per-node listen port), kept so the REST DTO
	// (drbdLayerFromStatus → TCPPorts) and observers that still read
	// Status keep working during the migration window. The allocator
	// writes Spec.DRBDPort; the reconciler mirrors it here.
	// +optional
	DRBDPort *int32 `json:"drbdPort,omitempty"`

	// drbdMinor is a read-only mirror of the volume-0 minor now
	// living authoritatively on
	// ResourceDefinition.Spec.VolumeDefinitions[0].DRBDMinor. Kept so
	// the cluster-wide taken-set scan and observers that still read
	// Status keep working during the migration window.
	// +optional
	DRBDMinor *int32 `json:"drbdMinor,omitempty"`

	// metadataPeerSlots is the peer-slot count the replica's DRBD
	// metadata holds, read once from its superblock by the satellite.
	// A grow sizes the metadata for it, so the device stays at the
	// definition. A replica created before blockstor recorded counts,
	// by blockstor with 15 or by LINSTOR with its definition's count,
	// 7 by default, when it was adopted, gets it as spec.peerSlots
	// from the controller, never a guess.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=31
	MetadataPeerSlots *int32 `json:"metadataPeerSlots,omitempty"`

	// volumes is the per-volume runtime state reported by the satellite.
	// +listType=map
	// +listMapKey=volumeNumber
	// +optional
	Volumes []ResourceVolumeStatus `json:"volumes,omitempty"`

	// connections is the per-peer DRBD connection state observed by the
	// satellite (from `drbdsetup events2` / `drbdsetup status`). The
	// Python `linstor r list --faulty` reads this through the REST
	// `layer_object.drbd.connections` map — without it, the CLI cannot
	// distinguish a healthy three-peer mesh from one with a broken
	// connection. Keyed by peer node name.
	// +listType=map
	// +listMapKey=peerNodeName
	// +optional
	Connections []ResourceConnectionStatus `json:"connections,omitempty"`

	// satelliteIncarnation is the node's status.satelliteIncarnation of
	// the satellite process that wrote the runtime state above. Written
	// by the satellite observer with that state; do not hand-set.
	// +optional
	SatelliteIncarnation string `json:"satelliteIncarnation,omitempty"`

	// conditions represent the current state of the Resource.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// role is the kernel-reported DRBD-9 role on this node, parsed
	// from the `role:` token in `drbdsetup events2` resource frames.
	// Values mirror the DRBD-9 enum: `Primary` (open for write),
	// `Secondary` (replication-only), `Unknown` (transient — kernel
	// just attached, has not yet picked a role). Per-replica, in
	// contrast to the cluster-wide `inUse` bool: a 3-replica RD has
	// up to one Primary and two Secondaries, all on different nodes.
	// ~15 e2e tests `grep role:` from `drbdsetup status`; surfacing
	// it on Status lets them switch to a k8s-native read.
	// +optional
	Role string `json:"role,omitempty"`

	// suspended is the kernel-reported reason for I/O suspension on
	// this replica, parsed from the `suspended:` token in
	// `drbdsetup events2` resource frames. Values mirror the DRBD-9
	// enum: `No` (I/O serves normally), `Quorum` (quorum lost,
	// `on-no-quorum=suspend-io` blocked the I/O queue), `User`
	// (`drbdadm suspend-io` issued by operator), `NoData` (no
	// UpToDate replica reachable, kernel is waiting for one),
	// `Fencing` (resource-and-stonith fencing handler running).
	// Paired with the per-volume `quorum` field for quorum-loss
	// recovery tests — 3 e2e tests need this to distinguish a
	// recoverable quorum suspend from a user/fencing suspend.
	// +optional
	Suspended string `json:"suspended,omitempty"`

	// promotionScore is the kernel-reported DRBD-9 promotion score of
	// this replica, parsed from the `promotion_score:` token in
	// `drbdsetup events2` resource frames. Upstream LINSTOR publishes
	// it as `layer_object.drbd.promotion_score`, and linstor-csi
	// reports a volume abnormal on every node whose score is 0 or
	// missing. Unset until the satellite has observed the resource.
	// +optional
	PromotionScore *int32 `json:"promotionScore,omitempty"`

	// mayPromote is the kernel-reported DRBD-9 `may_promote:` flag
	// from the same frames, published upstream as
	// `layer_object.drbd.may_promote`. Unset until observed.
	// +optional
	MayPromote *bool `json:"mayPromote,omitempty"`

	// toggleDiskRetries counts how many times the satellite
	// reconciler has failed mid-conversion while running the
	// diskless→diskful chain (storage carve → drbdmeta create-md
	// → drbdadm up → initial-sync). Upstream LINSTOR exposes the
	// same counter under `Resource.toggle_disk_retries` so
	// operators can spot a permanently-stuck conversion via
	// `linstor r l`. Bug 39.
	//
	// Reset to 0 when the conversion succeeds (Resource reaches
	// the diskful steady-state) or when a cancel completes via
	// `Spec.ToggleDiskCancel`. The reconciler does NOT impose a
	// hard cap — the bound is policy that lives in the controller
	// layer (today the legacy backoff cap of 10 attempts) and is
	// surfaced via a `ToggleDiskFailed` condition once exceeded.
	// +optional
	ToggleDiskRetries int32 `json:"toggleDiskRetries,omitempty"`

	// deletedVolumes is this replica's confirmation of volume definition
	// deletes: the satellite lists a volume here once it has removed the
	// volume from DRBD and deleted its storage, because its volume
	// definition is flagged DELETE. The controller removes the volume
	// definition once every replica of the definition lists it with the
	// same deleteID. The satellite drops an entry once its volume
	// definition is gone. Empty on a satellite that predates volume
	// definition deletes, which therefore holds the definition until it is
	// upgraded rather than having its volume skipped.
	// +listType=map
	// +listMapKey=volumeNumber
	// +optional
	DeletedVolumes []DeletedVolumeStatus `json:"deletedVolumes,omitempty"`

	// applyFailure is the error of the satellite's last apply pass on
	// this replica, with the volume sizes that pass was applying. The
	// satellite sets it when a pass fails and removes it when one
	// succeeds. A resize that waits for this replica to grow ends with
	// this error instead of waiting for a pass that keeps failing, as
	// LINSTOR returns its satellite's error.
	// +optional
	ApplyFailure *ResourceApplyFailure `json:"applyFailure,omitempty"`
}

// DeletedVolumeStatus is one replica's confirmation that it deleted the
// volume of a volume definition flagged DELETE.
type DeletedVolumeStatus struct {
	// volumeNumber is the deleted volume's number.
	VolumeNumber int32 `json:"volumeNumber"`

	// deleteID is the deleteID of the volume definition the satellite
	// acted on.
	// +optional
	// +kubebuilder:validation:MaxLength=64
	DeleteID string `json:"deleteID,omitempty"`
}

// ResourceApplyFailure is the error of a failed satellite apply pass.
// +structType=atomic
type ResourceApplyFailure struct {
	// message is the error the pass failed with.
	Message string `json:"message"`

	// volumes lists the definition size of each volume the failed pass
	// was applying.
	// +optional
	Volumes []ResourceApplyFailureVolume `json:"volumes,omitempty"`
}

// ResourceApplyFailureVolume is the size one volume had in a failed pass.
type ResourceApplyFailureVolume struct {
	// volumeNumber is the volume's number in the definition.
	VolumeNumber int32 `json:"volumeNumber"`

	// sizeKib is the volume definition size the pass was applying.
	SizeKib int64 `json:"sizeKib"`
}

// ResourceConnectionStatus is the state of one DRBD peer connection
// from this replica's point of view. Maps 1:1 to upstream LINSTOR's
// `DrbdConnection` REST shape — the Python CLI walks the `connected`
// flag to color the Conns column red on `linstor r list`.
type ResourceConnectionStatus struct {
	// peerNodeName is the name of the peer Resource (and the node
	// it lives on — Resource names are RD.node).
	PeerNodeName string `json:"peerNodeName"`
	// connected is true iff DRBD reports the connection as
	// `Connected` (handshake complete, replication active).
	// +optional
	Connected bool `json:"connected,omitempty"`
	// message is the human-readable DRBD connection state
	// (`Connected`, `StandAlone`, `BrokenPipe`, `NetworkFailure`,
	// `Connecting`, `Timeout`, etc.) as reported by `drbdsetup
	// events2`. Populated even when Connected — useful for
	// surfacing transitional states.
	// +optional
	Message string `json:"message,omitempty"`

	// replicationState is the DRBD-9 replication state for this
	// peer reported by `drbdsetup events2 --statistics` peer-
	// device frames: Established / SyncSource / SyncTarget /
	// PausedSync* / VerifyS / VerifyT / Ahead / Behind / Off /
	// WFBitMap* / WFSyncUUID / StartingSyncS / StartingSyncT. The
	// Python CLI's `linstor v l` Repl column reads this.
	// +optional
	ReplicationState string `json:"replicationState,omitempty"`

	// peerDrbdNodeId is the DRBD-9 node-id assigned to the peer in
	// this resource's connection table. Read from `drbdsetup
	// events2` connection-frame `peer-node-id` field. Six e2e
	// tests today parse this value out of `drbdsetup status
	// --verbose` adjacent to the peer-name — surfacing it on
	// Status lets them switch to a k8s-native read. The peer's
	// own Resource CRD also carries this number under
	// `Status.DRBDNodeID`, so callers with the atomic-view luxury
	// can cross-check; the field is retained here for ergonomics
	// when only the local Resource is in hand.
	// +optional
	PeerDRBDNodeID *int32 `json:"peerDRBDNodeID,omitempty"`

	// peerVolumes is the peer's view of each volume's disk state
	// on this connection — read from `drbdsetup events2
	// --statistics` peer-device frames' `peer-disk:<state>` token.
	// Important under network-partition: the local replica's
	// `Status.Volumes[i].DiskState` (UpToDate from this node's
	// kernel) and the peer's view of the same volume
	// (`DUnknown` from the peer's kernel) diverge. The
	// state-standalone-partition.sh and network-partition.sh
	// e2e tests assert against this divergence; without
	// peerVolumes they shell into the satellite and grep
	// drbdsetup. Keyed by volumeNumber.
	// +optional
	// +listType=map
	// +listMapKey=volumeNumber
	PeerVolumes []PeerVolumeStatus `json:"peerVolumes,omitempty" patchMergeKey:"volumeNumber" patchStrategy:"merge"`
}

// PeerVolumeStatus is the per-volume slice of a peer's view of one
// connection: what the peer's kernel reports its replica's disk_state
// to be. Distinct from the local-side `ResourceVolumeStatus.DiskState`
// because under network-partition the two views diverge (local says
// UpToDate, peer says DUnknown / Outdated). 8 e2e partition tests
// parse this token out of `drbdsetup status --verbose`; the field
// gives them a kubectl-native substitute.
type PeerVolumeStatus struct {
	// volumeNumber is the DRBD-9 volume number this peer-view entry
	// describes. Matches the parent
	// `ResourceDefinition.Spec.VolumeDefinitions[].VolumeNumber`.
	VolumeNumber int32 `json:"volumeNumber"`

	// peerDiskState is the peer's DRBD-9 disk_state for this volume
	// — `UpToDate`, `Outdated`, `Inconsistent`, `Diskless`, or
	// `DUnknown` (the local kernel cannot determine the peer's
	// disk state, typical under partition). Mirrors the
	// `peer-disk:<state>` token in `drbdsetup events2
	// --statistics` peer-device frames.
	// +optional
	PeerDiskState string `json:"peerDiskState,omitempty"`

	// done is the progress of the resync running with this peer, as
	// the `done:<percent>` token of the peer-device frame carries it
	// ("50.31"). DRBD measures it against that resync's own total,
	// not the volume size, and prints it only while a resync with
	// this peer runs; empty otherwise. It is what LINSTOR reports as
	// the peer's `done_percentage` and renders in `SyncTarget(NN%)`.
	// A string because a CRD has no portable float type.
	// +optional
	Done string `json:"done,omitempty"`

	// replicationState is this volume's DRBD-9 replication state with
	// this peer, the `replication:<state>` token of the volume's own
	// peer-device frame. DRBD keeps it per peer and per volume, and
	// so does LINSTOR (DrbdVolume.volReplState); the connection-level
	// `replicationState` is whichever volume's frame came last. It is
	// what `done` belongs to: a two-volume resource can have one
	// volume in SyncTarget and the other Established or PausedSyncT
	// on the same connection.
	// +optional
	ReplicationState string `json:"replicationState,omitempty"`
}

// ResourceVolumeStatus is the runtime state of one volume of a Resource.
type ResourceVolumeStatus struct {
	VolumeNumber int32 `json:"volumeNumber"`
	// +optional
	StoragePool string `json:"storagePool,omitempty"`
	// +optional
	DevicePath string `json:"devicePath,omitempty"`
	// +optional
	AllocatedKib int64 `json:"allocatedKib,omitempty"`
	// +optional
	UsableKib int64 `json:"usableKib,omitempty"`
	// +optional
	DiskState string `json:"diskState,omitempty"`

	// appliedSizeKib is the volume definition size this replica has
	// finished applying: the satellite writes it after a pass in which
	// every layer, the backing volume, LUKS and `drbdadm resize`,
	// succeeded at that size and the device the consumer sees reads at
	// least that size. A grow is complete once every diskful replica
	// reports the new size here. The last replica to grow its
	// backing runs its `drbdadm resize` after all the others have
	// grown theirs, and DRBD commits a resize on every connected peer
	// before the command returns, so at that point the device has the
	// new size wherever it is attached. The REST API answers a resize
	// only then, as LINSTOR does, and the satellite reruns
	// `drbdadm resize` while this lags the definition. Unset until
	// the first such pass.
	// +optional
	AppliedSizeKib int64 `json:"appliedSizeKib,omitempty"`

	// currentGi is the DRBD-9 current generation identifier reported
	// by `drbdsetup events2` for this replica's local volume. The
	// controller reads it when adding a new replica to skip the full
	// initial-sync: pre-seeding the new metadata block with this GI
	// makes DRBD's GI handshake see the new peer as already-in-sync,
	// turning hours of resync on multi-TiB volumes into instant.
	// Updated by the satellite-side observer; never set in Spec.
	// +optional
	CurrentGI string `json:"currentGI,omitempty"`

	// historyGi carries the historical GI chain (DRBD keeps 3-4
	// previous generations). Useful for split-brain forensics and
	// cluster-state UI; may be elided when we run tight on Status
	// budget. Order is newest-first.
	// +optional
	HistoryGI []string `json:"historyGI,omitempty"`

	// outOfSyncKib is the largest out-of-sync count over this
	// volume's peers, as `drbdsetup events2 --statistics` peer-device
	// frames report it. 0 means in sync with every peer. It is not a
	// resync progress once the replica has more than one peer: the
	// progress is connections[].peerVolumes[].done.
	//
	// While the volume is UpToDate and no peer resyncs with this
	// replica, a change that keeps the count non-zero can reach the
	// status up to 5 minutes late. A change to or from 0, and any
	// change during a resync, is written at once.
	// +optional
	OutOfSyncKib int64 `json:"outOfSyncKib,omitempty"`

	// quorum reports the DRBD-9 kernel's per-volume quorum view
	// from the `quorum:yes|no` field in events2 `device` frames.
	// true means the local replica has quorum and may serve I/O;
	// false means the kernel has marked the volume quorum-lost
	// (writes block / fail-fast depending on `on-no-quorum`
	// policy). Per-volume is finer-grained than the node-wide
	// `drbd.linbit.com/lost-quorum` Kubernetes taint: a node with
	// quorum on one RD and no-quorum on another surfaces both
	// states correctly. The CSI plugin's quorum-aware mount path
	// (refusing to mount a no-quorum volume) reads this signal.
	// +optional
	Quorum bool `json:"quorum,omitempty"`

	// deviceSizeKib is the size of this replica's DRBD device in KiB,
	// the `size:` token of `drbdsetup events2 --statistics --full`
	// device frames, read again from sysfs every few seconds because
	// an online resize does not reliably bring a frame. A diskless
	// replica reports the size its peers
	// agreed on. The controller hands the largest size any replica
	// reports to a replica that is getting a new lower disk, which
	// must hold at least that much: the kernel refuses to attach a
	// disk smaller than the device, and a volume adopted from LINSTOR
	// can be a few KiB larger than its definition.
	// +optional
	DeviceSizeKib int64 `json:"deviceSizeKib,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:validation:XValidation:rule="oldSelf.hasValue() || self.metadata.name.lowerAscii() == (self.spec.resourceDefinitionName + '.' + self.spec.nodeName).lowerAscii()",message="metadata.name must equal <spec.resourceDefinitionName>.<spec.nodeName> (case-insensitive)",optionalOldSelf=true
// Server-side field selectors. Without these the API server refuses a
// selector on these paths outright, which is the failure mode we want: a
// selector that silently returned a subset is the Bug 038 shape, where a
// partial-but-correct answer hid the replicas an operator applied by hand.
// +kubebuilder:selectablefield:JSONPath=`.spec.nodeName`
// +kubebuilder:selectablefield:JSONPath=`.spec.resourceDefinitionName`
// +kubebuilder:printcolumn:name="Definition",type=string,JSONPath=`.spec.resourceDefinitionName`
// +kubebuilder:printcolumn:name="Node",type=string,JSONPath=`.spec.nodeName`
// +kubebuilder:printcolumn:name="Pool",type=string,JSONPath=`.spec.storagePool`
// +kubebuilder:printcolumn:name="Node-ID",type=integer,JSONPath=`.spec.drbdNodeID`
// +kubebuilder:printcolumn:name="Port",type=integer,JSONPath=`.spec.drbdPort`
// +kubebuilder:printcolumn:name="State",type=string,JSONPath=`.status.drbdState`
// +kubebuilder:printcolumn:name="In-Use",type=boolean,JSONPath=`.status.inUse`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// Resource is the Schema for the resources API.
//
// The CEL rule above enforces the cluster-wide naming convention every
// node-bound CRD in the project follows: `metadata.name == <rd>.<node>`.
// Keeping the composite key encoded in the name lets operators grep for
// `<node>.` across kinds (Resource, Snapshot, StoragePool) and find every
// resource bound to one satellite at once.
//
// BUG-047: the comparison is case-INSENSITIVE (.lowerAscii() on both
// sides), mirroring StoragePool. LINSTOR identifiers are case-insensitive
// and the k8s store's Name() helper lowercases metadata.name, while
// spec.resourceDefinitionName preserves the caller's original case. With
// an uppercase RD name (e.g. csi-sanity's `…BA880D4F…`) a case-SENSITIVE
// rule rejected the Resource create with "must equal" even though the
// names address the same object. lowerAscii() on both sides keeps the
// `<rd>.<node>` convention intact while tolerating case differences.
type Resource struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of Resource
	// +required
	Spec ResourceSpec `json:"spec"`

	// status defines the observed state of Resource
	// +optional
	Status ResourceStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ResourceList contains a list of Resource
type ResourceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Resource `json:"items"`
}

// PeerSlotsPredateRecord reports a replica that got its DRBD node id
// before blockstor recorded its peer slots: its metadata was created by a
// blockstor that kept no count, with 15, or by LINSTOR, with the count of
// its definition there, and only its superblock says which
// (Status.MetadataPeerSlots). A new replica gets its count in the same
// write as its node id, so it never has one without the other.
func (r *Resource) PeerSlotsPredateRecord() bool {
	return r.Spec.PeerSlots == nil && (r.Spec.DRBDNodeID != nil || r.Status.DRBDNodeID != nil)
}

func init() {
	SchemeBuilder.Register(&Resource{}, &ResourceList{})
}
