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

// SharedSpaceReservationsMode says whether a shared space uses the
// LUN's persistent reservations to fence nodes (docs/shared-lun.md 9.6).
// +kubebuilder:validation:Enum=Auto;Disabled
type SharedSpaceReservationsMode string

const (
	// SharedSpaceReservationsAuto probes the LUN and fences with a
	// persistent reservation when it supports one.
	SharedSpaceReservationsAuto SharedSpaceReservationsMode = "Auto"
	// SharedSpaceReservationsDisabled never uses reservations: the API
	// lock only, for a target whose implementation misbehaves.
	SharedSpaceReservationsDisabled SharedSpaceReservationsMode = "Disabled"
)

// SharedSpaceReservationsState is the level a shared space's lock runs
// at (9.2).
// +kubebuilder:validation:Enum=Enabling;Enabled;Unsupported;Disabled
type SharedSpaceReservationsState string

const (
	// SharedSpaceReservationsEnabling: the read-only probe found
	// persistent reservations; the members register their keys, and the
	// reservation is taken once the coordinator and every node that maps
	// an LV of the space are registered. Nobody is fenced yet.
	SharedSpaceReservationsEnabling SharedSpaceReservationsState = "Enabling"
	// SharedSpaceReservationsEnabled: a reservation of type Write
	// Exclusive - All Registrants is held and nodes are fenced by a
	// preempt of their key.
	SharedSpaceReservationsEnabled SharedSpaceReservationsState = "Enabled"
	// SharedSpaceReservationsUnsupported: the probe found no usable
	// reservations; the API lock only.
	SharedSpaceReservationsUnsupported SharedSpaceReservationsState = "Unsupported"
	// SharedSpaceReservationsStateDisabled: spec.reservations is
	// Disabled; the API lock only.
	SharedSpaceReservationsStateDisabled SharedSpaceReservationsState = "Disabled"
)

// SharedSpaceNodeReservationState is what is observed of one member
// node's key on the LUN (D43).
// +kubebuilder:validation:Enum=Registered;Fenced;Unregistered
type SharedSpaceNodeReservationState string

const (
	// SharedSpaceNodeRegistered: the node's satellite registered its
	// key of keyEpoch through its path and found it there on its last
	// check.
	SharedSpaceNodeRegistered SharedSpaceNodeReservationState = "Registered"
	// SharedSpaceNodeFenced: the node's member entry in spec is fenced
	// and the coordinator is preempting its keys; preempted says when it
	// verified that they are gone (D45).
	SharedSpaceNodeFenced SharedSpaceNodeReservationState = "Fenced"
	// SharedSpaceNodeUnregistered: the node's key of keyEpoch is not
	// registered; reason says why.
	SharedSpaceNodeUnregistered SharedSpaceNodeReservationState = "Unregistered"
)

// SharedSpaceNodeDevice is how a member node reaches the LUN, as its
// satellite last saw it (D52).
// +kubebuilder:validation:Enum=SinglePath;Multipath
type SharedSpaceNodeDevice string

const (
	// SharedSpaceNodeSinglePath: one path, no device-mapper map.
	SharedSpaceNodeSinglePath SharedSpaceNodeDevice = "SinglePath"
	// SharedSpaceNodeMultipath: a multipath map, whose paths the node
	// registers one by one; a fence of such a node settles before it is
	// recorded.
	SharedSpaceNodeMultipath SharedSpaceNodeDevice = "Multipath"
)

// Annotations and conditions of a SharedSpace (docs/shared-lun.md 4.3, 5.2).
const (
	// SharedSpaceAdoptNodeAnnotation names the node whose view of a VG
	// created by hand the SharedSpace is filled from (`sp create` with no
	// SharedSpace yet).
	SharedSpaceAdoptNodeAnnotation = "blockstor.org/adopt-node"

	// SharedSpaceConditionInitialized is True once vgUUID and pvUUIDs
	// are recorded.
	SharedSpaceConditionInitialized = "Initialized"
	// SharedSpaceConditionCoordinatorReady is True while a coordinator
	// holds the Lease and may write.
	SharedSpaceConditionCoordinatorReady = "CoordinatorReady"
	// SharedSpaceConditionMetadataConsistent is False when the on-disk
	// metadata differs from what the last coordinator wrote; nobody
	// writes until it is True again (5.2).
	SharedSpaceConditionMetadataConsistent = "MetadataConsistent"
	// SharedSpaceConditionReservations is True while the space's
	// reservation is held and enforced (9.6).
	SharedSpaceConditionReservations = "Reservations"
	// SharedSpaceReasonProbeRetrying is the Reservations reason while the
	// device could not be read; the probe runs again.
	SharedSpaceReasonProbeRetrying = "ProbeRetrying"
	// SharedSpaceConditionGrowthStarved is True while the volume group
	// has less free space than the qcow2 volumes of the space ask for
	// (docs/shared-lun-qcow2.md 10).
	SharedSpaceConditionGrowthStarved = "GrowthStarved"
	// SharedSpaceConditionQcow2PolicyFits is False while the volume
	// group is smaller than the LV the smallest qcow2 volume starts with
	// under spec.qcow2 (docs/shared-lun-qcow2.md 4.2, 4.3): no qcow2
	// volume can be created in the space.
	SharedSpaceConditionQcow2PolicyFits = "Qcow2PolicyFits"
	// SharedSpaceConditionTeardown is set once the space is being
	// removed (D61): False with reason Referenced while a pool or a
	// volume still names it, Unknown with reason TearingDown while its
	// members remove their state.
	SharedSpaceConditionTeardown = "Teardown"

	// SharedSpaceFinalizer holds a SharedSpace until its members removed
	// what blockstor keeps for it: their reservation keys on the LUN,
	// the coordinator's Lease, the metadata copies on the nodes and the
	// node properties (D61). The controller adds it to every space.
	SharedSpaceFinalizer = "blockstor.org/shared-space"
)

// SharedSpaceThick is the policy for thick volumes of a shared space.
type SharedSpaceThick struct {
	// zeroOnCreate zeroes a new thick LV before it is handed out, so a
	// consumer cannot read what an earlier volume left on its extents.
	// +optional
	ZeroOnCreate bool `json:"zeroOnCreate,omitempty"`
}

// SharedSpaceQcow2 is the growth policy for the qcow2 volumes of a
// shared space (docs/shared-lun-qcow2.md 7). The defaults are oVirt's
// (vdsm): a fixed step of 2560 MiB, asked for when less than 2048 MiB
// is free. Widening the step range lets the step follow the write rate.
// +kubebuilder:validation:XValidation:rule="self.suspendBelowMiB < self.extendBelowMiB",message="suspendBelowMiB must be below extendBelowMiB, or a volume is suspended before it asks for space"
// +kubebuilder:validation:XValidation:rule="self.minExtendStepMiB <= self.maxExtendStepMiB",message="minExtendStepMiB must not exceed maxExtendStepMiB"
type SharedSpaceQcow2 struct {
	// extendBelowMiB is the free space above the highest written offset
	// below which the writer asks for an extension. The first mark.
	// +kubebuilder:default=2048
	// +kubebuilder:validation:Minimum=1
	// +optional
	ExtendBelowMiB int64 `json:"extendBelowMiB,omitempty"`

	// suspendBelowMiB is the free space below which the consumer's
	// device is suspended until the extension arrives. The second mark;
	// it must exceed what can be in flight below the device.
	// +kubebuilder:default=1024
	// +kubebuilder:validation:Minimum=64
	// +optional
	SuspendBelowMiB int64 `json:"suspendBelowMiB,omitempty"`

	// minExtendStepMiB is the smallest step an extension adds beyond
	// the first mark.
	// +kubebuilder:default=2560
	// +kubebuilder:validation:Minimum=1
	// +optional
	MinExtendStepMiB int64 `json:"minExtendStepMiB,omitempty"`

	// maxExtendStepMiB is the largest step. Equal to minExtendStepMiB,
	// the default, the step is fixed and the write rate is not used.
	// +kubebuilder:default=2560
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxExtendStepMiB int64 `json:"maxExtendStepMiB,omitempty"`

	// extendHorizonSeconds is how many seconds of writes at the current
	// rate one extension is meant to cover, within the step bounds.
	// +kubebuilder:default=60
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=3600
	// +optional
	ExtendHorizonSeconds int64 `json:"extendHorizonSeconds,omitempty"`

	// growthReservePercent is the share of the volume group that new
	// volumes of the space may not take while qcow2 volumes below their
	// cap exist, so that those can still grow. Off (0) by default: like
	// LVM_THIN in LINSTOR, the pool is governed by the oversubscription
	// ratios alone.
	// +kubebuilder:default=0
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=90
	// +optional
	GrowthReservePercent int32 `json:"growthReservePercent,omitempty"`
}

// SharedSpaceMember is the fence decision about one node of a shared
// space (D51).
// +kubebuilder:validation:XValidation:rule="!(has(self.preempted) && self.preempted) || (has(self.fenced) && self.fenced)",message="only a fenced member can be preempted"
type SharedSpaceMember struct {
	// node is the member node.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Node string `json:"node"`

	// keyEpoch is the epoch the node's reservation key is derived from
	// (D43). It rises when the node is admitted again after a fence and
	// when its registration was lost.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=16777215
	// +required
	KeyEpoch int64 `json:"keyEpoch"`

	// fenced is set on evidence that the node is dead (9.2). The
	// coordinator then preempts every key of the node, and the node's
	// volumes go elsewhere only after it verified that.
	// +optional
	Fenced bool `json:"fenced,omitempty"`

	// evidence is the statement the fence acted on.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	Evidence string `json:"evidence,omitempty"`

	// preempted records that the coordinator verified the preempt of
	// every key of the fenced node at this epoch; only then do the
	// node's volumes go elsewhere. The controller copies it from the
	// coordinator's report, so a lost status does not lose it. It is
	// cleared only together with a higher epoch.
	// +optional
	Preempted bool `json:"preempted,omitempty"`
}

// SharedSpaceSpec is the desired state of a shared space: one LVM
// volume group on a block device several nodes see at once.
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.members) || (has(self.members) && oldSelf.members.all(o, self.members.exists(n, n.node == o.node && n.keyEpoch >= o.keyEpoch && (!(has(o.fenced) && o.fenced) || (has(n.fenced) && n.fenced) || n.keyEpoch > o.keyEpoch) && (!(has(o.preempted) && o.preempted) || (has(n.preempted) && n.preempted) || n.keyEpoch > o.keyEpoch))))",message="a member cannot be removed, its keyEpoch cannot go down, and fenced or preempted is cleared only with a higher keyEpoch"
// +kubebuilder:validation:XValidation:rule="!(has(oldSelf.reservationsEnforced) && oldSelf.reservationsEnforced) || (has(self.reservationsEnforced) && self.reservationsEnforced) || (has(self.reservations) && self.reservations == 'Disabled')",message="reservationsEnforced is cleared only when reservations is Disabled"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.lost) || (has(self.lost) && self.lost == oldSelf.lost)",message="lost is set once and never cleared or changed (docs/storage-pool-lost.md)"
type SharedSpaceSpec struct {
	// vgName is the volume group on the shared device. It names the VG
	// on every node of the space and cannot change.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=127
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="vgName is immutable"
	// +required
	VGName string `json:"vgName"`

	// reservations is Auto to fence nodes with the LUN's persistent
	// reservations when it supports them, or Disabled.
	// +kubebuilder:default=Auto
	// +optional
	Reservations SharedSpaceReservationsMode `json:"reservations,omitempty"`

	// members is the fence decision about each node that ever had a pool
	// of the space (D51): the epoch of its reservation key and whether
	// it is fenced. Only the controller writes it; satellites register a
	// key only for a member entry that is not fenced, at its epoch. An
	// entry is never removed, its epoch never goes down, and fenced is
	// cleared only together with a higher epoch.
	// +kubebuilder:validation:MaxItems=256
	// +listType=map
	// +listMapKey=node
	// +optional
	Members []SharedSpaceMember `json:"members,omitempty"`

	// reservationsEnforced records that the space reached Enabled: its
	// reservation is held and nodes write only with a registered key.
	// The controller sets it from the coordinator's report and clears it
	// only when reservations is Disabled, so a lost status does not make
	// the space trust the API alone again (9.6).
	// +optional
	ReservationsEnforced bool `json:"reservationsEnforced,omitempty"`

	// targetDrainSeconds is the least a fence of a node waits after its
	// keys were preempted before its volumes are released (D57): the
	// target may still complete writes of the node that it accepted
	// before the preempt, as LIO does. Unset is 30 s, the initiator's
	// default SCSI command timeout; raise it for a target whose backstore
	// can hold a write longer.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=3600
	// +optional
	TargetDrainSeconds int32 `json:"targetDrainSeconds,omitempty"`

	// thick is the policy for thick volumes.
	// +optional
	Thick SharedSpaceThick `json:"thick,omitzero"`

	// lost records that the space's storage was declared lost with
	// `sp lost` on one of its pools (docs/storage-pool-lost.md 4.2).
	// Only the REST handler of that call sets it; once set it never
	// changes.
	// +optional
	Lost *StorageLost `json:"lost,omitempty"`

	// qcow2 is the growth policy for qcow2 volumes.
	// +kubebuilder:default={extendBelowMiB: 2048, suspendBelowMiB: 1024, minExtendStepMiB: 2560, maxExtendStepMiB: 2560, extendHorizonSeconds: 60, growthReservePercent: 0}
	// +optional
	Qcow2 SharedSpaceQcow2 `json:"qcow2,omitzero"`
}

// SharedSpaceCoordinator names the satellite that may have a VG metadata
// command in progress.
type SharedSpaceCoordinator struct {
	// node is the coordinator's node. Set before its first metadata
	// command, cleared on a clean step-down or on fence evidence.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Node string `json:"node,omitempty"`

	// since is when that node took the role.
	// +optional
	Since *metav1.Time `json:"since,omitempty"`
}

// SharedSpaceNodeReservation is what is observed of one member node's
// key (D43). The node's satellite writes Registered and Unregistered for
// the epoch of its member entry; the coordinator writes Fenced and
// preempted. The decision itself is spec.members.
type SharedSpaceNodeReservation struct {
	// node is the member node.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Node string `json:"node"`

	// state is Registered, Fenced or Unregistered.
	// +required
	State SharedSpaceNodeReservationState `json:"state"`

	// keyEpoch is the member epoch this observation is about.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=16777215
	// +required
	KeyEpoch int64 `json:"keyEpoch"`

	// preempted is set on a Fenced entry once the coordinator's preempt
	// and abort of the node's keys returned GOOD and every key of the
	// node is gone from the LUN while the reservation is held: from then
	// on the node's writes are refused, and the controller releases its
	// volumes (D45).
	// +optional
	Preempted bool `json:"preempted,omitempty"`

	// reason says why the node is not registered, when it is not.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	Reason string `json:"reason,omitempty"`

	// checkFailing says why the node's registration checks reached no
	// decision (a path failure, an I/O error) for several passes in a
	// row; the registration is kept and the check is repeated on the
	// next pass. Empty once a check answered.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	CheckFailing string `json:"checkFailing,omitempty"`

	// checkStuck is set once the checks have reached no decision for a
	// long streak: the registration is still kept, but the node is no
	// longer offered for new volumes of the space. Cleared with
	// checkFailing.
	// +optional
	CheckStuck bool `json:"checkStuck,omitempty"`

	// conflictsUnwatched says why the node's satellite cannot read the
	// kernel log for reservation conflicts (dmesg_restrict, no
	// CAP_SYSLOG); a lost registration is then found only by the
	// periodic check. Empty while the log is watched.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	ConflictsUnwatched string `json:"conflictsUnwatched,omitempty"`

	// settling is set on a Fenced entry while the coordinator waits,
	// after the node's keys were preempted, before it records the fence
	// as preempted (D52, D57); reason says until when.
	// +optional
	Settling bool `json:"settling,omitempty"`

	// device is how the node reaches the LUN, as its satellite last
	// reported: SinglePath or Multipath. Unset until it reported; a
	// fence of a node not reported SinglePath waits longer than the
	// target drain before it is recorded (D52, D57).
	// +optional
	Device SharedSpaceNodeDevice `json:"device,omitempty"`

	// pathCommandBoundSeconds is, for a node on a multipath map, how long
	// a reservation command sent to one of its paths can still reach the
	// target: the largest, over the map's paths, of the transport's
	// recovery time (iSCSI recovery_tmo, FC fast_io_fail_tmo or
	// dev_loss_tmo) plus the SCSI command and error-handler timeouts.
	// Unset when not known; the coordinator then waits its longest
	// settle (D52).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=86400
	// +optional
	PathCommandBoundSeconds int32 `json:"pathCommandBoundSeconds,omitempty"`
}

// SharedSpaceTeardownNode is one member's report on the removal of its
// state for a space being removed (D61), written by its satellite.
type SharedSpaceTeardownNode struct {
	// node is the member node.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Node string `json:"node"`

	// done is set once the node removed its keys from the LUN, or found
	// none it could remove, its metadata copies and its other state of
	// the space.
	// +optional
	Done bool `json:"done,omitempty"`

	// leftBehind names what the node could not remove: keys of its
	// prefix held by nexuses it no longer uses, or a reservation it
	// could not release. Empty when nothing was left.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	LeftBehind string `json:"leftBehind,omitempty"`

	// reason says why the node is not done yet (a device that cannot be
	// resolved, a command that failed); it tries again on its next pass.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	Reason string `json:"reason,omitempty"`
}

// SharedSpaceTeardown is the removal of a space whose last pool is gone
// (D61).
type SharedSpaceTeardown struct {
	// since is when the controller found the space being deleted with no
	// pool and no volume left and asked its members to remove their
	// state. Members act only once it is set.
	// +optional
	Since *metav1.Time `json:"since,omitempty"`

	// nodes are the members' reports.
	// +kubebuilder:validation:MaxItems=256
	// +listType=map
	// +listMapKey=node
	// +optional
	Nodes []SharedSpaceTeardownNode `json:"nodes,omitempty"`
}

// SharedSpaceReservations is the state of the space's persistent
// reservation (9.6).
type SharedSpaceReservations struct {
	// state is Enabling, Enabled, Unsupported or Disabled.
	// +optional
	State SharedSpaceReservationsState `json:"state,omitempty"`

	// persistThroughPowerLoss is true when the target reports that the
	// reservation survives its restart (PTPL_A).
	// +optional
	PersistThroughPowerLoss bool `json:"persistThroughPowerLoss,omitempty"`

	// reason explains the state.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	Reason string `json:"reason,omitempty"`

	// probedBy is the coordinator node that last set the state to
	// Unsupported; another coordinator probes again.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ProbedBy string `json:"probedBy,omitempty"`

	// probedAt is when the state was last set to Unsupported; the probe
	// is repeated after a while (D47).
	// +optional
	ProbedAt *metav1.Time `json:"probedAt,omitempty"`

	// nodes are the member nodes' entries.
	// +kubebuilder:validation:MaxItems=256
	// +listType=map
	// +listMapKey=node
	// +optional
	Nodes []SharedSpaceNodeReservation `json:"nodes,omitempty"`

	// keyScan is the coordinator's read of the LU's keys before any
	// member registered (docs/storage-pool-lost.md 4.2): satellites
	// register only once it is done, and the controller sets each
	// member's keyEpoch above the highest epoch found for its prefix.
	// +optional
	KeyScan SharedSpaceKeyScan `json:"keyScan,omitzero"`
}

// SharedSpaceKeyScan is the scan of the keys a LU carried before the
// space registered any, as one re-initialised after a lost space still
// does.
type SharedSpaceKeyScan struct {
	// done is true once the scan is recorded. A space whose members
	// were registered before the scan existed records it done with
	// nothing found.
	// +optional
	Done bool `json:"done,omitempty"`

	// maxEpochByPrefix is the highest epoch of a blockstor-marked key
	// found, by key prefix (marker and node hash, as
	// reservation.FormatPrefix prints it).
	// +kubebuilder:validation:MaxProperties=256
	// +optional
	MaxEpochByPrefix map[string]int64 `json:"maxEpochByPrefix,omitempty"`
}

// SharedSpaceLeftover is what a node still has of a lost space
// (docs/storage-pool-lost.md 4.2).
type SharedSpaceLeftover struct {
	// node is the reporting node.
	// +kubebuilder:validation:MaxLength=253
	// +required
	Node string `json:"node"`

	// devices are the dm UUIDs of the node's device-mapper devices of
	// the space: LV devices (LVM-) and qcow2 consumer devices (BSQ-).
	// +kubebuilder:validation:MaxItems=4096
	// +kubebuilder:validation:items:MaxLength=128
	// +listType=atomic
	// +optional
	Devices []string `json:"devices,omitempty"`

	// vduse are the names of the VDUSE devices the node's qsd records
	// list for the space's volumes.
	// +kubebuilder:validation:MaxItems=4096
	// +kubebuilder:validation:items:MaxLength=253
	// +listType=atomic
	// +optional
	VDUSE []string `json:"vduse,omitempty"`
}

// SharedSpaceStatus is the observed state of a shared space, written by
// its coordinator.
type SharedSpaceStatus struct {
	// vgUUID is the UUID of the volume group. Set once; every node of
	// the space must see a VG with this UUID.
	// +kubebuilder:validation:MaxLength=64
	// +optional
	VGUUID string `json:"vgUUID,omitempty"`

	// pvUUIDs are the UUIDs of the physical volumes of the VG. An entry,
	// once recorded, stays.
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MaxLength=64
	// +listType=set
	// +optional
	PVUUIDs []string `json:"pvUUIDs,omitempty"`

	// extentSizeKib is the VG's physical extent size.
	// +optional
	ExtentSizeKib int64 `json:"extentSizeKib,omitempty"`

	// vgSeqno is the VG metadata sequence number after the
	// coordinator's last write.
	// +optional
	VGSeqno int64 `json:"vgSeqno,omitempty"`

	// vgMetadataSHA256 is the hash of the VG metadata text after that
	// write.
	// +kubebuilder:validation:MaxLength=64
	// +optional
	VGMetadataSHA256 string `json:"vgMetadataSHA256,omitempty"`

	// totalCapacity is the VG size in KiB.
	// +optional
	TotalCapacity int64 `json:"totalCapacity,omitempty"`

	// freeCapacity is the VG free space in KiB.
	// +optional
	FreeCapacity int64 `json:"freeCapacity,omitempty"`

	// coordinator names the node that may have a metadata command in
	// progress.
	// +optional
	Coordinator SharedSpaceCoordinator `json:"coordinator,omitzero"`

	// reservations is the state of the LUN's persistent reservation.
	// +optional
	Reservations SharedSpaceReservations `json:"reservations,omitzero"`

	// lostLeftovers are, on a space declared lost, the nodes that still
	// have devices of it; a node's entry goes once it has none, or with
	// the node. A space with the same vgName is refused while any is
	// listed.
	// +kubebuilder:validation:MaxItems=256
	// +listType=map
	// +listMapKey=node
	// +optional
	LostLeftovers []SharedSpaceLeftover `json:"lostLeftovers,omitempty"`
	// teardown is the removal of the space once its last pool is gone
	// (D61).
	// +optional
	Teardown SharedSpaceTeardown `json:"teardown,omitzero"`

	// conditions: Initialized, CoordinatorReady, MetadataConsistent,
	// Reservations, Teardown.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// The name is the shared space id. It also becomes the name part of the
// node property `Aux/shared-space.blockstor.org/<id>` that linstor-csi
// turns into a topology key, so it has to fit a label key's name part.
// +kubebuilder:validation:XValidation:rule="self.metadata.name.size() <= 63",message="metadata.name (the shared space id) must be at most 63 characters"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.vgUUID) || oldSelf.status.vgUUID.size() == 0 || (has(self.status) && has(self.status.vgUUID) && self.status.vgUUID == oldSelf.status.vgUUID)",message="status.vgUUID is immutable once set"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.pvUUIDs) || (has(self.status) && has(self.status.pvUUIDs) && oldSelf.status.pvUUIDs.all(u, u in self.status.pvUUIDs))",message="a recorded status.pvUUIDs entry cannot be removed"
// +kubebuilder:printcolumn:name="VG",type=string,JSONPath=`.spec.vgName`
// +kubebuilder:printcolumn:name="Coordinator",type=string,JSONPath=`.status.coordinator.node`
// +kubebuilder:printcolumn:name="Reservations",type=string,JSONPath=`.status.reservations.state`
// +kubebuilder:printcolumn:name="Persistent",type=boolean,JSONPath=`.status.reservations.persistThroughPowerLoss`
// +kubebuilder:printcolumn:name="Free-KiB",type=integer,JSONPath=`.status.freeCapacity`
// +kubebuilder:printcolumn:name="Total-KiB",type=integer,JSONPath=`.status.totalCapacity`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// SharedSpace is one LUN shared by several nodes: the identity of its
// volume group, its capacity, the thin policy, and who coordinates its
// metadata. The pools of kinds SHARED_LVM and SHARED_LVM_QCOW2 name it in
// spec.sharedSpaceID. See docs/shared-lun.md, section 4.
type SharedSpace struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of SharedSpace
	// +required
	Spec SharedSpaceSpec `json:"spec"`

	// status defines the observed state of SharedSpace
	// +optional
	Status SharedSpaceStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// SharedSpaceList contains a list of SharedSpace.
type SharedSpaceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []SharedSpace `json:"items"`
}

func init() {
	SchemeBuilder.Register(&SharedSpace{}, &SharedSpaceList{})
}
