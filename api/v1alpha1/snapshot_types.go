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
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// SnapshotSpec is the desired state of a LINSTOR Snapshot. The composite
// key is (resource definition, snapshot name); metadata.name encodes that
// as `<rd>.<snap>`.
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.luksKeys) || (has(self.luksKeys) && self.luksKeys == oldSelf.luksKeys)",message="luksKeys is set once, when the snapshot is created"
type SnapshotSpec struct {
	// resourceDefinitionName is the parent ResourceDefinition.
	// +required
	ResourceDefinitionName string `json:"resourceDefinitionName"`

	// snapshotName is the user-facing snapshot identifier.
	// +required
	SnapshotName string `json:"snapshotName"`

	// nodes are the satellites the snapshot should live on. Empty means
	// "every node currently hosting the parent resource".
	// +optional
	Nodes []string `json:"nodes,omitempty"`

	// props is the LINSTOR property map for the snapshot.
	// +optional
	Props map[string]string `json:"props,omitempty"`

	// volumeDefinitions records the size of each volume captured.
	// +optional
	VolumeDefinitions []SnapshotVolumeRef `json:"volumeDefinitions,omitempty"`

	// suspendIO, when true, signals every satellite that hosts a
	// diskful replica of the parent ResourceDefinition to call
	// `drbdsetup suspend-io <rd>` before taking the local backing
	// snapshot. Bug 351: two diskful replicas snapshotting
	// independently would otherwise capture divergent bytes while
	// the application writer's traffic is still streaming through
	// DRBD; suspending I/O on every peer first freezes the
	// replicated block stream at a single, common point so the
	// per-node LV / zvol snapshots all reflect the same
	// point-in-time bytes.
	//
	// Lifecycle (driven by the controller-side SnapshotReconciler):
	//   1. apiserver creates Snapshot CRD with SuspendIO=true,
	//      TakeSnapshot=false. Satellites stamp
	//      Status.NodeStatus[].SuspendIOAcked once their suspend-io
	//      call returns.
	//   2. Once every targeted node has acked, the controller stamps
	//      Spec.TakeSnapshot=true. Satellites then dispatch
	//      provider.CreateSnapshot and stamp Status.NodeStatus[].Ready.
	//   3. Once every targeted node is Ready (or any has Failed=true),
	//      the controller flips Spec.SuspendIO=false and satellites
	//      issue `drbdsetup resume-io <rd>`.
	//
	// Resume-on-failure is mandatory — a partially-acked suspend
	// followed by an abort MUST still resume I/O on the nodes that
	// did ack, otherwise application I/O hangs forever. The
	// controller's abort path clears SuspendIO unconditionally.
	// +optional
	SuspendIO bool `json:"suspendIO,omitempty"`

	// takeSnapshot, when true, signals each satellite that has
	// already acked the suspend-io barrier (see SuspendIO above) to
	// dispatch the local provider.CreateSnapshot. The flag is
	// stamped by the controller-side SnapshotReconciler once every
	// targeted node's Status.NodeStatus[].SuspendIOAcked is true —
	// the two-step `suspend → take → resume` shape mirrors upstream
	// LINSTOR's CtrlSnapshotCrtApiCallHandler 3-phase flow so the
	// per-node backing snapshots all reflect the same point-in-time
	// bytes.
	// +optional
	TakeSnapshot bool `json:"takeSnapshot,omitempty"`

	// groupID, when non-empty, marks this Snapshot as a member of a
	// transactional multi-RD batch — every Snapshot CRD stamped with
	// the same GroupID participates in a SINGLE suspend-io broadcast
	// across the UNION of every sibling's targeted nodes. Bug 353:
	// `linstor s create-multiple` (POST /v1/actions/snapshot/multi)
	// previously looped per-RD through the Bug-351 orchestrator and
	// each Snapshot ran its own independent 3-phase suspend/take/
	// resume — so per-RD suspend windows did not overlap and the
	// cross-RD point-in-time consistency operators expect from a
	// "group snapshot" (DB + WAL on separate RDs) was lost.
	//
	// Lifecycle (driven by the controller-side SnapshotReconciler):
	//   1. apiserver stamps every batched Snapshot with the same
	//      crypto/rand-generated GroupID + SuspendIO=true.
	//   2. Controller gates phase advancement on the FULL group:
	//      Phase 2 only fires when every sibling's every targeted
	//      node has acked the suspend.
	//   3. Phase 3 only fires when every sibling's every targeted
	//      node is Ready — or any sibling node Failed=true, in
	//      which case the abort cascade fires SuspendIO=false on
	//      every sibling immediately.
	//
	// Empty GroupID is the single-snap path (Bug 351 behaviour
	// preserved verbatim — siblings denominator collapses to self).
	// +optional
	GroupID string `json:"groupID,omitempty"`

	// groupSize is the number of Snapshot CRDs the apiserver fanned
	// out for this transactional batch (len of the
	// `snapshot create-multiple` entry list). It is the denominator the
	// controller-side SnapshotReconciler uses to decide when the group
	// is fully ASSEMBLED before it opens the suspend-io barrier.
	//
	// Bug 046 / Bug-353 atomicity fix: the apiserver creates the
	// sibling CRDs SEQUENTIALLY (one Store.Create per entry, with
	// hydration + an offline pre-check between each), so on a busy
	// stand the last sibling's CRD can land ~15s after the first. If
	// each satellite started `drbdsetup suspend-io` the instant its
	// own sibling appeared (the old behaviour, with SuspendIO stamped
	// at Create time), the group's volumes would freeze ~15s APART —
	// well over the ≤5s consistency budget — so a DB's data volume and
	// WAL volume on separate RDs would be captured at different
	// instants and a group restore could be corrupt.
	//
	// With GroupSize the controller holds the WHOLE group at Phase 0
	// (no SuspendIO) until it observes every member, then flips
	// SuspendIO=true on every sibling in a single reconcile pass so
	// they all enter suspend within one controller cycle (sub-second),
	// bounding the suspend-entry slip far under budget.
	//
	// Zero means "not a coordinated batch" (the single-snap Bug-351
	// path, or a legacy grouped Snapshot created before this field
	// existed) — in that case the controller falls back to the
	// observed-siblings count so a GroupID with no GroupSize still
	// makes progress instead of hanging on a missing denominator.
	// +optional
	GroupSize int32 `json:"groupSize,omitempty"`

	// luksKeys are the wrapped LUKS passwords of the source replicas,
	// copied when the snapshot is created: a snapshot's bytes are
	// encrypted under the password of the replica they were taken from,
	// and that replica may be gone by the time the snapshot is restored.
	// +listType=map
	// +listMapKey=nodeName
	// +listMapKey=volumeNumber
	// +optional
	LUKSKeys []SnapshotLUKSKey `json:"luksKeys,omitempty"`

	// abortReason, once set, records that the controller aborted the
	// take, and why. It is written in the same update that clears
	// suspendIO and takeSnapshot, so the abort is on record before any
	// satellite resumes and holds even if the status write that
	// follows never lands. An aborted take is over: suspendIO is never
	// set again and the snapshot is never marked SUCCESSFUL, as LINSTOR
	// keeps an aborted snapshot definition failed for good.
	// +optional
	AbortReason string `json:"abortReason,omitempty"`

	// sharedLayers are, for a snapshot of volumes in a shared qcow2
	// pool, the frozen layer each volume's snapshot names. Written by
	// the controller when the snapshot is taken and when a merge
	// repoints it (docs/shared-lun-snapshots.md 4.1).
	// +kubebuilder:validation:MaxItems=128
	// +listType=map
	// +listMapKey=volumeNumber
	// +optional
	SharedLayers []SnapshotSharedLayer `json:"sharedLayers,omitempty"`
}

// SnapshotSharedLayer is the layer a snapshot names for one volume.
type SnapshotSharedLayer struct {
	// volumeNumber is the volume's number in the definition.
	// +kubebuilder:validation:Minimum=0
	// +required
	VolumeNumber int32 `json:"volumeNumber"`

	// layer is the SharedLayer's name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=127
	// +required
	Layer string `json:"layer"`
}

// SnapshotLUKSKey is the wrapped password of one source replica's volume.
type SnapshotLUKSKey struct {
	// nodeName is the CR name of the node the replica is on.
	// +required
	NodeName string `json:"nodeName"`

	// volumeNumber is the volume within the replica.
	// +required
	VolumeNumber int32 `json:"volumeNumber"`

	// LUKSKey is the password as the replica carries it.
	LUKSKey `json:",inline"`
}

// SnapshotVolumeRef is one volume slot inside a Snapshot.
type SnapshotVolumeRef struct {
	VolumeNumber int32 `json:"volumeNumber"`
	SizeKib      int64 `json:"sizeKib"`

	// props is the volume definition's property map as it was when the
	// snapshot was taken, which a restore copies onto the volume it
	// creates, as LINSTOR does. The block size LINSTOR keeps there is
	// the one the snapshot's data was written at. A snapshot recorded
	// before this field existed has none, and its volume definition's
	// current props stand in. Serialised without omitempty so a volume
	// definition that had no props is recorded as {} and stays told
	// apart from a snapshot that recorded nothing.
	// +optional
	// +nullable
	Props map[string]string `json:"props"`
}

// AnnotationSnapshotAdopted marks a Snapshot whose on-disk
// materialisation ALREADY EXISTS on every targeted node — it was
// created by a previous storage controller (LINSTOR) and imported by
// a migration tool, not taken by blockstor. The controller-side
// SnapshotReconciler treats such a Snapshot as terminally complete:
// it backfills Status.NodeStatus[*].Ready=true for every Spec.Nodes
// entry and NEVER runs the suspend→take→resume orchestration —
// re-driving Phase 1 against an adopted Snapshot would freeze
// production I/O (drbdsetup suspend-io on every diskful peer) just to
// re-take a snapshot that is already on disk.
//
// Set this annotation ONLY when the backing snapshot verifiably
// exists on the listed nodes; stamping it on a Snapshot with no
// on-disk backing yields an object that lists as Successful but whose
// restore will fail with the provider's not-found error.
//
// The annotation is meant to be stamped at CREATION. The controller
// deliberately IGNORES it on a Snapshot that is already mid-flight
// (Spec.SuspendIO=true) and completes the normal orchestration
// instead: short-circuiting there would leave every diskful peer
// holding `drbdsetup suspend-io` with nothing left to resume it —
// frozen production I/O with no error surfaced.
const AnnotationSnapshotAdopted = "blockstor.org/adopted"

// AnnotationSnapshotAdoptedCreatedAt optionally carries the original
// creation time of an adopted snapshot as milliseconds since the Unix
// epoch (the shape LINSTOR's RESOURCES.create_timestamp column uses).
// The SnapshotReconciler copies it into the backfilled per-node
// CreateTimestamp entries so `linstor s l` keeps showing the REAL
// snapshot age instead of the adoption time.
const AnnotationSnapshotAdoptedCreatedAt = "blockstor.org/adopted-created-at"

// AnnotationSnapshotAbortReason carries the same record as
// Spec.AbortReason, written by the same update. A writer that predates
// the field drops it from the spec it writes back, and an API server
// still serving the older CRD prunes it, but both keep metadata
// annotations; the controller trusts either copy.
const AnnotationSnapshotAbortReason = "blockstor.org/abort-reason"

// SnapshotLabelSharedSpace marks a snapshot of a definition in a shared
// qcow2 pool with its space (docs/shared-lun-snapshots.md S32). Such a
// snapshot has no per-node copies: it names layers on the LUN, its nodes
// are computed when it is read (S12), and the per-node orchestration of
// the other pools leaves it alone (C15).
const SnapshotLabelSharedSpace = "blockstor.org/shared-space"

// SnapshotAnnotationSharedTakePrefix, followed by a volume number, keys
// the plan of that volume's take, recorded before the take's first
// write (S33).
const SnapshotAnnotationSharedTakePrefix = "blockstor.org/shared-take-"

// SnapshotAnnotationSharedCut is the cut of a snapshot whose volumes run
// on one node, more than one of them (S24, S44): a SharedVolumeCut in
// JSON without its deadline, the same on every snapshot of a batch.
const SnapshotAnnotationSharedCut = "blockstor.org/shared-cut"

// SnapshotAnnotationSharedBatch is the multi-snapshot request a shared
// snapshot belongs to when the request has more than one shared entry:
// "<id>:<size>", the same on every one of them (S46). A snapshot of the
// batch is SUCCESSFUL only once every snapshot of the batch names its
// layers, and fails with any of them.
const SnapshotAnnotationSharedBatch = "blockstor.org/shared-batch"

// SnapshotStatusFlagFailed is stamped on Status.Flags by the
// satellite reconciler when CreateSnapshot returned a terminal
// error (e.g. parent volume missing, unknown resource, source
// pool absent). Surfaces through crdToWireSnapshot as
// `flags: ["FAILED"]` on the wire, which the Python CLI maps
// to the `State="Failed"` column in `linstor s l`. Matches
// upstream LINSTOR's `FAILED_DEPLOYMENT` SnapshotDefinition
// flag — same semantic ("the satellite tried and gave up"),
// shorter name. The controller-side SnapshotReconciler stamps it on
// every other Snapshot of the same GroupID too, as LINSTOR flags
// every snapshot definition of an aborted multi-snapshot request.
// Once stamped, the reconciler does NOT requeue:
// a terminal failure is a dead-letter that an operator must
// either delete or recreate.
const SnapshotStatusFlagFailed = "FAILED"

// SnapshotStatusFlagFailedDisconnect is stamped on Status.Flags by
// the controller-side SnapshotReconciler when it aborts a snapshot
// that hung in the suspend/take phase past the deadline — a
// satellite never reported back (silently unreachable, satellite
// pod stuck, backend snapshot hang) so no per-node Failed=true
// stamp ever arrived. Mirrors upstream LINSTOR's `FAILED_DISCONNECT`
// SnapshotDefinition flag: the take did not complete because a
// satellite stopped responding rather than because the satellite
// tried and gave up (`FAILED_DEPLOYMENT`/`FAILED`). The Python CLI
// renders this as the `State="Satellite disconnected"` column in
// `linstor s l`. Distinguishing this from the plain FAILED stamp is
// the "distinguish failure reasons" half of the upstream safety
// contract — operators see *why* the snapshot aborted.
const SnapshotStatusFlagFailedDisconnect = "FAILED_DISCONNECT"

// SnapshotStatusFlagSuccessful is stamped on Status.Flags by the
// controller-side SnapshotReconciler once the take has completed on
// every targeted node and I/O has been resumed, and on an adopted
// Snapshot once its per-node state is backfilled. It is never cleared.
// Mirrors LINSTOR's SnapshotDefinition SUCCESSFUL flag, which is
// persisted at the same point and outlives the source resources: a
// snapshot whose source volume has been deleted is still restorable,
// so its success cannot be read off the replicas that are left.
const SnapshotStatusFlagSuccessful = "SUCCESSFUL"

// SnapshotAbortNotUpToDateMark is the part of an abort reason that
// says the take was refused because a targeted replica was not
// UpToDate. Every controller that recorded such an abort wrote it, so
// a record left by an earlier version is recognised as well. The
// controller deletes such a snapshot, and the REST create answers it
// the way LINSTOR answers FAIL_SNAPSHOT_NOT_UPTODATE.
const SnapshotAbortNotUpToDateMark = "' is not UpToDate; "

// IsSnapshotAbortNotUpToDate reports whether an abort reason records a
// take refused because a targeted replica was not UpToDate.
func IsSnapshotAbortNotUpToDate(reason string) bool {
	return strings.Contains(reason, SnapshotAbortNotUpToDateMark)
}

// SnapshotStatusConditionType is the well-known Status.Conditions[]
// type the controller-side SnapshotReconciler stamps to record a
// human-readable abort reason (timeout vs non-UpToDate replica vs
// satellite-unreachable) alongside the terminal Flags marker.
const SnapshotStatusConditionType = "SnapshotComplete"

// The reasons of a SnapshotComplete=False condition on a shared
// snapshot refused before its take's first write
// (docs/shared-lun-snapshots.md S47): each tells a door which answer
// to give, as it gave when it checked the take itself. SnapshotReasonAborted
// is a take that failed after it started, on any pool.
const (
	// SnapshotReasonInUse: a volume is missing, attached on two nodes,
	// at a full chain a merge can shorten, or has a chain change
	// pending; a retry may pass (FAIL_IN_USE).
	SnapshotReasonInUse = "InUse"
	// SnapshotReasonChainSealed: a full chain whose every layer a
	// snapshot names; only deleting a snapshot clears it
	// (FAIL_SNAPSHOTS_NOT_SUPPORTED).
	SnapshotReasonChainSealed = "ChainSealed"
	// SnapshotReasonGroupAcrossNodes: running volumes written on
	// several nodes, a cut this phase does not serve (501).
	SnapshotReasonGroupAcrossNodes = "GroupAcrossNodes"
	// SnapshotReasonNotSupported: a definition in a raw shared pool,
	// which has no snapshots (FAIL_SNAPSHOTS_NOT_SUPPORTED).
	SnapshotReasonNotSupported = "NotSupported"
	// SnapshotReasonMixedBatch: a group written with the generic group
	// fields mixes definitions in a qcow2 shared pool with others, which
	// cannot share one suspend group; every member fails (501).
	SnapshotReasonMixedBatch = "MixedBatch"
	// SnapshotReasonAborted: the take failed after it started.
	SnapshotReasonAborted = "Aborted"
)

// IsSnapshotRefusalReason reports whether a SnapshotComplete reason is
// a refusal before the take's first write, which a door answers as it
// answered its own check, rather than a failed take.
func IsSnapshotRefusalReason(reason string) bool {
	switch reason {
	case SnapshotReasonInUse, SnapshotReasonChainSealed, SnapshotReasonGroupAcrossNodes, SnapshotReasonNotSupported,
		SnapshotReasonMixedBatch:
		return true
	}

	return false
}

// SnapshotIOSuspendedConditionType is the Status.Conditions[] type the
// controller-side SnapshotReconciler keeps in step with the per-node
// suspendIOAcked bits: True, naming the nodes, while any replica's
// kernel still holds I/O suspended for this snapshot, and False once
// none does. A satellite clears its bit only after the kernel reports
// the resource resumed, so this is the place to read whether an
// aborted snapshot really let I/O go, not the abort message.
const SnapshotIOSuspendedConditionType = "IOSuspended"

// SnapshotStatus is the observed state of a Snapshot.
type SnapshotStatus struct {
	// nodeStatus reports per-node readiness from the satellites.
	// +optional
	NodeStatus []SnapshotPerNodeStatus `json:"nodeStatus,omitempty"`

	// flags carries terminal-state markers: "SUCCESSFUL" once the
	// take completed on every targeted node, "FAILED" when a
	// satellite's CreateSnapshot returned a non-retryable error, and
	// "FAILED_DISCONNECT" when the controller aborted a take that hung.
	// +optional
	Flags []string `json:"flags,omitempty"`

	// conditions represent the current state of the Snapshot.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// deleteFailures records, per node, why the satellite's last
	// attempt to delete its copy of a deleting snapshot failed. The
	// delete call answers with it at once, as LINSTOR answers with the
	// error its satellite returned, instead of waiting on a node that
	// is alive but keeps failing.
	// +listType=map
	// +listMapKey=nodeName
	// +optional
	DeleteFailures []SnapshotDeleteFailure `json:"deleteFailures,omitempty"`
}

// SnapshotDeleteFailure is the error one satellite hit deleting its
// copy of the snapshot.
type SnapshotDeleteFailure struct {
	NodeName string `json:"nodeName"`
	Message  string `json:"message"`
}

// SnapshotPerNodeStatus is the satellite-reported state of one
// materialisation of the snapshot.
type SnapshotPerNodeStatus struct {
	NodeName string `json:"nodeName"`
	// +optional
	CreateTimestamp int64 `json:"createTimestamp,omitempty"`
	// +optional
	Ready bool `json:"ready,omitempty"`

	// suspendIOAcked is stamped true by the local satellite once
	// `drbdsetup suspend-io <rd>` has returned for the parent
	// ResourceDefinition. The controller-side SnapshotReconciler
	// gates the Phase-2 `TakeSnapshot` transition on every targeted
	// node having acked. Cleared back to false when the controller
	// flips Spec.SuspendIO=false and the satellite issues
	// `drbdsetup resume-io <rd>`. Bug 351.
	// +optional
	SuspendIOAcked bool `json:"suspendIOAcked,omitempty"`

	// failed is stamped true when the local satellite hit a
	// terminal failure while either suspending I/O, taking the
	// per-node snapshot, or resuming I/O. The controller-side
	// SnapshotReconciler treats any Failed=true entry as an abort
	// signal: it flips Spec.SuspendIO=false immediately so the
	// already-suspended siblings resume rather than wait
	// indefinitely on the doomed node, and stamps the parent
	// Snapshot's Status.Flags with FAILED. Bug 351.
	// +optional
	Failed bool `json:"failed,omitempty"`

	// storagePool is the pool that holds this node's copy: the pool of
	// the replica it was taken from. The local satellite records it once
	// its copy exists, because the copy outlives the replica and a
	// restore has to be placed in the same pool, the way LINSTOR keeps
	// the pool on each snapshot volume.
	// +optional
	StoragePool string `json:"storagePool,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:validation:XValidation:rule="oldSelf.hasValue() || self.metadata.name.lowerAscii() == (self.spec.resourceDefinitionName + '.' + self.spec.snapshotName).lowerAscii()",message="metadata.name must equal <spec.resourceDefinitionName>.<spec.snapshotName> (case-insensitive)",optionalOldSelf=true
// spec.resourceDefinitionName is selectable so a definition-scoped snapshot
// read is a definition-scoped query. A field, not the label the objects
// usually carry: a Snapshot adopted from a LINSTOR dump has no labels, and a
// label selector would answer partial-but-correct on the read that refuses
// `rd d` and sweeps the leftovers after it.
// +kubebuilder:selectablefield:JSONPath=`.spec.resourceDefinitionName`
// +kubebuilder:printcolumn:name="Definition",type=string,JSONPath=`.spec.resourceDefinitionName`
// +kubebuilder:printcolumn:name="Snapshot",type=string,JSONPath=`.spec.snapshotName`
// +kubebuilder:printcolumn:name="Nodes",type=string,JSONPath=`.spec.nodes`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// Snapshot is the Schema for the snapshots API.
//
// The CEL rule above enforces the cluster-wide naming convention every
// composite-keyed CRD in the project follows: `metadata.name == <rd>.<snap>`.
// Keeping the composite key encoded in the name lets the store's
// `snapshotCRDName` helper round-trip the (rd, snap) pair through k8s
// metadata without a sidecar index, and lets operators grep for
// `<rd>.` across kinds (Resource, Snapshot, StoragePool) to find every
// object bound to one parent. The `optionalOldSelf` escape makes the
// rule create-only — finalizer-strip on a stale-named Snapshot
// (e.g. one created before this marker existed) is never blocked.
type Snapshot struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of Snapshot
	// +required
	Spec SnapshotSpec `json:"spec"`

	// status defines the observed state of Snapshot
	// +optional
	Status SnapshotStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// SnapshotList contains a list of Snapshot
type SnapshotList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Snapshot `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Snapshot{}, &SnapshotList{})
}
