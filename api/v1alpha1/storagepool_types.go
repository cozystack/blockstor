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

// StoragePoolAnnotationAttachedKNames is the metadata.annotation key
// the satellite's PhysicalDeviceReconciler stamps after a successful
// attach, listing the lsblk kernel name(s) of the underlying device(s)
// that back the pool. Comma-separated when multiple devices contribute
// (future multi-vdev pools).
//
// Read by the satellite's PhysicalDeviceDiscoveryRunnable so the
// per-tick `lsblk` rescan does NOT re-create a PhysicalDevice CRD for
// a device that's already been consumed into a StoragePool — the CRD's
// "candidate" role ends at attach, the annotation makes that contract
// machine-readable for discovery without parsing `pvs` / `zpool list`
// output again. Bug 91.
const StoragePoolAnnotationAttachedKNames = "blockstor.org/attached-knames"

// StoragePoolConditionQSD is, on a SHARED_LVM_QCOW2 pool, whether the
// node's qsd pod can serve qcow2 volumes (docs/shared-lun-qcow2.md 5.3).
// While it is False the pool is Faulty and no qcow2 volume is attached
// on the node.
const StoragePoolConditionQSD = "QSD"

// StoragePoolSpec is the desired state of a LINSTOR storage pool.
//
// LINSTOR storage pools are keyed by (node_name, pool_name); a single CRD
// instance represents one pool on one satellite. The metadata.name is the
// LINSTOR pool name, and spec.nodeName names the satellite hosting it.
//
// The two shared kinds (docs/shared-lun.md, D2) name a SharedSpace in
// sharedSpaceID. A pool cannot be turned into a shared one or back, and
// the space a shared pool belongs to cannot change: what a pool of these
// kinds does with its volumes depends on both.
//
// +kubebuilder:validation:XValidation:rule="!(self.providerKind in ['SHARED_LVM', 'SHARED_LVM_QCOW2']) || (has(self.sharedSpaceID) && self.sharedSpaceID.size() <= 63 && self.sharedSpaceID.matches('^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$'))",message="providerKind SHARED_LVM and SHARED_LVM_QCOW2 require sharedSpaceID: the name of a SharedSpace, at most 63 lowercase alphanumeric characters, '-' or '.'"
// +kubebuilder:validation:XValidation:rule="self.providerKind == oldSelf.providerKind || !(self.providerKind in ['SHARED_LVM', 'SHARED_LVM_QCOW2'] || oldSelf.providerKind in ['SHARED_LVM', 'SHARED_LVM_QCOW2'])",message="providerKind cannot change to or from SHARED_LVM or SHARED_LVM_QCOW2"
// +kubebuilder:validation:XValidation:rule="!(oldSelf.providerKind in ['SHARED_LVM', 'SHARED_LVM_QCOW2']) || (has(self.sharedSpaceID) && has(oldSelf.sharedSpaceID) && self.sharedSpaceID == oldSelf.sharedSpaceID)",message="sharedSpaceID is immutable on a shared pool"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.lost) || (has(self.lost) && self.lost == oldSelf.lost)",message="lost is set once and never cleared or changed (docs/storage-pool-lost.md)"
type StoragePoolSpec struct {
	// nodeName is the name of the satellite hosting this pool. Same as the
	// LINSTOR Node CRD's metadata.name.
	// +required
	NodeName string `json:"nodeName"`

	// poolName is the LINSTOR pool name (LVM VG, ZFS dataset, etc.). The
	// CRD-level CEL rule pins `metadata.name == poolName + "." + nodeName`,
	// so this field is required — without it the rule cannot evaluate.
	// +required
	PoolName string `json:"poolName"`

	// providerKind is the storage backend. SHARED_LVM and SHARED_LVM_QCOW2
	// are an LVM volume group on a LUN several nodes see (thick LVs and
	// qcow2-on-LV respectively); LINSTOR clients see them as LVM and
	// LVM_THIN with shared_space set.
	// +kubebuilder:validation:Enum=LVM;LVM_THIN;ZFS;ZFS_THIN;FILE;FILE_THIN;DISKLESS;SHARED_LVM;SHARED_LVM_QCOW2
	ProviderKind string `json:"providerKind"`

	// sharedSpaceId groups pools that physically share the same backing
	// LUN (e.g. an EXOS / NetApp / Ceph-RBD-as-shared-disk slice attached
	// to multiple satellites). Pools in the same group contribute their
	// free capacity once to cluster totals instead of summing.
	//
	// On the old kinds (LVM, LVM_THIN, ...) it is an anti-affinity label:
	// the autoplacer never puts two replicas of a definition on pools of
	// one group, so a 2-replica RD never lands twice on the same LUN.
	// On SHARED_LVM and SHARED_LVM_QCOW2 it is required, immutable, and
	// names the SharedSpace; there the autoplacer keeps every attachment
	// of a definition in that one space.
	// Empty string = local pool (default).
	// +optional
	SharedSpaceID string `json:"sharedSpaceID,omitempty"`

	// props is the LINSTOR property map for this pool.
	// +optional
	Props map[string]string `json:"props,omitempty"`

	// lost records that the pool's storage was declared lost with
	// `sp lost` (docs/storage-pool-lost.md). Only the controller sets
	// it, when it decides a lostRequest and the checks pass; once set
	// it never changes.
	// +optional
	Lost *StorageLost `json:"lost,omitempty"`

	// lostRequest asks the controller to declare the pool's storage
	// lost (docs/storage-pool-lost.md 3). The controller probes the
	// satellites, and answers in status.lostRequest and the condition
	// LostRequest; it sets lost only when the checks pass.
	// +optional
	LostRequest *StorageLostRequest `json:"lostRequest,omitempty"`
}

// StorageLostRequest is a request to declare a pool's storage lost.
type StorageLostRequest struct {
	// requester is who asks: the writer's own username, which the
	// policy blockstor-storage-lost checks; only the apiserver writes
	// another, the caller of the REST call.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Requester string `json:"requester"`

	// at is when the request was made. A request is answered once: a
	// new attempt after a refusal carries a later at.
	// +required
	At metav1.Time `json:"at"`
}

// StorageLostResult is how the controller answered a lostRequest.
// +kubebuilder:validation:Enum=Declared;AlreadyLost;Refused;Failed
type StorageLostResult string

const (
	// StorageLostDeclared: the checks passed and the storage was
	// declared lost.
	StorageLostDeclared StorageLostResult = "Declared"
	// StorageLostAlreadyLost: the storage was lost already.
	StorageLostAlreadyLost StorageLostResult = "AlreadyLost"
	// StorageLostRefused: a check failed; nothing was recorded.
	StorageLostRefused StorageLostResult = "Refused"
	// StorageLostFailed: the decision could not be made, as reading or
	// writing the cluster state failed; nothing was recorded unless the
	// message says so, and the request may be written again.
	StorageLostFailed StorageLostResult = "Failed"
)

// StoragePoolConditionLostRequest is the condition of a StoragePool
// that carries the answer to its lostRequest: True with reason Declared
// or AlreadyLost, False with reason Refused or Failed.
const StoragePoolConditionLostRequest = "LostRequest"

// StorageLostAnswer is the controller's answer to a lostRequest. Its
// message, cause and correction are those the REST call answers with.
type StorageLostAnswer struct {
	// requester is the requester of the request this answers.
	// +kubebuilder:validation:MaxLength=253
	// +required
	Requester string `json:"requester"`

	// at is the time of the request this answers.
	// +required
	At metav1.Time `json:"at"`

	// result is how the request ended.
	// +required
	Result StorageLostResult `json:"result"`

	// message says what was decided.
	// +kubebuilder:validation:MaxLength=4096
	// +optional
	Message string `json:"message,omitempty"`

	// details names, for a declared loss, the replicas whose deletion
	// now completes.
	// +kubebuilder:validation:MaxLength=4096
	// +optional
	Details string `json:"details,omitempty"`

	// cause says, for a refusal, why.
	// +kubebuilder:validation:MaxLength=4096
	// +optional
	Cause string `json:"cause,omitempty"`

	// correction says what to do next.
	// +kubebuilder:validation:MaxLength=4096
	// +optional
	Correction string `json:"correction,omitempty"`

	// decidedAt is when the controller decided.
	// +required
	DecidedAt metav1.Time `json:"decidedAt"`
}

// AnnotationProbeRequested is the annotation on a StoragePool that asks
// its satellite for a fresh probe of the pool's backing; its value is a
// token the satellite copies into status.probe with its answer
// (docs/storage-pool-lost.md 4.4).
const AnnotationProbeRequested = "blockstor.org/probe-requested"

// ProbeHangs starts a probe's unknown when a read of the storage did not
// return: the label read of a device, a command on the backing, or the
// probe as a whole. Such a LUN neither answers nor has failed yet, so
// `sp lost` tells the operator what to wait for rather than what to fix.
const ProbeHangs = "a read of the storage does not return: "

// StorageLost is the record of an `sp lost` call.
type StorageLost struct {
	// at is when the storage was declared lost.
	// +required
	At metav1.Time `json:"at"`

	// requester is the requester of the lostRequest that was decided.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Requester string `json:"requester,omitempty"`

	// pool is the pool the call named, as <node>/<pool>; on a shared
	// space it tells which pool row declared the space lost.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Pool string `json:"pool,omitempty"`
}

// PoolProbe is a satellite's answer to a probe request
// (docs/storage-pool-lost.md 4.4): what it saw of the pool's backing
// when it looked, past every cache.
type PoolProbe struct {
	// token is the token of the request this answers.
	// +kubebuilder:validation:MaxLength=64
	// +required
	Token string `json:"token"`

	// observedAt is when the satellite looked.
	// +required
	ObservedAt metav1.Time `json:"observedAt"`

	// backingPresent: the backing was found (the VG, the zpool, the
	// directory; on a shared pool a VG with the space's UUID).
	// +optional
	BackingPresent bool `json:"backingPresent,omitempty"`

	// vgUUID is the UUID of the VG found under the pool's VG name.
	// +kubebuilder:validation:MaxLength=64
	// +optional
	VGUUID string `json:"vgUUID,omitempty"`

	// active lists what of the backing is still active on the node: a
	// DRBD volume with a disk attached, a device-mapper device of the
	// VG, a zvol of the zpool, a mapping of the space.
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MaxLength=512
	// +listType=atomic
	// +optional
	Active []string `json:"active,omitempty"`

	// unknown says why the satellite could not tell, as when a read of
	// a device did not return. A probe that cannot tell counts as one
	// that found the backing.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	Unknown string `json:"unknown,omitempty"`
}

// StoragePoolStatus is the observed state of a storage pool, populated by
// the satellite once it brings up the backing volume group.
type StoragePoolStatus struct {
	// freeCapacity is the free capacity in KiB reported by the satellite.
	// Matches the wire shape (gRPC SatellitePool.FreeCapacityKib, REST
	// `free_capacity_kib`) so /v1/view/storage-pools and the autoplacer
	// can read this field directly without a unit conversion.
	// +optional
	FreeCapacity int64 `json:"freeCapacity,omitempty"`

	// totalCapacity is the total capacity in KiB reported by the satellite.
	// +optional
	TotalCapacity int64 `json:"totalCapacity,omitempty"`

	// supportsSnapshots is whether the backing provider can create snapshots.
	// +optional
	SupportsSnapshots bool `json:"supportsSnapshots,omitempty"`

	// staticTraits exposes provider-static attributes (kind, etc.).
	// +optional
	StaticTraits map[string]string `json:"staticTraits,omitempty"`

	// poolMissing indicates the satellite's last PoolStatus probe failed —
	// typically the backing pool (zpool / VG / FILE_THIN dir) was destroyed
	// out-of-band. While true, the placer skips this pool and the REST
	// wire view emits state="Faulty" instead of "Ok".
	// +optional
	PoolMissing bool `json:"poolMissing,omitempty"`

	// probe is the satellite's answer to the last probe request, the
	// token of the annotation blockstor.org/probe-requested.
	// +optional
	Probe *PoolProbe `json:"probe,omitempty"`

	// lostRequest is the controller's answer to spec.lostRequest
	// (docs/storage-pool-lost.md 3).
	// +optional
	LostRequest *StorageLostAnswer `json:"lostRequest,omitempty"`

	// conditions represent the current state of the StoragePool resource.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:validation:XValidation:rule="oldSelf.hasValue() || self.metadata.name.lowerAscii() == (self.spec.poolName + '.' + self.spec.nodeName).lowerAscii()",message="metadata.name must equal <spec.poolName>.<spec.nodeName> (case-insensitive)",optionalOldSelf=true
// spec.nodeName is selectable so a node-scoped read is a node-scoped query.
// The pools on a node are what a `node delete` is refused on and what the
// cascade removes, and answering that by listing every pool in the cluster is
// the read this replaces. A field, not the label the objects usually carry: a
// pool created by an operator (piraeus writes them with `kubectl apply`) has
// no label, and a label selector would answer partial-but-correct — which on
// the refusal path means deleting a node the cluster still has pools on.
// +kubebuilder:selectablefield:JSONPath=`.spec.nodeName`
// +kubebuilder:printcolumn:name="Node",type=string,JSONPath=`.spec.nodeName`
// +kubebuilder:printcolumn:name="Pool",type=string,JSONPath=`.spec.poolName`
// +kubebuilder:printcolumn:name="Provider",type=string,JSONPath=`.spec.providerKind`
// +kubebuilder:printcolumn:name="Free-KiB",type=integer,JSONPath=`.status.freeCapacity`
// +kubebuilder:printcolumn:name="Total-KiB",type=integer,JSONPath=`.status.totalCapacity`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// StoragePool is the Schema for the storagepools API.
//
// The CEL rule above enforces the cluster-wide naming convention every
// node-bound CRD in the project follows: `metadata.name == <pool>.<node>`.
// Keeping the composite key encoded in the name lets operators grep for
// `<node>.` across kinds (Resource, Snapshot, StoragePool) and find every
// resource bound to one satellite at once.
//
// The match is case-insensitive (`lowerAscii()` on both sides) because
// k8s metadata.Name is RFC-1123 (lowercase only) while LINSTOR identifiers
// preserve their CamelCase spelling on the wire. Upstream's well-known
// `DfltDisklessStorPool` is the canonical example — we must be able to
// store it under metadata.name `dfltdisklessstorpool.<node>` while keeping
// `spec.poolName == "DfltDisklessStorPool"` for byte-equal comparisons in
// the satellite's provider registry (Bug 59).
//
// The rule fires on both Create and Update; the REST layer
// (`pkg/rest/storage_pools.go`) also rejects non-canonical bodies with a
// friendlier 400 message so callers don't have to parse the k8s 422
// Invalid envelope.
type StoragePool struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of StoragePool
	// +required
	Spec StoragePoolSpec `json:"spec"`

	// status defines the observed state of StoragePool
	// +optional
	Status StoragePoolStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// StoragePoolList contains a list of StoragePool
type StoragePoolList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []StoragePool `json:"items"`
}

func init() {
	SchemeBuilder.Register(&StoragePool{}, &StoragePoolList{})
}
