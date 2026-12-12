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

// SharedLayerOrigin names the volume a layer was frozen from. It is
// informational: the layer outlives the definition.
type SharedLayerOrigin struct {
	// resourceDefinition is the definition's name as given on the wire.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	ResourceDefinition string `json:"resourceDefinition"`

	// volumeNumber is the volume's number in the definition.
	// +kubebuilder:validation:Minimum=0
	// +required
	VolumeNumber int32 `json:"volumeNumber"`
}

// SharedLayerRelease is a volume that dropped the layer from its chain
// and whose nodes have not all confirmed the drop yet
// (docs/shared-lun-snapshots.md 7.2).
type SharedLayerRelease struct {
	// volume is the SharedVolume's name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Volume string `json:"volume"`

	// sinceEpoch is the volume's attach epoch of the write that dropped
	// the layer.
	// +kubebuilder:validation:Minimum=0
	// +required
	SinceEpoch int64 `json:"sinceEpoch"`
}

// SharedLayerMergeRole is what a merge does to a layer (S25).
// +kubebuilder:validation:Enum=base;top;above;streamed
type SharedLayerMergeRole string

const (
	// SharedLayerMergeRoleBase is the base of an intermediate commit: it
	// is written.
	SharedLayerMergeRoleBase SharedLayerMergeRole = "base"
	// SharedLayerMergeRoleTop is the layer an intermediate commit copies
	// from.
	SharedLayerMergeRoleTop SharedLayerMergeRole = "top"
	// SharedLayerMergeRoleAbove is the frozen layer above a commit's top,
	// whose header link the commit rewrites.
	SharedLayerMergeRoleAbove SharedLayerMergeRole = "above"
	// SharedLayerMergeRoleStreamed is the layer a stream copies into a
	// volume's top.
	SharedLayerMergeRoleStreamed SharedLayerMergeRole = "streamed"
)

// SharedLayerMerge is the record of the merge that holds a layer, taken
// by compare-and-swap (S25). rechecked and closeGrowth are set once each,
// never cleared but with the whole record.
//
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.rechecked) || !oldSelf.rechecked || (has(self.rechecked) && self.rechecked)",message="rechecked cannot be cleared"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.closeGrowth) || !oldSelf.closeGrowth || (has(self.closeGrowth) && self.closeGrowth)",message="closeGrowth cannot be cleared"
type SharedLayerMerge struct {
	// volume is the SharedVolume whose writer runs the merge.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Volume string `json:"volume"`

	// node is that writer.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Node string `json:"node"`

	// epoch is the volume's attach epoch at which the record was taken.
	// +kubebuilder:validation:Minimum=0
	// +required
	Epoch int64 `json:"epoch"`

	// role is what the merge does to this layer.
	// +required
	Role SharedLayerMergeRole `json:"role"`

	// rechecked is set by the controller once every record of the merge
	// was taken and the direct re-check of S25 passed: only then does the
	// coordinator raise the permissions the merge needs (S5).
	// +optional
	Rechecked bool `json:"rechecked,omitempty"`

	// closeGrowth asks the coordinator to close the growth of a commit's
	// base under this record: it extends it no more, records its final
	// size, raises writeGeneration and then writes growthClosedEpoch.
	// The controller clears the records only after that (S25).
	// +optional
	CloseGrowth bool `json:"closeGrowth,omitempty"`
}

// SharedLayerMergeHold keeps merges off a layer until a deadline (S25).
type SharedLayerMergeHold struct {
	// reason says why, for example HolderPending.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	// +required
	Reason string `json:"reason"`

	// until is when the hold expires.
	// +required
	Until metav1.Time `json:"until"`
}

// SharedLayerSpec is the desired state of one frozen layer: one LV
// holding one qcow2 image of a chain.
//
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.removeConfirmed) || !oldSelf.removeConfirmed || (has(self.removeConfirmed) && self.removeConfirmed)",message="removeConfirmed cannot be cleared"
// +kubebuilder:validation:XValidation:rule="!has(self.removeConfirmed) || !self.removeConfirmed || (has(self.removing) && self.removing)",message="removeConfirmed needs removing"
// +kubebuilder:validation:XValidation:rule="!has(self.removeConfirmed) || !self.removeConfirmed || (has(oldSelf.removeConfirmed) && oldSelf.removeConfirmed) || (has(oldSelf.removing) && oldSelf.removing)",message="removeConfirmed is set only in a write after the one that set removing"
// +kubebuilder:validation:XValidation:rule="!has(self.merge) || !has(oldSelf.merge) || (self.merge.volume == oldSelf.merge.volume && self.merge.node == oldSelf.merge.node && self.merge.epoch == oldSelf.merge.epoch && self.merge.role == oldSelf.merge.role)",message="a merge record is replaced only after it was cleared"
// +kubebuilder:validation:XValidation:rule="(oldSelf.hasValue() && has(oldSelf.value().merge)) || !has(self.merge) || ((!has(self.merge.rechecked) || !self.merge.rechecked) && (!has(self.merge.closeGrowth) || !self.merge.closeGrowth))",message="a merge record is taken without rechecked and closeGrowth",optionalOldSelf=true
// +kubebuilder:validation:XValidation:rule="has(self.origin) == has(oldSelf.origin) && (!has(self.origin) || self.origin == oldSelf.origin)",message="origin is immutable"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.backing) || oldSelf.backing.size() == 0 || (has(self.backing) && self.backing.size() > 0)",message="backing cannot be cleared"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.backing) || oldSelf.backing.size() == 0 || !has(self.backing) || self.backing == oldSelf.backing || (has(oldSelf.merge) && oldSelf.merge.role == \"above\")",message="backing changes only under the merge record of the layer above"
type SharedLayerSpec struct {
	// sharedSpaceID names the SharedSpace the LV lives in.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="sharedSpaceID is immutable"
	// +required
	SharedSpaceID string `json:"sharedSpaceID"`

	// id names the LV and the block graph's nodes: 8 hex digits.
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{8}$`
	// +kubebuilder:validation:MaxLength=8
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="id is immutable"
	// +required
	ID string `json:"id"`

	// lvName is the LV's name: bsl_<id>, or <rd>_<n> for the first top of
	// a volume older than snapshots.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=127
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="lvName is immutable"
	// +required
	LVName string `json:"lvName"`

	// virtualSizeKib is the size of the image in this layer.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="virtualSizeKib is immutable"
	// +required
	VirtualSizeKib int64 `json:"virtualSizeKib"`

	// backing is the SharedLayer below this one, or empty. It changes only
	// by a merge.
	// +kubebuilder:validation:MaxLength=127
	// +optional
	Backing string `json:"backing,omitempty"`

	// origin is the volume the layer was frozen from.
	// +optional
	Origin *SharedLayerOrigin `json:"origin,omitempty"`

	// releasing are volumes that dropped this layer and have not
	// confirmed it yet.
	// +kubebuilder:validation:MaxItems=256
	// +listType=map
	// +listMapKey=volume
	// +optional
	Releasing []SharedLayerRelease `json:"releasing,omitempty"`

	// removing is the first phase of a removal: set before the direct
	// read that confirms nothing references the layer (S22).
	// +optional
	Removing bool `json:"removing,omitempty"`

	// removeConfirmed is the second phase: set after that read found no
	// reference. It cannot be cleared, nor removing after it.
	// +optional
	RemoveConfirmed bool `json:"removeConfirmed,omitempty"`

	// mergeHold keeps merges off this layer until its deadline.
	// +optional
	MergeHold *SharedLayerMergeHold `json:"mergeHold,omitempty"`

	// merge is the record of the merge that holds this layer.
	// +optional
	Merge *SharedLayerMerge `json:"merge,omitempty"`
}

// SharedLayerPhase is the lifecycle phase of a layer.
// +kubebuilder:validation:Enum=Freezing;Ready;Merging;Removing
type SharedLayerPhase string

const (
	// SharedLayerPhaseFreezing is set while the writer that froze the
	// layer has not reported the switch (5.2).
	SharedLayerPhaseFreezing SharedLayerPhase = "Freezing"
	// SharedLayerPhaseReady is a frozen layer that chains may name.
	SharedLayerPhaseReady SharedLayerPhase = "Ready"
	// SharedLayerPhaseMerging is a layer a merge holds.
	SharedLayerPhaseMerging SharedLayerPhase = "Merging"
	// SharedLayerPhaseRemoving is set while the coordinator removes the
	// LV.
	SharedLayerPhaseRemoving SharedLayerPhase = "Removing"
)

// SharedLayerPermission is the LVM permission of a layer's LV (S5).
// +kubebuilder:validation:Enum=r;rw
type SharedLayerPermission string

const (
	// SharedLayerPermissionRead is a frozen LV.
	SharedLayerPermissionRead SharedLayerPermission = "r"
	// SharedLayerPermissionReadWrite is an LV an intermediate commit
	// writes, or one whose permission was not set yet.
	SharedLayerPermissionReadWrite SharedLayerPermission = "rw"
)

// SharedLayerDependants counts a layer's direct dependants (section 3),
// for display; the controller computes them on every pass.
type SharedLayerDependants struct {
	// volumes whose top this layer directly backs.
	// +optional
	Volumes int32 `json:"volumes,omitempty"`
	// layers whose backing this layer is.
	// +optional
	Layers int32 `json:"layers,omitempty"`
	// snapshots that name this layer.
	// +optional
	Snapshots int32 `json:"snapshots,omitempty"`
}

const (
	// SharedLayerConditionHidden is True while no snapshot names the
	// layer: it exists only because something is built on it.
	SharedLayerConditionHidden = "Hidden"
	// SharedLayerConditionMergeWaiting is True while a hidden layer
	// waits for a merge and says why.
	SharedLayerConditionMergeWaiting = "MergeWaiting"
)

// SharedLayerStatus is the observed state of a layer.
//
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.writeGeneration) || (has(self.writeGeneration) && self.writeGeneration >= oldSelf.writeGeneration)",message="writeGeneration never decreases"
type SharedLayerStatus struct {
	// phase is the lifecycle phase.
	// +optional
	Phase SharedLayerPhase `json:"phase,omitempty"`

	// lvUUID is the LV's UUID. Set once.
	// +kubebuilder:validation:MaxLength=64
	// +optional
	LVUUID string `json:"lvUUID,omitempty"`

	// physicalSizeKib is the LV's size.
	// +optional
	PhysicalSizeKib int64 `json:"physicalSizeKib,omitempty"`

	// allocatedKib is the image's end, last known.
	// +optional
	AllocatedKib int64 `json:"allocatedKib,omitempty"`

	// writeGeneration is raised whenever a base record on this layer is
	// cleared (S25).
	// +optional
	WriteGeneration int64 `json:"writeGeneration,omitempty"`

	// growthClosedEpoch is the epoch of the merge record after which the
	// coordinator extends the LV no more (S25).
	// +optional
	GrowthClosedEpoch int64 `json:"growthClosedEpoch,omitempty"`

	// permission is what the coordinator last set on the LV (S5).
	// +optional
	Permission SharedLayerPermission `json:"permission,omitempty"`

	// dependants counts the direct dependants.
	// +optional
	Dependants SharedLayerDependants `json:"dependants,omitzero"`

	// conditions represent the current state of the layer.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// SharedLayerFinalizer holds a SharedLayer until its coordinator has
// removed the LV.
const SharedLayerFinalizer = "blockstor.org/shared-layer"

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.lvUUID) || oldSelf.status.lvUUID.size() == 0 || (has(self.status) && has(self.status.lvUUID) && self.status.lvUUID == oldSelf.status.lvUUID)",message="status.lvUUID is immutable once set"
// +kubebuilder:validation:XValidation:rule="self.metadata.name == self.spec.sharedSpaceID + '.' + self.spec.id",message="the name is <sharedSpaceID>.<id>"
// +kubebuilder:printcolumn:name="Space",type=string,JSONPath=`.spec.sharedSpaceID`
// +kubebuilder:printcolumn:name="LV",type=string,JSONPath=`.spec.lvName`
// +kubebuilder:printcolumn:name="Backing",type=string,JSONPath=`.spec.backing`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Size",type=integer,JSONPath=`.status.physicalSizeKib`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// SharedLayer is one frozen layer of a qcow2 chain on a shared space: an
// LV that no consumer writes, read by the volumes whose chain lists it
// (docs/shared-lun-snapshots.md 4.1, S2).
type SharedLayer struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of SharedLayer
	// +required
	Spec SharedLayerSpec `json:"spec"`

	// status defines the observed state of SharedLayer
	// +optional
	Status SharedLayerStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// SharedLayerList contains a list of SharedLayer.
type SharedLayerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []SharedLayer `json:"items"`
}

func init() {
	SchemeBuilder.Register(&SharedLayer{}, &SharedLayerList{})
}
