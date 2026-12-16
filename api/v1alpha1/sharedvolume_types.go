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

// SharedVolumeFormat is what the LV of a shared volume holds.
// +kubebuilder:validation:Enum=raw;qcow2
type SharedVolumeFormat string

const (
	// SharedVolumeFormatRaw is a thick volume: the LV is the device.
	SharedVolumeFormatRaw SharedVolumeFormat = "raw"
	// SharedVolumeFormatQcow2 is a thin volume: a qcow2 image on the LV.
	SharedVolumeFormatQcow2 SharedVolumeFormat = "qcow2"
)

// SharedVolumeRelease is a node that was removed from attach.nodes and
// has not yet confirmed that it let go.
type SharedVolumeRelease struct {
	// node is the node that has to let go.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Node string `json:"node"`

	// sinceEpoch is the attach epoch at which the node was removed. The
	// entry leaves only on a report of releasedEpoch >= sinceEpoch, or
	// moves to fenced on fence evidence.
	// +kubebuilder:validation:Minimum=0
	// +required
	SinceEpoch int64 `json:"sinceEpoch"`
}

// SharedVolumeFence is a node overruled on fence evidence.
type SharedVolumeFence struct {
	// node is the fenced node.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Node string `json:"node"`

	// epoch is the attach epoch of the write that fenced the node.
	// +kubebuilder:validation:Minimum=0
	// +required
	Epoch int64 `json:"epoch"`
}

// SharedVolumeAttach is the one place the permission to map an LV lives.
// Every change of it carries epoch+1, and every confirmation a node
// writes names the epoch it answers (docs/shared-lun.md, D31).
//
// The epoch rule compares field by field, an absent list or string
// counting as empty: a client may write nodes: [] while a typed client
// drops the empty field (omitempty), and the two must not read as a
// change. A field added to this struct must be added to that rule.
//
// +kubebuilder:validation:XValidation:rule="!has(self.writerNode) || self.writerNode.size() == 0 || (has(self.nodes) && self.writerNode in self.nodes)",message="writerNode must be empty or a member of nodes"
// +kubebuilder:validation:XValidation:rule="self == oldSelf || self.epoch == oldSelf.epoch + 1 || (self.epoch == oldSelf.epoch && (has(self.nodes) ? self.nodes : []) == (has(oldSelf.nodes) ? oldSelf.nodes : []) && (has(self.writerNode) ? self.writerNode : \"\") == (has(oldSelf.writerNode) ? oldSelf.writerNode : \"\") && (has(self.releasing) ? self.releasing : []) == (has(oldSelf.releasing) ? oldSelf.releasing : []) && (has(self.fenced) ? self.fenced : []) == (has(oldSelf.fenced) ? oldSelf.fenced : []))",message="every change of attach must set epoch to the old epoch plus one"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.writerNode) || oldSelf.writerNode.size() == 0 || (has(self.writerNode) && self.writerNode == oldSelf.writerNode) || !has(self.nodes) || !(oldSelf.writerNode in self.nodes) || (has(oldSelf.nodes) && self.nodes.size() == 2 && self.nodes == oldSelf.nodes && has(self.writerNode) && self.writerNode in self.nodes)",message="writerNode may change only when the old writer leaves nodes in the same write, or to the other member of two unchanged nodes"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.nodes) || oldSelf.nodes.all(n, (has(self.nodes) && n in self.nodes) || (has(self.releasing) && self.releasing.exists(r, r.node == n && r.sinceEpoch == self.epoch)) || (has(self.fenced) && self.fenced.exists(f, f.node == n && f.epoch == self.epoch)))",message="a node that leaves nodes must enter releasing with sinceEpoch equal to the new epoch, or fenced"
type SharedVolumeAttach struct {
	// epoch is incremented by one on every change of this struct.
	// +kubebuilder:default=0
	// +kubebuilder:validation:Minimum=0
	// +optional
	Epoch int64 `json:"epoch"`

	// nodes may map the LV. At most two: one, and a second only for a
	// second ReadWriteMany consumer.
	// +kubebuilder:validation:MaxItems=2
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=253
	// +listType=set
	// +optional
	Nodes []string `json:"nodes,omitempty"`

	// writerNode is, for qcow2, the member of nodes whose storage daemon
	// opens the image. Empty for raw.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	WriterNode string `json:"writerNode,omitempty"`

	// releasing are nodes removed from nodes that have not confirmed yet.
	// +kubebuilder:validation:MaxItems=2
	// +listType=map
	// +listMapKey=node
	// +optional
	Releasing []SharedVolumeRelease `json:"releasing,omitempty"`

	// fenced are nodes overruled on fence evidence.
	// +kubebuilder:validation:MaxItems=64
	// +listType=map
	// +listMapKey=node
	// +optional
	Fenced []SharedVolumeFence `json:"fenced,omitempty"`
}

// SharedVolumeSpec is the desired state of one LV of a shared space.
//
// +kubebuilder:validation:XValidation:rule="self.format == 'qcow2' || !has(self.attach.writerNode) || self.attach.writerNode.size() == 0",message="writerNode is set only for qcow2 volumes"
type SharedVolumeSpec struct {
	// sharedSpaceID names the SharedSpace the LV lives in.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="sharedSpaceID is immutable"
	// +required
	SharedSpaceID string `json:"sharedSpaceID"`

	// resourceDefinition is the definition's name as given on the wire.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="resourceDefinition is immutable"
	// +required
	ResourceDefinition string `json:"resourceDefinition"`

	// volumeNumber is the volume's number in the definition.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="volumeNumber is immutable"
	// +required
	VolumeNumber int32 `json:"volumeNumber"`

	// format is raw (thick) or qcow2 (thin).
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="format is immutable"
	// +required
	Format SharedVolumeFormat `json:"format"`

	// virtualSizeKib is the size the consumer sees.
	// +kubebuilder:validation:Minimum=1
	// +required
	VirtualSizeKib int64 `json:"virtualSizeKib"`

	// physicalSizeKib is the floor for the LV size. It never decreases.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:XValidation:rule="self >= oldSelf",message="physicalSizeKib never decreases"
	// +required
	PhysicalSizeKib int64 `json:"physicalSizeKib"`

	// maxPhysicalSizeKib is, for qcow2, the fully allocated size.
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxPhysicalSizeKib int64 `json:"maxPhysicalSizeKib,omitempty"`

	// attach says who may map the LV.
	// +kubebuilder:default={}
	// +optional
	Attach SharedVolumeAttach `json:"attach"`
}

// SharedVolumeFinalizer holds a SharedVolume until its coordinator has
// removed the LV.
const SharedVolumeFinalizer = "blockstor.org/shared-volume"

// SharedVolumeConditionCreated is False with a reason while the LV cannot
// be created yet, for example a qcow2 volume before thin volumes are
// served.
const SharedVolumeConditionCreated = "Created"

const (
	// SharedVolumeConditionImageFull is True while a qcow2 volume's LV is
	// at its cap and the image has written past the size of a fully
	// allocated image: leaked clusters take the headroom, and the image
	// cannot grow until `qemu-img check -r leaks` frees them
	// (docs/shared-lun-qcow2.md 4.3).
	SharedVolumeConditionImageFull = "ImageFull"
	// SharedVolumeConditionContended is True while the image of a qcow2
	// volume changes hands between nodes more than a few times a minute
	// (docs/shared-lun-qcow2.md 9.5). Absent on a volume that was never
	// contended.
	SharedVolumeConditionContended = "Contended"
	// SharedVolumeConditionExtendFailed is True while the coordinator
	// cannot grow the volume's LV to the size it needs, for example
	// because the volume group is full (docs/shared-lun-qcow2.md 7.4).
	// Absent on a volume whose extension never failed.
	SharedVolumeConditionExtendFailed = "ExtendFailed"
)

// SharedVolumePhase is the lifecycle phase of a shared volume.
// +kubebuilder:validation:Enum=Creating;Ready;Deleting;Failed
type SharedVolumePhase string

const (
	// SharedVolumePhaseCreating is set while the coordinator creates the LV.
	SharedVolumePhaseCreating SharedVolumePhase = "Creating"
	// SharedVolumePhaseReady is set once the LV exists under its final name.
	SharedVolumePhaseReady SharedVolumePhase = "Ready"
	// SharedVolumePhaseDeleting is set while the LV is removed.
	SharedVolumePhaseDeleting SharedVolumePhase = "Deleting"
	// SharedVolumePhaseFailed is set when the LV cannot be created.
	SharedVolumePhaseFailed SharedVolumePhase = "Failed"
)

// SharedVolumeStatus is the observed state of a shared volume, written
// by the coordinator of its space.
type SharedVolumeStatus struct {
	// phase is the lifecycle phase.
	// +optional
	Phase SharedVolumePhase `json:"phase,omitempty"`

	// creatingNode is set while the coordinator has the LV mapped for
	// create.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	CreatingNode string `json:"creatingNode,omitempty"`

	// physicalSizeKib is the LV's current size.
	// +optional
	PhysicalSizeKib int64 `json:"physicalSizeKib,omitempty"`

	// lvUUID is the LV's UUID. Set once.
	// +kubebuilder:validation:MaxLength=64
	// +optional
	LVUUID string `json:"lvUUID,omitempty"`

	// conditions represent the current state of the volume.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.lvUUID) || oldSelf.status.lvUUID.size() == 0 || (has(self.status) && has(self.status.lvUUID) && self.status.lvUUID == oldSelf.status.lvUUID)",message="status.lvUUID is immutable once set"
// +kubebuilder:printcolumn:name="Space",type=string,JSONPath=`.spec.sharedSpaceID`
// +kubebuilder:printcolumn:name="Definition",type=string,JSONPath=`.spec.resourceDefinition`
// +kubebuilder:printcolumn:name="Format",type=string,JSONPath=`.spec.format`
// +kubebuilder:printcolumn:name="Epoch",type=integer,JSONPath=`.spec.attach.epoch`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// SharedVolume is one LV of a shared space: its format, its sizes, and
// who may map it. Its lifetime is explicit and independent of the
// Resources that attach it (docs/shared-lun.md, D12).
type SharedVolume struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of SharedVolume
	// +required
	Spec SharedVolumeSpec `json:"spec"`

	// status defines the observed state of SharedVolume
	// +optional
	Status SharedVolumeStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// SharedVolumeList contains a list of SharedVolume.
type SharedVolumeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []SharedVolume `json:"items"`
}

func init() {
	SchemeBuilder.Register(&SharedVolume{}, &SharedVolumeList{})
}
