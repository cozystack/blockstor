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

// SharedVolumeTop is the writable layer of a qcow2 volume: the image its
// daemon opens read-write (docs/shared-lun-snapshots.md 4.1).
type SharedVolumeTop struct {
	// id names the LV and the block graph's nodes: 8 hex digits.
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{8}$`
	// +kubebuilder:validation:MaxLength=8
	// +required
	ID string `json:"id"`

	// lvName is the top's LV: bsl_<id>.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=127
	// +required
	LVName string `json:"lvName"`

	// physicalSizeKib is the floor of this top's LV. It never decreases
	// while id is unchanged.
	// +kubebuilder:validation:Minimum=0
	// +required
	PhysicalSizeKib int64 `json:"physicalSizeKib"`

	// pristine is true only for a top that no daemon has written (S9).
	// Absent means not pristine.
	// +optional
	Pristine bool `json:"pristine,omitempty"`
}

// SharedChainEntry is one frozen layer of a volume's chain.
type SharedChainEntry struct {
	// layer is the SharedLayer's name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=127
	// +required
	Layer string `json:"layer"`

	// id is the layer's id.
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{8}$`
	// +kubebuilder:validation:MaxLength=8
	// +required
	ID string `json:"id"`

	// lvName is the layer's LV.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=127
	// +required
	LVName string `json:"lvName"`
}

// SharedVolumeMergeKind is the kind of a merge (S15).
// +kubebuilder:validation:Enum=stream;commit
type SharedVolumeMergeKind string

const (
	// SharedVolumeMergeStream streams a layer into the volume's top.
	SharedVolumeMergeStream SharedVolumeMergeKind = "stream"
	// SharedVolumeMergeCommit commits a frozen layer into its backing.
	SharedVolumeMergeCommit SharedVolumeMergeKind = "commit"
)

// SharedVolumeMerge is a merge in progress in the volume's writer, by
// layer ids (8.2).
type SharedVolumeMerge struct {
	// kind is stream or commit.
	// +required
	Kind SharedVolumeMergeKind `json:"kind"`

	// layer is the id of the hidden layer merged away.
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{8}$`
	// +kubebuilder:validation:MaxLength=8
	// +required
	Layer string `json:"layer"`

	// into is the id of the layer whose content survives the merge: the
	// top for a stream, the frozen layer above the merged one (whose
	// clusters the commit copies down) for a commit.
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{8}$`
	// +kubebuilder:validation:MaxLength=8
	// +required
	Into string `json:"into"`
}

// MaxChainEntries bounds a volume's chain in the API. It is not the
// depth at which a volume is flagged (MaxChainDepth), and nothing refuses
// a snapshot below it (docs/shared-lun-snapshots.md S17, S26).
const MaxChainEntries = 64

// MaxChainDepth is the depth beyond which a volume carries ChainDeep
// (S17, owner).
const MaxChainDepth = 8

// SharedVolumeSpec is the desired state of one LV of a shared space.
//
// +kubebuilder:validation:XValidation:rule="self.format == 'qcow2' || !has(self.attach.writerNode) || self.attach.writerNode.size() == 0",message="writerNode is set only for qcow2 volumes"
// +kubebuilder:validation:XValidation:rule="self.format == 'qcow2' || (!has(self.top) && !has(self.chain) && !has(self.merge))",message="top, chain and merge are set only for qcow2 volumes"
// +kubebuilder:validation:XValidation:rule="!has(self.merge) || !has(self.attach.nodes) || self.attach.nodes.size() < 2",message="merge is empty while two nodes are attached"
// +kubebuilder:validation:XValidation:rule="!has(self.merge) || has(self.top)",message="merge needs a top"
// +kubebuilder:validation:XValidation:rule="self.format == 'qcow2' || !has(self.nextTop)",message="nextTop is set only for qcow2 volumes"
// +kubebuilder:validation:XValidation:rule="!has(self.nextTop) || ((!has(self.top) || self.nextTop.id != self.top.id) && (!has(self.chain) || !self.chain.exists(e, e.id == self.nextTop.id)))",message="nextTop is neither the top nor in the chain"
// +kubebuilder:validation:XValidation:rule="!has(self.chain) || self.chain.all(e, self.chain.exists_one(f, f.id == e.id))",message="chain entries are distinct"
// +kubebuilder:validation:XValidation:rule="!has(self.chain) || !has(self.top) || !self.chain.exists(e, e.id == self.top.id)",message="the top is not in the chain"
// +kubebuilder:validation:XValidation:rule="(has(self.top) == has(oldSelf.top) && (!has(self.top) || (self.top.id == oldSelf.top.id && self.top.lvName == oldSelf.top.lvName && (has(self.top.pristine) && self.top.pristine) == (has(oldSelf.top.pristine) && oldSelf.top.pristine)))) && (has(self.chain) == has(oldSelf.chain) && (!has(self.chain) || self.chain == oldSelf.chain)) && (has(self.merge) == has(oldSelf.merge) && (!has(self.merge) || self.merge == oldSelf.merge)) || self.attach.epoch == oldSelf.attach.epoch + 1",message="every change of top, chain or merge sets attach.epoch to the old epoch plus one"
// +kubebuilder:validation:XValidation:rule="(has(self.chain) == has(oldSelf.chain) && (!has(self.chain) || self.chain == oldSelf.chain)) || (has(self.top) && (!has(oldSelf.top) || self.top.id != oldSelf.top.id) && has(self.chain) && (has(oldSelf.chain) ? (self.chain.size() == oldSelf.chain.size() + 1 && oldSelf.chain + [self.chain[self.chain.size() - 1]] == self.chain) : self.chain.size() == 1) && (!has(oldSelf.top) || self.chain[self.chain.size() - 1].id == oldSelf.top.id)) || (has(oldSelf.chain) && has(self.top) && has(oldSelf.top) && self.top.id == oldSelf.top.id && (has(self.chain) ? (self.chain.size() + 1 == oldSelf.chain.size() && oldSelf.chain.exists(r, oldSelf.chain.filter(e, e.id != r.id) == self.chain)) : oldSelf.chain.size() == 1))",message="chain changes only by appending the old top with a new top, or by removing one entry"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.top) || (has(self.top) && (self.top.id == oldSelf.top.id || (has(self.chain) && self.chain[self.chain.size() - 1].id == oldSelf.top.id)))",message="top.id changes only together with the old top appended to the chain"
// +kubebuilder:validation:XValidation:rule="has(oldSelf.top) || !has(self.top) || (has(self.chain) && self.chain.size() == (has(oldSelf.chain) ? oldSelf.chain.size() : 0) + 1)",message="a first top comes only with the image it replaces appended to the chain"
// +kubebuilder:validation:XValidation:rule="(has(self.top) == has(oldSelf.top) && (!has(self.top) || self.top.id == oldSelf.top.id) && (has(self.chain) == has(oldSelf.chain) && (!has(self.chain) || self.chain == oldSelf.chain))) || ((!has(self.attach.nodes) || self.attach.nodes.size() < 2) && (!has(oldSelf.attach.nodes) || oldSelf.attach.nodes.size() < 2))",message="top and chain do not change while two nodes are attached"
// +kubebuilder:validation:XValidation:rule="!has(self.top) || !has(oldSelf.top) || self.top.id != oldSelf.top.id || self.top.physicalSizeKib >= oldSelf.top.physicalSizeKib",message="top.physicalSizeKib never decreases while top.id is unchanged"
// +kubebuilder:validation:XValidation:rule="self.format == 'qcow2' || !has(self.cut)",message="cut is set only for qcow2 volumes"
// +kubebuilder:validation:XValidation:rule="!has(self.cut) || (has(oldSelf.cut) && self.cut == oldSelf.cut) || (has(self.top) && (!has(oldSelf.top) || self.top.id != oldSelf.top.id))",message="cut is set only together with a new top"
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

	// top is, for qcow2, the writable layer. Absent on a volume created
	// before snapshots: its LV is <rd>_<n> (docs/shared-lun-snapshots.md
	// S3).
	// +optional
	Top *SharedVolumeTop `json:"top,omitempty"`

	// chain is, for qcow2, the frozen layers under the top, bottom to
	// top.
	// +kubebuilder:validation:MaxItems=64
	// +listType=atomic
	// +optional
	Chain []SharedChainEntry `json:"chain,omitempty"`

	// merge is a merge in progress in the volume's writer.
	// +optional
	Merge *SharedVolumeMerge `json:"merge,omitempty"`

	// nextTop is, for qcow2, a top the controller asked the coordinator
	// to create before a snapshot records it (docs/shared-lun-snapshots.md
	// S31). It is not under the epoch: nothing maps it until the write
	// that makes it the top, which clears it. One at a time.
	// +optional
	NextTop *SharedVolumeTop `json:"nextTop,omitempty"`

	// cut is, for qcow2, the group snapshot the switch to the current top
	// belongs to (docs/shared-lun-snapshots.md S24, S44): the writer node
	// switches every running volume of the cut under one suspend. Written
	// only together with a new top; cleared when the snapshot ends or the
	// deadline passes. It is not under the epoch.
	// +optional
	Cut *SharedVolumeCut `json:"cut,omitempty"`
}

// MaxCutVolumes is the most volumes one cut holds.
const MaxCutVolumes = 64

// SharedVolumeCut is a cut of a group snapshot, one instant across
// several running volumes of one writer node (S24).
type SharedVolumeCut struct {
	// id names the cut; it is the same on every volume of it.
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{8,32}$`
	// +kubebuilder:validation:MaxLength=32
	// +required
	ID string `json:"id"`

	// node is the node every volume of the cut wrote on when the
	// snapshot was asked for.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Node string `json:"node"`

	// volumes are the SharedVolumes of the cut, sorted. Each carries the
	// cut once its switch is recorded; the writer runs the cut once all
	// do.
	// +kubebuilder:validation:MinItems=2
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MaxLength=253
	// +listType=atomic
	// +required
	Volumes []string `json:"volumes"`

	// deadline: a cut that has not run by then does not run; each of its
	// volumes switches alone and the snapshot fails.
	// +required
	Deadline metav1.Time `json:"deadline"`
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
	// SharedVolumeConditionNextTopCreated is False with a reason while the
	// coordinator cannot create spec.nextTop's LV, and True once it did
	// (docs/shared-lun-snapshots.md S31). The controller fails the
	// snapshot that asked for it on False.
	SharedVolumeConditionNextTopCreated = "NextTopCreated"
)

// SharedVolumeTopStatus is the coordinator's view of a volume's top.
type SharedVolumeTopStatus struct {
	// id is the top's id this status describes.
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{8}$`
	// +kubebuilder:validation:MaxLength=8
	// +required
	ID string `json:"id"`

	// lvUUID is the top LV's UUID. Immutable while id is unchanged.
	// +kubebuilder:validation:MaxLength=64
	// +optional
	LVUUID string `json:"lvUUID,omitempty"`

	// physicalSizeKib is the top LV's current size.
	// +optional
	PhysicalSizeKib int64 `json:"physicalSizeKib,omitempty"`
}

// SharedVolumeConditionChainDeep is True while a volume's chain is deeper
// than MaxChainDepth (docs/shared-lun-snapshots.md S17).
const SharedVolumeConditionChainDeep = "ChainDeep"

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

	// top is the coordinator's view of spec.top.
	// +optional
	Top *SharedVolumeTopStatus `json:"top,omitempty"`

	// nextTop is the coordinator's view of spec.nextTop: set once its LV
	// is created, formatted and tagged (S31).
	// +optional
	NextTop *SharedVolumeTopStatus `json:"nextTop,omitempty"`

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
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.top) || !has(oldSelf.status.top.lvUUID) || oldSelf.status.top.lvUUID.size() == 0 || !has(self.status) || !has(self.status.top) || self.status.top.id != oldSelf.status.top.id || (has(self.status.top.lvUUID) && self.status.top.lvUUID == oldSelf.status.top.lvUUID)",message="status.top.lvUUID is immutable while status.top.id is unchanged"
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
