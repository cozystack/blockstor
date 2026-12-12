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

package v1

import (
	"encoding/json"
	"strconv"
	"strings"
)

// Resource is a single replica of a ResourceDefinition placed on a node.
// linstor-csi reads this heavily via /v1/view/resources during volume
// reconciliation.
//
// LayerObject is a single layer-stack descriptor — upstream LINSTOR's
// `layer_object` is a SINGLE ResourceLayer, not a list. The Python CLI
// dereferences `rsc.layer_data.layer_stack` unconditionally on
// `linstor r list`, so emitting nothing crashes the CLI with
// AttributeError.
type Resource struct {
	Name     string            `json:"name"`
	NodeName string            `json:"node_name"`
	Props    map[string]string `json:"props,omitempty"`
	Flags    []string          `json:"flags,omitempty"`

	// State is always sent, as `{}` when nothing in it is known.
	// linstor-csi counts a replica without a state object as faulty
	// and raises VolumeConditionAbnormal for its volume. LINSTOR
	// sends `{}` for a STORAGE-topped replica, whose in_use it never
	// learns, so an empty state must stay on the wire.
	State       ResourceState  `json:"state"`
	UUID        string         `json:"uuid,omitempty"`
	LayerObject *ResourceLayer `json:"layer_object,omitempty"`

	// Annotations carries the K8s-native metadata.annotations of the
	// backing Resource CRD. Used by Bug 67's `PeerChangedAnnotation`
	// signal: the REST `handleResourceDelete` writer stamps a fresh
	// RFC3339Nano timestamp on every surviving sibling so the satellite
	// reconciler's local-Resource watch fires and re-derives the peer
	// set without the removed replica. Round-tripped through the K8s
	// store via Get/Update so the bump survives the Update merge.
	// Other annotation keys (operator-supplied, CSI metadata) round
	// trip too, but Resource-level annotations are otherwise unused on
	// the wire — Python CLI and golinstor both ignore the field.
	Annotations map[string]string `json:"annotations,omitempty"`

	// ToggleDiskCancel mirrors CRD `Spec.ToggleDiskCancel`. Set by
	// the REST shim when the operator issues `linstor r td --cancel`
	// (upstream LINSTOR shape) — the satellite reconciler observes
	// it and unwinds an in-flight diskless→diskful conversion.
	// Bug 40. The CSI driver never sets this; only the REST surface
	// flips it.
	ToggleDiskCancel bool `json:"toggle_disk_cancel,omitempty"`

	// SatelliteIncarnation names the satellite process that reported
	// the runtime state this replica carries (CRD
	// `Status.SatelliteIncarnation`). Not on the wire: it only lets a
	// read tell a report from the running satellite from one an earlier
	// process left behind (ForgetStaleSatelliteState).
	SatelliteIncarnation string `json:"-"`

	// KernelSlotDestroyed is set when the satellite last saw the
	// replica's DRBD kernel resource destroyed (CRD Condition
	// KernelLoaded=False) and the stored status agrees: no volume
	// keeps a disk state and no peer link is left. Not on the wire:
	// like SatelliteIncarnation it only tells a read to answer the
	// replica with no satellite state (ForgetStaleSatelliteState).
	KernelSlotDestroyed bool `json:"-"`

	// Shared mirrors the CRD's Status.Shared: the satellite's report
	// about its attachment of each volume in a pool of a shared kind
	// (docs/shared-lun.md 6.1). Not on the wire; the attach gate reads
	// it.
	Shared []SharedAttachment `json:"-"`

	// Volumes is the per-replica volume slice — sourced from
	// Resource.Status.Volumes which the satellite observer writes.
	// Upstream LINSTOR's `Resource` carries volumes inline; the
	// Python CLI's rsc_state derivation reads
	// `rsc.volumes[i].state.disk_state` and gates the Conns column
	// + `--faulty` filter on whether at least one disk_state is
	// present. Without Volumes, every resource appears as "Unknown"
	// and Conns silently hides peer-connection state.
	//
	// Bug 137 follow-up: NO `omitempty` — diskless / TIE_BREAKER
	// replicas have no satellite-written Volumes rows (no local
	// backing storage), and python-linstor's `responses.py` reads
	// `rsc._rest_data['volumes']` unconditionally and walks the
	// entries. The wire contract is: the `volumes` key is ALWAYS
	// present, even if the slice is `[]`. Initial Bug 137 commit
	// kept `omitempty` and relied on slice-init to non-nil for
	// option (B); that doesn't help because Go's `omitempty`
	// considers a zero-length slice "empty" regardless of nil-ness,
	// so a fresh diskful replica before the satellite has reported
	// volumes (empty slice from the in-memory store) still loses
	// the wire key under `omitempty`.
	Volumes []Volume `json:"volumes"`

	// DeletedVolumes mirrors the CRD's Status.DeletedVolumes: the volumes
	// this replica's satellite deleted because their volume definition is
	// flagged DELETE, each with the deleteID it acted on. Not on the wire;
	// the volume definition delete reads it to know which replicas are
	// done.
	DeletedVolumes []DeletedVolume `json:"-"`

	// EffectiveProps is the merged Controller→RG→RD→Resource view
	// of the property bag for this replica. Populated on the
	// `/v1/view/resources` aggregate GET path; ignored on writes.
	// Drives the `(R)` inherited-property marker in
	// `linstor r lp <rd> <node>`.
	EffectiveProps EffectiveProperties `json:"effective_props,omitempty"`

	// CreateTimestamp is the replica creation time in unix
	// milliseconds, sourced from the backing Resource CRD's
	// metadata.creationTimestamp. Upstream LINSTOR populates the same
	// `create_timestamp` field — the Python CLI renders it as the
	// `CreatedOn` column (dividing by 1000) on `linstor r list`.
	// blockstor previously left it unset, so CreatedOn was empty.
	// Per-replica: each node's Resource CRD carries its own creation
	// time, matching upstream's per-resource timestamp. Set only on
	// the read path (crdToWireResource); ignored on writes.
	CreateTimestamp int64 `json:"create_timestamp,omitempty"`

	// ApplyFailure is the error of the satellite's last apply pass on
	// this replica, nil when that pass succeeded (Resource status).
	// Internal: LINSTOR reports a satellite's error in the answer to
	// the call that triggered the pass, and this is what lets a
	// resize do the same.
	ApplyFailure *ApplyFailure `json:"-"`

	// PeerSlots is the replica's DRBD peer-slot count, zero when it has
	// none recorded (created before blockstor recorded one, with 15).
	// Set on reads only: the controller records it, copying it from the
	// definition. It reaches the wire in `layer_object.drbd.peer_slots`.
	PeerSlots int32 `json:"-"`
}

// ApplyFailure is the error of a failed satellite apply pass, with the
// definition size of each volume that pass was applying.
type ApplyFailure struct {
	Message  string
	SizesKib map[int32]int64
}

// ResourceState is the runtime state surface of a Resource.
type ResourceState struct {
	// InUse is intentionally a pointer with no omitempty: upstream
	// LINSTOR (and the Python CLI's Usage column) read it as a
	// tri-state — true=Primary, false=Secondary, unset=satellite
	// hasn't reported yet. Plain bool with omitempty would always
	// serialize as "absent" for Secondary, which the CLI shows as
	// an empty Usage column instead of the expected `Unused`.
	InUse *bool `json:"in_use,omitempty"`

	// DrbdState is the current DRBD role/connection state observed by
	// the satellite via `drbdsetup events2` — `UpToDate`, `Outdated`,
	// `Connected`, `Failed`, etc. Phase 10.2: this lives in Status,
	// not Spec; satellite writes it via the Status subresource so a
	// concurrent Spec mutation (auto-diskful, resize) can't clobber
	// it and vice-versa.
	DrbdState string `json:"drbd_state,omitempty"`

	// ToggleDiskRetries is the satellite-incremented retry counter
	// for the in-flight diskless→diskful conversion on this replica.
	// Surfaces upstream LINSTOR's `Resource.toggle_disk_retries`
	// shape so `linstor r l` users can spot a permanently-stuck
	// toggle. 0 means either no conversion in flight or the last
	// conversion completed. Bug 39.
	ToggleDiskRetries int32 `json:"toggle_disk_retries,omitempty"`

	// Suspended is the per-replica "LUKS-stack blocked on master
	// passphrase" marker the REST /v1/view/resources view stamps
	// when the resource carries a LUKS layer but the controller
	// process has not yet been unlocked (passphrase Secret exists,
	// but the in-memory unlock flag is false — fresh controller
	// restart). The CLI surfaces this as Suspended in the State
	// column; once the operator PATCHes the master passphrase the
	// view flips to Suspended=false, rendered as Available.
	// Scenario 6.W13.
	//
	// Tri-state semantics on the wire (pointer, omitempty):
	//   nil   — no LUKS layer in the stack; field never surfaces.
	//   true  — LUKS layer present, controller still locked.
	//   false — LUKS layer present, controller unlocked.
	Suspended *bool `json:"suspended,omitempty"`
}

// ResourceWithVolumes is the shape `/v1/view/resources` returns — Resource
// plus the per-volume runtime details. linstor-csi expects this exact key
// (`volumes`) on the same level as the embedded Resource fields.
//
// Bug 137 follow-up: NO `omitempty` here either — Go's encoding/json
// picks the outermost tagged field when an embedded struct and the
// outer wrapper declare the same JSON name, so this is the field that
// actually wins on the wire. Mirrors the parent Resource.Volumes
// contract so the `volumes` key is always present (even as `[]`)
// regardless of replica flags or satellite-observation latency.
type ResourceWithVolumes struct {
	Resource

	Volumes []Volume `json:"volumes"`
}

// Volume is a single volume of a placed resource (replica) on a node.
//
// Bug 112: `allocated_size_kib` MUST always be emitted as an int —
// never absent, never null. The python CLI's `vlm.allocated_size`
// property is `_rest_data.get('allocated_size_kib')` (linstor/
// responses.py:1602), so a Go-zero collapsing to omitted under
// `omitempty` returned None to the caller, and
// `SizeCalc.approximate_size_string(None)` crashed `linstor n
// describe`. The wire contract is: present as int, default 0 when the
// satellite hasn't reported usage yet.
type Volume struct {
	VolumeNumber int32             `json:"volume_number"`
	StoragePool  string            `json:"storage_pool_name,omitempty"`
	DevicePath   string            `json:"device_path,omitempty"`
	AllocatedKib int64             `json:"allocated_size_kib"`
	UsableKib    int64             `json:"usable_size_kib,omitempty"`
	Props        map[string]string `json:"props,omitempty"`
	Flags        []string          `json:"flags,omitempty"`
	UUID         string            `json:"uuid,omitempty"`
	State        VolumeState       `json:"state,omitzero"`

	// ProviderKind is the provider kind of the volume's storage pool as
	// LINSTOR clients see it (WireProviderKind): DISKLESS on a diskless
	// replica, LVM and LVM_THIN for the shared kinds. The store leaves
	// it empty; the REST views fill it from the pool. linstor-csi reads
	// it to decide whether a volume of a shared pool may be active on
	// several nodes at once (SupportsConcurrentActivation).
	ProviderKind string `json:"provider_kind,omitempty"`

	// LayerDataList is the per-volume layer-stack the Python CLI's
	// `volume_expects_disk_state` reads to decide whether the State
	// column should trust the observed `state.disk_state`. Without
	// at least one entry whose `type` is `DRBD`, the CLI falls back
	// to a literal "Created" regardless of what disk_state we set.
	// listMapKey type matches upstream's repeated layer_data shape.
	LayerDataList []VolumeLayerData `json:"layer_data_list,omitempty"`

	// AppliedSizeKib is the volume definition size the satellite has
	// finished applying on this replica (Resource status), 0 when it
	// never reported one. Internal: LINSTOR has no such field, it is
	// what the REST layer reads to answer a resize only once the
	// device has grown.
	AppliedSizeKib int64 `json:"-"`
}

// VolumeLayerData mirrors upstream LINSTOR's per-volume layer
// descriptor (VolumeLayer): a `type` (DRBD/STORAGE/LUKS/…) plus the
// layer's `data`. LINSTOR sends `data` on every entry, and python
// linstor 1.29 reads it unconditionally (Volume.layer_data indexes
// entry["data"] for DRBD, STORAGE and LUKS), so `linstor r l` and `v l`
// crash with KeyError 'data' on an entry without one. Volume's
// MarshalJSON fills an entry nobody filled from the volume itself; the
// REST layer stamps the STORAGE entry of a replica with a disk with the
// sizes linstor-csi adds up to the capacity a thin pool has promised
// (ReservedCapacity) when a StorageClass sets overProvision.
type VolumeLayerData struct {
	Type string              `json:"type"`
	Data *VolumeLayerPayload `json:"data,omitempty"`
}

// VolumeLayerPayload is the `data` of one VolumeLayerData entry: the
// fields of LINSTOR's DrbdVolume, LUKSVolume and StorageVolume that
// blockstor knows, by the entry's type. The ones python linstor reads
// with a plain index are always present: device_path and both sizes,
// and drbd_volume_definition on a DRBD entry.
type VolumeLayerPayload struct {
	// DrbdVolumeDefinition is set on a DRBD entry only.
	DrbdVolumeDefinition *DrbdVolumeDefinitionData `json:"drbd_volume_definition,omitempty"`

	// VolumeNumber is set on every entry but a DRBD one, which carries
	// it inside DrbdVolumeDefinition, as LINSTOR's schema does.
	VolumeNumber *int32 `json:"volume_number,omitempty"`

	DevicePath       string `json:"device_path"`
	AllocatedSizeKib int64  `json:"allocated_size_kib"`
	UsableSizeKib    int64  `json:"usable_size_kib"`
	DiskState        string `json:"disk_state,omitempty"`
}

// DrbdVolumeDefinitionData is LINSTOR's DrbdVolumeDefinition, the
// DRBD side of a volume definition.
type DrbdVolumeDefinitionData struct {
	ResourceNameSuffix string `json:"resource_name_suffix"`
	VolumeNumber       int32  `json:"volume_number"`
	MinorNumber        int32  `json:"minor_number"`
}

// drbdDevicePrefix is the device path of a DRBD minor without its
// number.
const drbdDevicePrefix = "/dev/drbd"

// MarshalJSON gives every layer entry of the volume a `data` object:
// one the REST layer stamped is sent as is, any other is built from
// the volume's own fields. The device path and the disk state belong
// to the top layer, which is the device the volume exposes; a layer
// below it gets the sizes only. A DRBD entry's minor is read off its
// /dev/drbd<minor> device path, 0 while the volume has none.
//
// The receiver is a value: a volume handed to the encoder on its own, as
// the single-volume GET does, is not addressable, and a pointer method
// would not be called for it.
func (v Volume) MarshalJSON() ([]byte, error) { //nolint:gocritic // hugeParam: see above
	type plain Volume

	out := plain(v)

	if len(v.LayerDataList) > 0 {
		out.LayerDataList = make([]VolumeLayerData, len(v.LayerDataList))

		for i, layer := range v.LayerDataList {
			if layer.Data == nil {
				layer.Data = v.layerPayload(layer.Type, i == 0)
			}

			out.LayerDataList[i] = layer
		}
	}

	return json.Marshal(out) //nolint:wrapcheck // a json.Marshaler's error is reported by encoding/json
}

// layerPayload builds the data of one layer entry from the volume.
func (v *Volume) layerPayload(kind string, top bool) *VolumeLayerPayload {
	payload := &VolumeLayerPayload{
		AllocatedSizeKib: v.AllocatedKib,
		UsableSizeKib:    v.UsableKib,
	}

	if top {
		payload.DevicePath = v.DevicePath
		payload.DiskState = v.State.DiskState
	}

	if !strings.EqualFold(kind, LayerKindDRBD) {
		number := v.VolumeNumber
		payload.VolumeNumber = &number

		return payload
	}

	payload.DrbdVolumeDefinition = &DrbdVolumeDefinitionData{VolumeNumber: v.VolumeNumber}

	digits, ok := strings.CutPrefix(v.DevicePath, drbdDevicePrefix)
	if !ok {
		return payload
	}

	minor, err := strconv.ParseInt(digits, 10, 32)
	if err == nil {
		payload.DrbdVolumeDefinition.MinorNumber = int32(minor)
	}

	return payload
}

// VolumeState is the runtime state surface of a Volume.
type VolumeState struct {
	DiskState string `json:"disk_state,omitempty"`

	// CurrentGi is the DRBD-9 generation identifier reported by
	// `drbdsetup events2 --full` for this replica's local volume.
	// The controller reads it when adding a new replica to skip the
	// full initial-sync (Phase 8.1).
	CurrentGi string `json:"current_gi,omitempty"`

	// OutOfSyncKib is the largest out-of-sync count over this
	// volume's peers, as `drbdsetup events2 --statistics` peer-device
	// frames report it. 0 means in sync with every peer. It is not a
	// resync progress once a replica has more than one peer; that is
	// ReplicationStates[peer].DonePercentage. While the volume is
	// UpToDate and no peer resyncs with the replica, a change that
	// keeps the count non-zero can arrive up to 5 minutes late; a
	// change to or from 0, and any change during a resync, arrives at
	// once.
	OutOfSyncKib int64 `json:"out_of_sync_kib,omitempty"`

	// ReplicationStates is the per-peer replication-state map the
	// Python CLI reads for the `linstor v list` Repl column. Keyed
	// by peer node name. When every peer is `Established`, the CLI
	// renders the column as `Established(N)`; non-uniform states
	// surface per-peer with optional sync-progress percentages.
	ReplicationStates map[string]ReplicationState `json:"replication_states,omitempty"`
}

// ReplicationState is one entry of VolumeState.ReplicationStates:
// the DRBD-9 replication state to a single peer plus an optional
// sync-progress percentage. Mirrors upstream LINSTOR's
// `ReplicationState` REST shape.
type ReplicationState struct {
	// ReplicationState is the DRBD-9 replication-state token:
	// `Established`, `SyncSource`, `SyncTarget`, `PausedSync*`,
	// `VerifyS/T`, `Ahead`, `Behind`, `Off`, `WFBitMap*`, etc.
	ReplicationState string `json:"replication_state,omitempty"`

	// DonePercentage is DRBD's `done` for the resync running with
	// this peer, in [0, 100], measured against that resync's total.
	// nil while no resync with the peer runs; the CLI renders "?"
	// for a syncing peer without it.
	DonePercentage *float64 `json:"done_percentage,omitempty"`
}

// VolumeObservation carries per-volume observed state propagated from
// the satellite's events2 observer into the store. Used by SetState
// to update per-volume Status fields without touching Spec.
type VolumeObservation struct {
	VolumeNumber int32
	State        VolumeState
}

// ResourceModify is the upstream payload for `linstor r set-property`
// / golinstor's ResourceService.Modify. golinstor and the python CLI
// send a `GenericPropsModify` envelope (override_props / delete_props
// / delete_namespaces); the merge path on the server side picks up
// only those keys.
//
// Bug 163 (DisallowUnknownFields, P0): operators doing
// `curl GET /v1/resource-definitions/{rd}/resources/{node} | jq | curl PUT`
// round-trip the full read-side Resource shape verbatim — every key the
// GET emits (name, node_name, props, flags, state, uuid, layer_object,
// volumes, effective_props, annotations, toggle_disk_cancel) must be
// tolerated on the modify endpoint so DisallowUnknownFields doesn't
// reject the fetched body. The path's `{rd}` + `{node}` segments are
// the authoritative target; only override_props / delete_props /
// delete_namespaces drive the merge — the rest are informational and
// ignored by the handler.
type ResourceModify struct {
	GenericPropsModify

	Name             string            `json:"name,omitempty"`
	NodeName         string            `json:"node_name,omitempty"`
	Props            map[string]string `json:"props,omitempty"`
	Flags            []string          `json:"flags,omitempty"`
	State            ResourceState     `json:"state,omitzero"`
	UUID             string            `json:"uuid,omitempty"`
	LayerObject      *ResourceLayer    `json:"layer_object,omitempty"`
	Annotations      map[string]string `json:"annotations,omitempty"`
	ToggleDiskCancel bool              `json:"toggle_disk_cancel,omitempty"`
	// DrbdTiebreaker and DrbdClient (REST 1.28) turn a diskless replica
	// into a tiebreaker or a diskless replica without a quorum vote, or
	// back. blockstor refuses both, apart from drbd_client=false, which
	// every replica here already is.
	DrbdTiebreaker *bool `json:"drbd_tiebreaker,omitempty"`
	DrbdClient     *bool `json:"drbd_client,omitempty"`
	// NO `omitempty` here: mirrors Resource.Volumes / ResourceWithVolumes.Volumes
	// (Bug 137 follow-up). GET emits `volumes` even when nil/empty;
	// the operator's round-trip pipes the same wire shape back.
	Volumes        []Volume            `json:"volumes,omitempty"`
	EffectiveProps EffectiveProperties `json:"effective_props,omitempty"`
}

// StoragePoolModify is the upstream payload for `linstor sp
// set-property` / golinstor's StoragePoolService.Modify. The merge
// path uses override_props / delete_props / delete_namespaces from
// the embedded GenericPropsModify.
//
// Bug 163 (DisallowUnknownFields, P0): operators round-trip the
// `GET /v1/nodes/{node}/storage-pools/{pool}` response shape verbatim
// through PUT. Every read-side key (storage_pool_name, node_name,
// provider_kind, props, static_traits, free_capacity, total_capacity,
// free_space_mgr_name, shared_space, reports, supports_snapshots,
// external_locking, uuid, state) must be tolerated; the path's
// `{node}` + `{pool}` segments stay authoritative.
type StoragePoolModify struct {
	GenericPropsModify

	StoragePoolName  string            `json:"storage_pool_name,omitempty"`
	NodeName         string            `json:"node_name,omitempty"`
	ProviderKind     string            `json:"provider_kind,omitempty"`
	Props            map[string]string `json:"props,omitempty"`
	StaticTraits     map[string]string `json:"static_traits,omitempty"`
	FreeCapacity     int64             `json:"free_capacity,omitempty"`
	TotalCapacity    int64             `json:"total_capacity,omitempty"`
	FreeSpaceMgrName string            `json:"free_space_mgr_name,omitempty"`
	SharedSpaceID    string            `json:"shared_space,omitempty"`
	Reports          []APICallRc       `json:"reports,omitempty"`
	SupportsSnapshot bool              `json:"supports_snapshots,omitempty"`
	ExternalLocking  bool              `json:"external_locking,omitempty"`
	UUID             string            `json:"uuid,omitempty"`
	State            string            `json:"state,omitempty"`
}

// PromoteWitnessFlags returns the Flags slice for a diskless / TIE_BREAKER
// witness promoted to diskful, plus whether the input was actually a
// diskless witness. It is the single source of truth for the
// "witness → diskful" flag transition shared by the explicit
// `linstor r c <node> <rd> --storage-pool ...` toggle-disk path
// (pkg/rest.promoteDisklessReplica) and the autoplace path
// (pkg/placer, when `--auto-place +1` lands on a node that already
// holds the auto-tiebreaker witness — corner-D2b).
//
// wantDiskful=true drops both DISKLESS and TIE_BREAKER (full promote to
// diskful). wantDiskful=false drops only TIE_BREAKER and keeps DISKLESS
// (the linstor-csi make-available fallback: a plain DISKLESS replica,
// no longer a controller-owned witness). The second return is true when
// at least one of DISKLESS / TIE_BREAKER was present, so callers can
// distinguish "promoted a witness" from "the replica was already
// diskful" (a real conflict the caller must surface as 409).
//
// The input slice is never mutated — a fresh slice is returned.
func PromoteWitnessFlags(flags []string, wantDiskful bool) ([]string, bool) {
	wasDiskless := false
	keep := make([]string, 0, len(flags))

	for _, flag := range flags {
		switch flag {
		case ResourceFlagTieBreaker:
			wasDiskless = true
		case ResourceFlagDiskless:
			wasDiskless = true

			if wantDiskful {
				continue
			}

			keep = append(keep, flag)
		default:
			keep = append(keep, flag)
		}
	}

	return keep, wasDiskless
}

// DeletedVolume is one replica's confirmation that it deleted the volume of
// a volume definition flagged DELETE.
type DeletedVolume struct {
	VolumeNumber int32
	DeleteID     string
}

// ConfirmedVolumeDelete reports whether the replica confirmed deleting
// volume vn under deleteID.
func (r *Resource) ConfirmedVolumeDelete(vn int32, deleteID string) bool {
	for _, d := range r.DeletedVolumes {
		if d.VolumeNumber == vn && d.DeleteID == deleteID {
			return true
		}
	}

	return false
}

// SharedAttachment is one node's report about one volume of a definition
// in a shared pool, mirroring the CRD's ResourceSharedStatus. Every epoch
// in it names the SharedVolume attach epoch the report answers.
type SharedAttachment struct {
	VolumeNumber             int32
	ObservedEpoch            int64
	State                    string
	ReleasedEpoch            int64
	ImageOpenEpoch           *int64
	ForwardStoppedEpoch      int64
	RefreshedSizeKib         int64
	RequestedPhysicalSizeKib int64
	ForwardEndpoint          string
	Waiting                  bool
	Holder                   string
	// TopID is the top the growth fields were measured on
	// (docs/shared-lun-snapshots.md S21).
	TopID string
	// Cut is how the cut of the volume's switch ended (S24); nil while
	// it has not, or the volume has none.
	Cut *SharedCut
	// Layers are the writer's reports of the frozen layers a merge
	// writes (docs/shared-lun-snapshots.md 4.1, 8.2).
	Layers []SharedLayerReport
	// Merge is the writer's report of the job of the volume's
	// spec.merge (8.2); nil without one.
	Merge *SharedMerge
}

// SharedLayerReport mirrors the CRD's ResourceSharedLayerStatus.
type SharedLayerReport struct {
	ID                       string
	RequestedPhysicalSizeKib int64
	AllocatedKib             int64
	RefreshedSizeKib         int64
}

// SharedMerge mirrors the CRD's ResourceSharedMerge.
type SharedMerge struct {
	Kind    string
	Layer   string
	Into    string
	State   string
	Message string
}

// SharedCut is the writer's word on a cut of a group snapshot, mirroring
// the CRD's ResourceSharedCut.
type SharedCut struct {
	ID      string
	Result  string
	Message string
}
