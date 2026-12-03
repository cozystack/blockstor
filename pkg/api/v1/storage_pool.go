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

import "encoding/json"

// StoragePool mirrors the upstream `StoragePool` shape.
// Field tags match upstream JSON exactly so golinstor unmarshals it.
type StoragePool struct {
	StoragePoolName  string            `json:"storage_pool_name"`
	NodeName         string            `json:"node_name"`
	ProviderKind     string            `json:"provider_kind"`
	Props            map[string]string `json:"props,omitempty"`
	StaticTraits     map[string]string `json:"static_traits,omitempty"`
	FreeCapacity     int64             `json:"free_capacity,omitempty"`
	TotalCapacity    int64             `json:"total_capacity,omitempty"`
	FreeSpaceMgrName string            `json:"free_space_mgr_name,omitempty"`
	// SharedSpaceID groups pools that physically share a backing LUN.
	// Empty = local pool (default). Pools sharing the same value
	// contribute one free-capacity figure to cluster totals (instead
	// of summing). On the old kinds they are anti-affine for the
	// autoplacer; on the shared kinds (IsSharedPoolKind) it names the
	// SharedSpace and the autoplacer keeps a definition inside it.
	// Wire field name matches upstream LINSTOR (`shared_space`).
	SharedSpaceID    string      `json:"shared_space,omitempty"`
	Reports          []APICallRc `json:"reports,omitempty"`
	SupportsSnapshot bool        `json:"supports_snapshots,omitempty"`
	// ExternalLocking is LINSTOR's "something outside arbitrates" flag
	// (cLVM, lvmlockd). blockstor has no such mode: true is refused on
	// create and modify, and the wire always shows false.
	ExternalLocking bool   `json:"external_locking,omitempty"`
	UUID            string `json:"uuid,omitempty"`

	// State is the per-pool health string upstream LINSTOR exposes on
	// the wire (`Ok` / `Faulty` / `Error`). The Python CLI's
	// `storpool_cmds.py:472` reads it as `state_str`. We emit "Faulty"
	// when the satellite has marked the pool missing (Status.PoolMissing
	// on the CRD); otherwise "Ok". Bug 50: without this field, the CLI
	// rendered every pool as Ok even after `zpool destroy`, so the
	// operator had no signal that the backing pool was gone.
	State string `json:"state,omitempty"`

	// PoolMissing is an internal carrier so the placer can drop pools
	// whose backing storage has disappeared on the satellite. Not on
	// the upstream wire; we tag it `json:"-"` to keep responses byte-
	// compatible. Mirrors the CRD's Status.PoolMissing.
	PoolMissing bool `json:"-"`

	// Deleting is an internal carrier, not on the wire: the pool's
	// object is terminating and waits for its satellite's finalizer.
	// Such a pool no longer counts as the node's pool of a shared space
	// (docs/shared-lun.md D26).
	Deleting bool `json:"-"`
}

// APICallRc is the upstream `ApiCallRc` envelope. We define a minimal subset
// here so types compile. Phase 2 will populate it from `golinstor` apiconsts.
type APICallRc struct {
	// RetCode is the LINSTOR-style status mask. golinstor's
	// `client.ApiCallError` decodes this as int64; the upstream
	// `MASK_ERROR` bit makes the value negative on the wire (the
	// high bit of a signed int64), so we use int64 to match.
	RetCode  int64             `json:"ret_code"`
	Message  string            `json:"message,omitempty"`
	Cause    string            `json:"cause,omitempty"`
	Details  string            `json:"details,omitempty"`
	Correc   string            `json:"correction,omitempty"`
	ObjRefs  map[string]string `json:"obj_refs,omitempty"`
	ErrorRep string            `json:"error_report_ids,omitempty"`
}

// MASK_ERROR / MASK_STOR_POOL / FAIL_STOR_POOL_CONFIGURATION_ERROR mirror the
// upstream LINSTOR `ApiConsts` constants of the same name. Exposed on the
// shared API package (rather than pkg/rest, where the rest-internal copies
// live) so the store layer can stamp structured `Reports[]` entries without
// pulling a cyclic dependency on pkg/rest. The values are byte-identical to
// the upstream Java constants — golinstor and the Python CLI both
// pattern-match on them.
const (
	// APICallRcMaskError is upstream `ApiConsts.MASK_ERROR`
	// (`0xC000_0000_0000_0000L`). Negative when stored in int64. The
	// Python CLI's `get_replies_state` treats any entry with this bit
	// as severity ERROR and renders the state column as "Error".
	APICallRcMaskError int64 = -0x4000_0000_0000_0000

	// APICallRcMaskStorPool is upstream `ApiConsts.MASK_STOR_POOL`
	// (`0x0000_0000_0014_0000L`). Tags the entry as "subject =
	// StoragePool" so audit-log greppers can route it.
	APICallRcMaskStorPool int64 = 0x0000_0000_0014_0000

	// APICallRcFailStorPoolConfigurationError is upstream
	// `ApiConsts.FAIL_STOR_POOL_CONFIGURATION_ERROR` (`990 |
	// MASK_ERROR`). Closest semantic match in upstream's catalogue
	// for "the storage pool's backing configuration is broken on the
	// satellite" — exactly the situation `PoolMissing=true` describes
	// after `zpool destroy` / `vgremove` on a backing pool (Bug 83).
	APICallRcFailStorPoolConfigurationError int64 = 990
)

// Storage provider kind constants — the canonical strings LINSTOR uses.
const (
	StoragePoolKindLVM        = "LVM"
	StoragePoolKindLVMThin    = "LVM_THIN"
	StoragePoolKindZFS        = "ZFS"
	StoragePoolKindZFSThin    = "ZFS_THIN"
	StoragePoolKindFile       = "FILE"
	StoragePoolKindFileThin   = "FILE_THIN"
	StoragePoolKindDiskless   = "DISKLESS"
	StoragePoolKindOpenflex   = "OPENFLEX_TARGET" // explicitly out-of-scope (501)
	StoragePoolKindRemoteSPDK = "REMOTE_SPDK"     // explicitly out-of-scope (501)

	// StoragePoolKindSharedLVM and StoragePoolKindSharedLVMThin are an LVM
	// volume group on a LUN several nodes see: thick LVs, and qcow2 images
	// on LVs (docs/shared-lun.md). They are blockstor's own kinds; LINSTOR
	// clients see them as LVM and LVM_THIN with shared_space set, see
	// WireProviderKind.
	StoragePoolKindSharedLVM     = "SHARED_LVM"
	StoragePoolKindSharedLVMThin = "SHARED_LVM_THIN"
)

// IsSharedPoolKind reports whether kind is one of the shared-LUN pool
// kinds. On those kinds a volume belongs to the shared space and not to a
// node: a replica is an attachment, deleting or toggling it must never
// remove the LV, and every existing path that treats a pool's volume as
// the node's own has to ask this first.
//
// A pool of an old kind that only carries a sharedSpaceID is not shared
// in this sense: there the id is an anti-affinity label.
func IsSharedPoolKind(kind string) bool {
	return kind == StoragePoolKindSharedLVM || kind == StoragePoolKindSharedLVMThin
}

// SharedSpaceNodePropPrefix prefixes the node property that says a node
// belongs to a shared space (docs/shared-lun.md 10.4, D26): every node
// with a pool of space <id> carries
// `Aux/topology/shared-space.blockstor.org/<id>` set to "true".
// linstor-csi turns the properties under its property namespace into
// topology segments, and piraeus-operator starts it with
// `--property-namespace=Aux/topology`, so the segment key is
// `shared-space.blockstor.org/<id>`.
const SharedSpaceNodePropPrefix = "Aux/topology/shared-space.blockstor.org/"

// LegacySharedSpaceNodePropPrefix is where nodes registered before the
// property moved under Aux/topology carry it. It is still read, so those
// nodes stay in their space, and removed with the node's last pool of
// the space; it is no longer written.
const LegacySharedSpaceNodePropPrefix = "Aux/shared-space.blockstor.org/"

// SharedSpaceNodeProp returns the node property of the shared space id.
func SharedSpaceNodeProp(id string) string {
	return SharedSpaceNodePropPrefix + id
}

// LegacySharedSpaceNodeProp returns the property of the shared space id
// as nodes registered before Aux/topology carry it.
func LegacySharedSpaceNodeProp(id string) string {
	return LegacySharedSpaceNodePropPrefix + id
}

// NodeInSharedSpace reports whether a node with props belongs to the
// shared space id, under either property.
func NodeInSharedSpace(props map[string]string, id string) bool {
	return id != "" && (props[SharedSpaceNodeProp(id)] == "true" || props[LegacySharedSpaceNodeProp(id)] == "true")
}

// WireProviderKind is the provider kind LINSTOR clients see for kind:
// the shared kinds read as LVM and LVM_THIN, which with shared_space set
// is how LINSTOR itself presents shared storage. Every other kind is
// returned unchanged.
func WireProviderKind(kind string) string {
	switch kind {
	case StoragePoolKindSharedLVM:
		return StoragePoolKindLVM
	case StoragePoolKindSharedLVMThin:
		return StoragePoolKindLVMThin
	}

	return kind
}

// storagePoolWire has StoragePool's fields without its methods, so that
// MarshalJSON can encode the value it built without calling itself.
type storagePoolWire StoragePool

// MarshalJSON renders a pool the way LINSTOR clients read it. For the
// shared kinds that is the mapping of docs/shared-lun.md 4.2: provider
// kind LVM or LVM_THIN, external_locking false (blockstor arbitrates, no
// external lock manager), supports_snapshots false. shared_space and
// free_space_mgr_name carry the shared space id as they do for any pool
// with one. The Go value keeps the real kind, so code inside blockstor,
// the native CLI and kubectl still tell the kinds apart.
//
//nolint:gocritic // hugeParam: a value receiver is what makes a StoragePool value, not only a pointer, marshal this way
func (sp StoragePool) MarshalJSON() ([]byte, error) {
	if IsSharedPoolKind(sp.ProviderKind) {
		sp.ProviderKind = WireProviderKind(sp.ProviderKind)
		sp.ExternalLocking = false
		sp.SupportsSnapshot = false
	}

	return json.Marshal(storagePoolWire(sp)) //nolint:wrapcheck // a marshaller returns the encoder's error as is
}

// DfltDisklessStorPoolName matches upstream LINSTOR's canonical
// per-satellite diskless storage pool name. The autoplacer's
// `disklessOnRemaining` path defaults to this pool when the caller does not
// pin a specific pool list, and `linstor sp l` shows one row per registered
// node from this synthesised pool. CSI / piraeus rely on the exact string.
//
// It is created on every `node create`, so anything counting "pools on this
// node" as a reason to refuse a delete has to skip it, or no node registered
// through that path can ever be deleted.
const DfltDisklessStorPoolName = "DfltDisklessStorPool"

// KeyStorPoolName is the property that names the storage pool a replica,
// a resource definition or a volume definition is placed in.
const KeyStorPoolName = "StorPoolName"
