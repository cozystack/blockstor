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
	"errors"
	"fmt"
	"maps"
	"os"
	"regexp"
	"strings"
	"sync/atomic"
)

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

	// QSDFault is an internal carrier, not on the wire: on a
	// SHARED_LVM_QCOW2 pool whose node's qsd pod cannot serve qcow2
	// volumes, the reason and message of the pool's QSD condition
	// (docs/shared-lun-qcow2.md 5.3). Empty while the pod serves, and
	// on every other kind. An attach of a qcow2 volume on the node is
	// refused with it.
	QSDFault string `json:"-"`

	// Lost is an internal carrier, not on the wire: the record of the
	// `sp lost` call that declared the pool's storage gone
	// (docs/storage-pool-lost.md). Nil while it is not lost. Carried
	// through every spec write, since the field never changes once set.
	Lost *StorageLost `json:"-"`

	// Probe is an internal carrier, not on the wire: the satellite's
	// answer to the last probe request, ProbeRequested.
	Probe *PoolProbe `json:"-"`

	// ProbeRequested is an internal carrier, not on the wire: the token
	// of the last probe request.
	ProbeRequested string `json:"-"`

	// LostRequest is an internal carrier, not on the wire: the pending
	// request to declare the pool's storage lost
	// (docs/storage-pool-lost.md 3). Carried through every spec write.
	LostRequest *StorageLostRequest `json:"-"`

	// LostAnswer is an internal carrier, not on the wire: the
	// controller's answer to the last LostRequest it decided.
	LostAnswer *StorageLostAnswer `json:"-"`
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

	// APICallRcMaskWarn is upstream `ApiConsts.MASK_WARN`
	// (`0x8000_0000_0000_0000L`), the sign bit alone. The Python CLI's
	// `get_replies_state` renders an entry with it as "Warning".
	APICallRcMaskWarn int64 = -0x8000_0000_0000_0000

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

	// StoragePoolKindSharedLVM and StoragePoolKindSharedLVMQcow2 are an LVM
	// volume group on a LUN several nodes see: thick LVs, and qcow2 images
	// on LVs (docs/shared-lun.md). They are blockstor's own kinds; LINSTOR
	// clients see them as LVM and LVM_THIN with shared_space set, see
	// WireProviderKind.
	StoragePoolKindSharedLVM      = "SHARED_LVM"
	StoragePoolKindSharedLVMQcow2 = "SHARED_LVM_QCOW2"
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
	return kind == StoragePoolKindSharedLVM || kind == StoragePoolKindSharedLVMQcow2
}

// DefaultSharedSpaceTopologyNamespace is the node property namespace the
// shared-space property of D26 lives in unless the operator says
// otherwise: the one piraeus-operator, and so Cozystack, starts
// linstor-csi with (`--property-namespace=Aux/topology`).
const DefaultSharedSpaceTopologyNamespace = "Aux/topology"

// SharedSpaceTopologyNamespaceEnv overrides the default namespace in every
// binary; the controller and the apiserver also take it as the flag
// --csi-topology-namespace.
const SharedSpaceTopologyNamespaceEnv = "BLOCKSTOR_CSI_TOPOLOGY_NAMESPACE"

// SharedSpaceKeyDomain is the topology key's prefix: a node of space <id>
// has the segment `shared-space.blockstor.org/<id>`.
const SharedSpaceKeyDomain = "shared-space.blockstor.org"

// ErrSharedSpaceTopologyNamespace refuses a namespace that is not a
// property path.
var ErrSharedSpaceTopologyNamespace = errors.New("invalid CSI topology namespace")

// topologyNamespacePattern is a property path: non-empty components of
// letters, digits, '.', '_' and '-' joined by single slashes.
var topologyNamespacePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*(/[A-Za-z0-9][A-Za-z0-9._-]*)*$`)

// sharedSpaceTopologyNamespace is the namespace in use; nil is the default.
// It is process-wide because every door reaches the property through
// SharedSpaceNodeProp, and set once at start-up from a flag.
var sharedSpaceTopologyNamespace atomic.Pointer[string] //nolint:gochecknoglobals // see above

// ValidateSharedSpaceTopologyNamespace checks a namespace for
// SetSharedSpaceTopologyNamespace. linstor-csi strips `<its namespace>/`
// from every node property below it and uses the rest as the topology
// key, so the namespace must be a plain property path, and with it equal
// to the driver's the key `shared-space.blockstor.org/<id>` is a valid
// label key. Whether it equals the driver's cannot be seen from here.
func ValidateSharedSpaceTopologyNamespace(namespace string) error {
	if !topologyNamespacePattern.MatchString(namespace) {
		return fmt.Errorf("%w %q: want a property path such as %s, equal to linstor-csi's --property-namespace",
			ErrSharedSpaceTopologyNamespace, namespace, DefaultSharedSpaceTopologyNamespace)
	}

	return nil
}

// SetSharedSpaceTopologyNamespace sets the namespace the shared-space node
// property is written under, once at start-up.
func SetSharedSpaceTopologyNamespace(namespace string) error {
	err := ValidateSharedSpaceTopologyNamespace(namespace)
	if err != nil {
		return err
	}

	sharedSpaceTopologyNamespace.Store(&namespace)

	return nil
}

// SharedSpaceTopologyNamespaceDefault is the namespace a binary starts
// with: SharedSpaceTopologyNamespaceEnv when set, else
// DefaultSharedSpaceTopologyNamespace.
func SharedSpaceTopologyNamespaceDefault() string {
	if ns := os.Getenv(SharedSpaceTopologyNamespaceEnv); ns != "" {
		return ns
	}

	return DefaultSharedSpaceTopologyNamespace
}

// SharedSpaceTopologyNamespace returns the namespace in use.
func SharedSpaceTopologyNamespace() string {
	if ns := sharedSpaceTopologyNamespace.Load(); ns != nil {
		return *ns
	}

	return DefaultSharedSpaceTopologyNamespace
}

// SharedSpaceNodeProp returns the node property that says a node belongs
// to the shared space id (docs/shared-lun.md 10.4, D26, D53):
// `<namespace>/shared-space.blockstor.org/<id>`, set to "true" on every
// node with a pool of the space.
func SharedSpaceNodeProp(id string) string {
	return SharedSpaceTopologyNamespace() + "/" + SharedSpaceKeyDomain + "/" + id
}

// IsSharedSpaceNodeProp reports whether key is the property of space id
// under any namespace: the current one or one the node was registered
// under before (Aux, before D53, or a namespace since changed).
func IsSharedSpaceNodeProp(key, id string) bool {
	return id != "" && strings.HasSuffix(key, "/"+SharedSpaceKeyDomain+"/"+id)
}

// NodeInSharedSpace reports whether a node with props belongs to the
// shared space id. A property under another namespace still counts, so a
// node stays in its space until the property is rewritten.
func NodeInSharedSpace(props map[string]string, id string) bool {
	for key, value := range props {
		if value == "true" && IsSharedSpaceNodeProp(key, id) {
			return true
		}
	}

	return false
}

// WireProviderKind is the provider kind LINSTOR clients see for kind:
// the shared kinds read as LVM and LVM_THIN, which with shared_space set
// is how LINSTOR itself presents shared storage. Every other kind is
// returned unchanged.
func WireProviderKind(kind string) string {
	switch kind {
	case StoragePoolKindSharedLVM:
		return StoragePoolKindLVM
	case StoragePoolKindSharedLVMQcow2:
		return StoragePoolKindLVMThin
	}

	return kind
}

// The driver properties of an LVM pool: its volume group, and the name
// of the driver pool as the python client prints it.
const (
	propStorDriverLvmVG        = "StorDriver/LvmVg"
	propStorDriverStorPoolName = "StorDriver/StorPoolName"
)

// storagePoolWire has StoragePool's fields without its methods, so that
// MarshalJSON can encode the value it built without calling itself.
type storagePoolWire StoragePool

// MarshalJSON renders a pool the way LINSTOR clients read it. For the
// shared kinds that is the mapping of docs/shared-lun.md 4.2: provider
// kind LVM or LVM_THIN, external_locking false (blockstor arbitrates, no
// external lock manager), supports_snapshots false. shared_space and
// free_space_mgr_name carry the shared space id as they do for any pool
// with one. StorDriver/StorPoolName names the volume group when the pool
// does not carry it: the python client prints a pool's driver pool from
// it before anything else, and for an LVM_THIN pool would otherwise
// print "<vg>/<thin pool>", which is "<vg>/" for a qcow2 pool that has
// no thin pool. The Go value keeps the real kind and props, so code
// inside blockstor, the native CLI and kubectl still tell the kinds
// apart.
//
//nolint:gocritic // hugeParam: a value receiver is what makes a StoragePool value, not only a pointer, marshal this way
func (sp StoragePool) MarshalJSON() ([]byte, error) {
	if IsSharedPoolKind(sp.ProviderKind) {
		sp.ProviderKind = WireProviderKind(sp.ProviderKind)
		sp.ExternalLocking = false
		sp.SupportsSnapshot = false
		sp.Props = withDriverPoolName(sp.Props)
	}

	return json.Marshal(storagePoolWire(sp)) //nolint:wrapcheck // a marshaller returns the encoder's error as is
}

// withDriverPoolName returns props with StorDriver/StorPoolName set to
// the volume group when it is missing, in a copy: the map belongs to the
// Go value.
func withDriverPoolName(props map[string]string) map[string]string {
	vg := props[propStorDriverLvmVG]
	if vg == "" || props[propStorDriverStorPoolName] != "" {
		return props
	}

	out := make(map[string]string, len(props)+1)
	maps.Copy(out, props)

	out[propStorDriverStorPoolName] = vg

	return out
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
