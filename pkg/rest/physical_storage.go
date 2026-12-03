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

package rest

import (
	"context"
	"maps"
	"net/http"
	"strings"

	"github.com/cockroachdb/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/validate"
)

// Canonical upstream-LINSTOR `DeviceProviderKind` enum values. Mirrors
// `server/generated-src/com/linbit/linstor/storage/kinds/
// DeviceProviderKind.java` and the StoragePool CRD's `providerKind`
// enum. Bug 88 + Bug 73 ride these constants so per-kind dispatch in
// `fillAttachToFromPoolName` and `normalizeProviderKind` can't drift.
const (
	providerKindLVM      = "LVM"
	providerKindLVMThin  = "LVM_THIN"
	providerKindZFS      = "ZFS"
	providerKindZFSThin  = "ZFS_THIN"
	providerKindFile     = "FILE"
	providerKindFileThin = "FILE_THIN"
	providerKindDiskless = "DISKLESS"
)

// physicalStorageCDPRunbookNotice is the wave2 scenario 6.W09 operator-
// runbook advisory: the CDP one-shot runs pvcreate + vgcreate + lvcreate
// --thinpool + LINSTOR pool register, but the OS-level VG / thin LV are
// NOT managed by LINSTOR afterwards — `linstor sp delete` clears only
// the controller record. Operators must `vgremove` / `zpool destroy` /
// `wipefs` on the host themselves before re-using the device. Surfaced
// as an ApiCallRc warning entry in the 202 response body so the python
// CLI prints it in the standard "WARNING:" log line alongside the
// success entry, and so audit-log greppers catch the line under the
// blockstor-convention warn band.
const physicalStorageCDPRunbookNotice = "WARNING: OS-level VG / thin LV are NOT auto-managed; " +
	"`linstor sp delete` will not run vgremove/zpool destroy/wipefs on the host. " +
	"Operator must clean up the backing device before re-using it. " +
	"See operator runbook: day2-storage-pool-physical-create-device-pool."

// registerPhysicalStorage wires the `linstor physical-storage`
// endpoints. Phase 10.7: the GET endpoints now surface
// PhysicalDevice CRDs from the store; the cluster-wide list groups
// devices by (node, size, rotational) per upstream LINSTOR's
// PhysicalStorage shape. The POST create-device-pool path stays
// 501 until the satellite-side reconciler lands — operators can
// already trigger attach by editing PhysicalDevice.Spec.AttachTo
// directly via `kubectl edit`.
func (s *Server) registerPhysicalStorage(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/physical-storage",
		s.requireStore(s.handlePhysicalStorageList))
	mux.HandleFunc("GET /v1/nodes/{node}/physical-storage",
		s.requireStore(s.handlePhysicalStorageListForNode))
	mux.HandleFunc("POST /v1/physical-storage/{node}",
		s.requireStore(s.handlePhysicalStorageCreate))
}

// physicalStorageCreateRequest mirrors upstream golinstor's
// `PhysicalStorageCreate`. We accept only the subset blockstor
// can interpret without VDO / RAID / SED — those upstream knobs
// are silently accepted and ignored so the wire shape stays
// compatible with the LINSTOR CLI (`linstor physical-storage
// create-device-pool`) and golinstor-based clients. The strict
// JSON decoder (Bug 161 / Bug 197) rejects any unknown key, so
// every field upstream's `PhysicalStorageCreate` defines MUST
// appear here even if blockstor does not implement the feature
// — otherwise `linstor ps cdp` hits a 400 "unknown field" right
// at the CLI boundary (Bug 326).
type physicalStorageCreateRequest struct {
	DevicePaths     []string                          `json:"device_paths"`
	ProviderKind    string                            `json:"provider_kind"`
	PoolName        string                            `json:"pool_name,omitempty"`
	WithStoragePool *physicalStorageCreatePoolDetails `json:"with_storage_pool,omitempty"`

	// VDO knobs are accepted for wire compatibility with the
	// upstream LINSTOR CLI but ignored — blockstor does not
	// stack a VDO layer under pools yet. A caller that asks
	// for VdoEnable=true gets an extra WARNING ApiCallRc in
	// the 202 reply so the operator knows the request landed
	// without VDO setup (Bug 326).
	VdoEnable         *bool  `json:"vdo_enable,omitempty"`
	VdoLogicalSizeKib *int64 `json:"vdo_logical_size_kib,omitempty"`
	VdoSlabSizeKib    *int64 `json:"vdo_slab_size_kib,omitempty"`

	// RAID / SED passthrough knobs from upstream's
	// PhysicalStorageCreate envelope. Same accept-and-ignore
	// rule: blockstor does not assemble RAID arrays or initialise
	// SED on the satellite path, but the CLI may include the
	// keys with default-zero values. Bug 326.
	RaidLevel *string `json:"raid_level,omitempty"`
	Sed       *bool   `json:"sed,omitempty"`

	// Free-form tool arguments forwarded to pvcreate / lvcreate
	// / vgcreate / zpool create by upstream LINSTOR. blockstor's
	// satellite providers build their own command lines, so we
	// drop these — but the CLI still serialises them as empty
	// arrays when the operator omits the matching `--*-args`
	// flag, and the strict decoder would reject the body
	// otherwise. Bug 326.
	LvCreateArguments    *[]string `json:"lv_create_arguments,omitempty"`
	PvCreateArguments    *[]string `json:"pv_create_arguments,omitempty"`
	VgCreateArguments    *[]string `json:"vg_create_arguments,omitempty"`
	ZpoolCreateArguments *[]string `json:"zpool_create_arguments,omitempty"`
}

// physicalStorageCreatePoolDetails carries optional pool-side
// parameters the operator passes alongside the device list.
type physicalStorageCreatePoolDetails struct {
	Name  string            `json:"name,omitempty"`
	Props map[string]string `json:"props,omitempty"`

	// SharedSpace and ExternalLocking are LINSTOR's shared-pool knobs.
	// A shared space on an LVM or LVM_THIN device pool claims the space
	// and has the coordinator initialise the one device; external
	// locking is refused, blockstor has no lock manager mode
	// (docs/shared-lun.md 4.3, D6).
	SharedSpace     string `json:"shared_space,omitempty"`
	ExternalLocking bool   `json:"external_locking,omitempty"`
}

// handlePhysicalStorageCreate is the Phase 10.7 attach trigger.
// Decodes the upstream-LINSTOR `PhysicalStorageCreate` envelope,
// finds matching PhysicalDevice CRDs on the named node by their
// `Status.DevicePath`, and flips `Spec.AttachTo` so the satellite
// reconciler picks them up on its next pass.
//
// Returns 404 when none of the requested device paths match a
// free PhysicalDevice on this node — surfacing the failure
// rather than silently succeeding lets piraeus-operator retry
// after the discovery loop catches up. Returns 409 when a
// matching CRD exists but its Status.Conditions[Free]=False
// (Bug 89) — the device has an on-disk signature / mounted
// partition the satellite already knows about and `ps l`
// already hides; accepting the attach would corrupt host
// state.
func (s *Server) handlePhysicalStorageCreate(w http.ResponseWriter, r *http.Request) {
	node := r.PathValue("node")

	req, ok := decodePhysicalStorageCreateRequest(w, r)
	if !ok {
		return
	}

	// The satellite discovery loop writes PhysicalDevice CRDs (and
	// their Status.DevicePath) straight to the apiserver; this
	// handler's list is served from the informer cache, which may not
	// have observed the just-discovered device yet. Retry the match
	// under the standard cache-lag budget instead of 404-ing a valid
	// `ps cdp` — see pkg/rest/cache_retry.go.
	if req.WithStoragePool != nil && req.WithStoragePool.SharedSpace != "" {
		s.createSharedDevicePool(w, r, node, &req)

		return
	}

	targets, busy, err := pickCDPDevicesWithCacheRetry(r.Context(), s.Store, node, req.DevicePaths)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	if busy != nil {
		writePhysicalStorageBusyDevice(w, node, busy)

		return
	}

	if len(targets) == 0 {
		writeError(w, http.StatusNotFound,
			"no free PhysicalDevice on node "+node+" matches device_paths ["+strings.Join(req.DevicePaths, " ")+"]")

		return
	}

	attach := buildAttachTo(&req)

	// Phase 10.7 step 2 (controller-side pool create): if the
	// target StoragePool CRD doesn't exist yet, create it from
	// the request envelope so the satellite's PhysicalDevice
	// reconciler doesn't sit in `PoolMissing` until an operator
	// applies the pool separately. `with_storage_pool.props`
	// carries the provider-specific config (vg name, thin pool
	// name, zpool name) the satellite's NewProviderFromKind
	// reads. Lossy on race with a parallel `kubectl apply -f
	// storagepool.yaml` — store.ErrAlreadyExists is treated as
	// success (the existing CRD wins, the operator's intent
	// rather than the CDP request's wins).
	//
	// Bug 337: the pool CRD is created once outside the
	// per-PhysicalDevice loop — every targeted device then flips
	// `Spec.AttachTo` pointing at the SAME StoragePool. The
	// satellite reconciler is flat-per-device (probes pool-exists
	// on the host and branches create-vs-extend) so the order of
	// the per-device flips doesn't matter; the first device that
	// arrives at the satellite creates the pool and subsequent
	// devices extend it via `zpool add` / `vgextend`.
	err = ensureStoragePoolForAttach(r.Context(), s.Store, node, attach, &req)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	for i := range targets {
		target := &targets[i]

		// Each device gets its own AttachTo pointer so a future
		// per-device mutation (e.g. flipping Wipe off after the
		// first attach succeeds) doesn't cascade across siblings.
		attachCopy := *attach
		target.AttachTo = &attachCopy

		err = s.Store.PhysicalDevices().Update(r.Context(), target)
		if err != nil {
			writeStoreError(w, err)

			return
		}

		// Stamp the PhysicalDevice as an OwnerReference child of the
		// target StoragePool when the apiserver client is wired
		// (production path). Cascade-delete on the StoragePool then
		// reaps orphaned PhysicalDevices via Kubernetes GC — useful
		// when an operator tears down a pool while some device
		// attaches are stalled in `Phase=Failed`. Best-effort: an
		// error here doesn't roll back the AttachTo flip; the
		// satellite's reconciler still completes the attach and the
		// missing OwnerReference is a recoverable papercut. Phase
		// 10.7 cascade-delete contract.
		_ = setStoragePoolOwnership(r.Context(), s.Client, target.Name, target.AttachTo.StoragePoolName)
	}

	writePhysicalStorageCreateAccepted(w, node, requestedVdoSetup(&req))
}

// requestedVdoSetup reports whether the caller asked the satellite to
// stack a VDO layer under the new pool. blockstor accepts the upstream
// `vdo_enable` knob for wire compatibility with the LINSTOR CLI but
// does not implement a VDO provider; a true here triggers the extra
// warning ApiCallRc entry so the operator knows the request landed
// without VDO setup (Bug 326).
func requestedVdoSetup(req *physicalStorageCreateRequest) bool {
	return req.VdoEnable != nil && *req.VdoEnable
}

// physicalStorageVdoNotImplementedNotice is the Bug 326 advisory: the
// LINSTOR CLI accepts `--vdo-enable` flags and forwards them on the
// wire, but blockstor's satellite providers do not stack a VDO layer
// under storage pools. We accept the flag for wire compatibility so
// `linstor ps cdp` runs without a 400 "unknown field", but the
// resulting pool is plain LVM / ZFS / FILE — no dedup, no compression.
// Surfacing this as a WARNING ApiCallRc puts the message under the
// python CLI's standard `WARNING:` log line so audit-log greppers
// catch it alongside the existing wave2 6.W09 advisory.
const physicalStorageVdoNotImplementedNotice = "WARNING: vdo_enable=true accepted for wire compatibility but ignored; " +
	"blockstor does not stack a VDO layer under storage pools. " +
	"The pool is created as plain " +
	"LVM / LVM-thin / ZFS / FILE without dedup or compression."

// decodePhysicalStorageCreateRequest pulls the upstream-LINSTOR
// `PhysicalStorageCreate` envelope off the request, validates the
// required fields, and normalises `provider_kind` per Bug 73 so every
// CLI variant (lowercase, compressed `lvmthin` / `zfsthin` / `filethin`)
// lands as the canonical uppercase token. Writes the appropriate 400
// response and returns ok=false on the first failure; the caller bails
// without touching the store.
func decodePhysicalStorageCreateRequest(w http.ResponseWriter, r *http.Request) (physicalStorageCreateRequest, bool) {
	var req physicalStorageCreateRequest

	if !decodeJSON(w, r, &req) {
		return req, false
	}

	if req.ProviderKind == "" {
		writeError(w, http.StatusBadRequest, "provider_kind is required")

		return req, false
	}

	normalized, ok := normalizeProviderKind(req.ProviderKind)
	if !ok && !apiv1.IsSharedPoolKind(strings.ToUpper(strings.TrimSpace(req.ProviderKind))) {
		writeError(w, http.StatusBadRequest,
			"provider_kind: unknown value "+req.ProviderKind)

		return req, false
	}

	if ok {
		req.ProviderKind = normalized
	}

	err := refuseSharedDevicePool(&req)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())

		return req, false
	}

	if len(req.DevicePaths) == 0 {
		writeError(w, http.StatusBadRequest, "device_paths is required")

		return req, false
	}

	return req, true
}

// writePhysicalStorageBusyDevice emits the Bug 89 rejection envelope:
// a 409 Conflict carrying a LINSTOR-shaped APICallRc entry whose
// `cause` quotes the satellite's own Free-condition Message verbatim
// (so the operator sees the same wording `kubectl describe physicaldevice`
// would render) and whose `correction` points at `linstor ps l`. The
// shape mirrors the rest of the REST surface's structured-error envelopes
// (resource_definitions.go::writeRDNotFound, snapshots.go::writeSnapshot
// NotFound) so the python CLI's `get_replies_state` walks it as a single
// ERROR entry and prints the cause/correction lines under the standard
// `ERROR:` log band.
//
// HTTP 409 (rather than 400) follows the upstream LINSTOR shape for
// "request well-formed but conflicts with current state" — the device
// exists and is named correctly, the conflict is the in-flight
// signature / mount the satellite already observed.
func writePhysicalStorageBusyDevice(w http.ResponseWriter, node string, dev *apiv1.PhysicalDevice) {
	msg := "device " + dev.DevicePath + " on node '" + node + "' is busy"

	cause := dev.FreeMessage
	if cause == "" {
		cause = "satellite-side IsDeviceFree probe stamped Status.Conditions[Free]=False"
	}

	if dev.FreeReason != "" {
		cause = "[" + dev.FreeReason + "] " + cause
	}

	writeJSON(w, http.StatusConflict, []apiv1.APICallRc{{
		RetCode: apiCallRcError,
		Message: msg,
		Cause:   cause,
		Correc:  "free the device on the host (umount partitions, pvremove, zpool destroy, wipefs) or pick another device from `linstor physical-storage list`",
		ObjRefs: map[string]string{
			"Node":   node,
			"Device": dev.DevicePath,
		},
	}})
}

// writePhysicalStorageCreateAccepted writes the 202 Accepted reply for
// POST /v1/physical-storage/<node>. The body mirrors upstream's
// `Flux<ApiCallRc>`: a SUCCESS line for the controller-side attach
// record + a WARNING with the wave2 6.W09 operator-runbook note. The
// python-linstor CLI walks the list and prints both, so operators see
// the "OS-level VG / thin LV NOT auto-managed" advisory at the time
// they run `linstor ps cdp` rather than discovering it during teardown.
// Location header points back at the per-node list endpoint so clients
// (golinstor, piraeus-operator) can poll for completion by waiting for
// the matching PhysicalDevice CRD to disappear (success) or report
// `Status.Phase=Failed`. Phase 10.7 + wave2 6.W09.
//
// vdoRequested=true appends the Bug 326 "VDO not implemented" advisory
// so callers that set `vdo_enable=true` learn the request landed
// without VDO setup.
func writePhysicalStorageCreateAccepted(w http.ResponseWriter, node string, vdoRequested bool, extra ...apiv1.APICallRc) {
	w.Header().Set("Location", "/v1/nodes/"+node+"/physical-storage")

	entries := []apiv1.APICallRc{
		{
			RetCode: maskInfo,
			Message: "physical-storage attach accepted on node '" + node + "'",
		},
		{
			RetCode: maskWarn,
			Message: physicalStorageCDPRunbookNotice,
		},
	}

	if vdoRequested {
		entries = append(entries, apiv1.APICallRc{
			RetCode: maskWarn,
			Message: physicalStorageVdoNotImplementedNotice,
		})
	}

	entries = append(entries, extra...)

	writeJSON(w, http.StatusAccepted, entries)
}

// setStoragePoolOwnership wires a PhysicalDevice CRD as an
// OwnerReference child of its target StoragePool. The
// `client.Client` field on `Server` is populated by `cmd/controller/main.go`
// in production but stays nil in pure-store tests — both this
// helper and the caller handle the nil case as no-op. Looked up
// across the cluster-scoped pool list since we don't yet plumb
// (node, name) → CRD-name through the store API.
func setStoragePoolOwnership(ctx context.Context, c ctrlclient.Client, deviceName, poolName string) error {
	if c == nil || deviceName == "" || poolName == "" {
		return nil
	}

	var dev crdv1alpha1.PhysicalDevice

	err := c.Get(ctx, ctrlclient.ObjectKey{Name: deviceName}, &dev)
	if err != nil {
		return errors.Wrap(err, "get PhysicalDevice for ownership")
	}

	var pools crdv1alpha1.StoragePoolList

	err = c.List(ctx, &pools)
	if err != nil {
		return errors.Wrap(err, "list StoragePool for ownership")
	}

	pool := findStoragePoolByName(&pools, dev.Labels[crdv1alpha1.PhysicalDeviceLabelNode], poolName)
	if pool == nil {
		return errors.Errorf("StoragePool %q not found for ownership", poolName)
	}

	if hasOwnerReference(dev.OwnerReferences, pool.UID) {
		return nil
	}

	dev.OwnerReferences = append(dev.OwnerReferences, metav1.OwnerReference{
		APIVersion: crdv1alpha1.GroupVersion.String(),
		Kind:       "StoragePool",
		Name:       pool.Name,
		UID:        pool.UID,
	})

	err = c.Update(ctx, &dev)
	if err != nil {
		return errors.Wrap(err, "stamp OwnerReference")
	}

	return nil
}

// findStoragePoolByName picks the cluster-scoped StoragePool CRD
// matching (node, pool-name). Phase 10.7 ownership wiring lookup.
func findStoragePoolByName(pools *crdv1alpha1.StoragePoolList, nodeName, poolName string) *crdv1alpha1.StoragePool {
	for i := range pools.Items {
		p := &pools.Items[i]
		if naming.Same(p.Spec.NodeName, nodeName) && naming.Same(p.Spec.PoolName, poolName) {
			return p
		}
	}

	return nil
}

// hasOwnerReference returns true when refs already contains an
// OwnerReference for the given UID — idempotency probe for
// setStoragePoolOwnership.
func hasOwnerReference(refs []metav1.OwnerReference, uid types.UID) bool {
	for i := range refs {
		if refs[i].UID == uid {
			return true
		}
	}

	return false
}

// pickFreeDeviceForAttach finds every PhysicalDevice whose
// `Status.DevicePath` (or `Status.CurrentDevPath`, as a fallback
// since some operators pass volatile /dev/sdN paths) appears in
// the requested device_paths list. Skips devices that are already
// being attached or assigned. Returns (nil, nil) when no path
// matches at all (handler maps to 404).
//
// Bug 89: when a matched device's Status.Conditions[Free]=False
// (the satellite stamped it as carrying a signature / mounted
// partition / LVM PV / ZFS / DRBD metadata), the function returns
// (nil, busy) so the caller surfaces a 409 with the satellite's
// own Reason/Message rather than silently accepting an attach
// `linstor ps l` would have hidden. Without this, the list and
// attach endpoints drift apart — the exact regression Bug 89
// documents on the live stand. The first busy device wins the
// short-circuit report so the operator sees an explicit cause
// rather than a partial multi-device commit.
//
// Bug 337: returns the full list of matched-free devices so the
// REST handler can flip `Spec.AttachTo` on EACH PhysicalDevice
// pointing at the same StoragePool. The satellite reconciler is
// flat-per-device (probe pool-exists, branch create-vs-extend)
// so a `linstor ps cdp ... <node> /dev/sda /dev/sdb /dev/sdc`
// invocation now spawns one zpool create + two zpool add ops
// (in some order) instead of silently dropping sdb and sdc.
func pickFreeDeviceForAttach(devs []apiv1.PhysicalDevice, paths []string) ([]apiv1.PhysicalDevice, *apiv1.PhysicalDevice) {
	want := map[string]bool{}
	for _, p := range paths {
		want[p] = true
	}

	var (
		targets []apiv1.PhysicalDevice
		busy    *apiv1.PhysicalDevice
	)

	for i := range devs {
		dev := &devs[i]
		if dev.AttachTo != nil {
			continue
		}

		if dev.Phase != "" && dev.Phase != crdv1alpha1.PhysicalDevicePhaseAvailable {
			continue
		}

		if !want[dev.DevicePath] && !want[dev.CurrentDevPath] {
			continue
		}

		// Bug 89: the satellite-stamped Free condition is the
		// source of truth. False ⇒ surface the busy reason so
		// the operator sees the same cause `ps l`'s filter
		// applied; nil ⇒ pre-discovery (no scan yet) so we
		// fall through to the legacy permissive path rather
		// than block bootstrap. True ⇒ accept the attach.
		if dev.Free != nil && !*dev.Free {
			if busy == nil {
				busy = dev
			}

			continue
		}

		targets = append(targets, *dev)
	}

	if busy != nil {
		return nil, busy
	}

	return targets, nil
}

// ensureStoragePoolForAttach creates a StoragePool CRD that
// matches the inbound attach request if one doesn't already
// exist on the named node. Phase 10.7 step 2.
//
// The pool's Spec.Props carries the provider-specific config
// (StorDriver/LvmVg, StorDriver/ThinPool, StorDriver/ZPool,
// StorDriver/FileDir) the satellite's NewProviderFromKind
// reads. We pull those from `with_storage_pool.props`
// (operator-supplied) and fall back to mirroring the AttachTo
// fields so a minimal request without a `with_storage_pool`
// block still produces a working pool.
//
// store.ErrAlreadyExists on Create is treated as success — a
// parallel `kubectl apply -f storagepool.yaml` already won the
// race and the existing CRD takes precedence over the CDP
// request's inferred config.
func ensureStoragePoolForAttach(ctx context.Context, st store.Store, node string, attach *apiv1.PhysicalDeviceAttachTo, req *physicalStorageCreateRequest) error {
	if attach == nil || attach.StoragePoolName == "" {
		return nil
	}

	_, err := st.StoragePools().Get(ctx, node, attach.StoragePoolName)
	if err == nil {
		return nil
	}

	if !errors.Is(err, store.ErrNotFound) {
		return errors.Wrap(err, "lookup StoragePool")
	}

	pool := &apiv1.StoragePool{
		StoragePoolName: attach.StoragePoolName,
		NodeName:        node,
		ProviderKind:    attach.ProviderKind,
		Props:           buildPoolPropsForAttach(attach, req),
	}

	err = st.StoragePools().Create(ctx, pool)
	if err != nil {
		if errors.Is(err, store.ErrAlreadyExists) {
			return nil
		}

		return errors.Wrap(err, "create StoragePool")
	}

	return nil
}

// buildPoolPropsForAttach assembles the per-pool Props bag from
// the operator's `with_storage_pool.props` block, filling in
// provider-specific defaults from `AttachTo` when the operator
// didn't supply them. The satellite's NewProviderFromKind reads
// these keys to instantiate the right provider.
//
// Bug 88: ZFS_THIN reads from `StorDriver/ZPoolThin` (factory.go
// `newZFS`); ZFS reads from `StorDriver/ZPool`. We dispatch on
// `attach.ProviderKind` so the pool_name-fallback inferred in
// `fillAttachToFromPoolName` lands under the kind-specific key the
// satellite probe expects, not the cross-kind alias.
func buildPoolPropsForAttach(attach *apiv1.PhysicalDeviceAttachTo, req *physicalStorageCreateRequest) map[string]string {
	props := map[string]string{}

	if req.WithStoragePool != nil {
		maps.Copy(props, req.WithStoragePool.Props)
	}

	if attach.VGName != "" && props[propLvmVG] == "" {
		props[propLvmVG] = attach.VGName
	}

	if attach.ThinPoolName != "" && props[propThinPool] == "" {
		props[propThinPool] = attach.ThinPoolName
	}

	if attach.ZPoolName != "" {
		zKey := propZPool
		if attach.ProviderKind == providerKindZFSThin {
			zKey = propZPoolThin
		}

		if props[zKey] == "" {
			props[zKey] = attach.ZPoolName
		}
	}

	if attach.Directory != "" && props[propFileDir] == "" {
		props[propFileDir] = attach.Directory
	}

	return props
}

// buildAttachTo turns the upstream PhysicalStorageCreate envelope
// into the typed AttachTo our PhysicalDevice CRD spec carries.
// The pool name comes from `with_storage_pool.name` when present
// (the upstream-shaped payload), falling back to `pool_name` for
// callers that pass it at the top level. Provider-kind-specific
// fields (`vg_name`, `thin_pool`, `zpool`, `directory`) come from
// the props bag the operator may have included.
//
// Bug 88: when the operator runs `linstor ps cdp --pool-name X`
// without `with_storage_pool.props`, the python-linstor CLI passes
// the OS-level pool name as `pool_name` at the top level only — it
// does NOT auto-populate `with_storage_pool.props[StorDriver/*]`.
// Without inferring the kind-specific field from `pool_name`, the
// resulting StoragePool CRD lands with empty Props so the satellite
// provider rejects every reconcile with `attach requires <key>`
// (`ZFS attach requires ZPoolName` etc.), and Status.{FreeCapacity,
// TotalCapacity, SupportsSnapshots} never get probed.
// Mirrors upstream LINSTOR's `deviceProviderToStorPoolProperty`
// (`controller/.../api/rest/v1/PhysicalStorage.java`) which builds
// the same per-kind defaults from `getDevicePoolName(pool_name, ...)`
// when the operator omits `with_storage_pool.props`.
func buildAttachTo(req *physicalStorageCreateRequest) *apiv1.PhysicalDeviceAttachTo {
	out := &apiv1.PhysicalDeviceAttachTo{
		ProviderKind: req.ProviderKind,
		// Bug 336: `linstor ps cdp` is the operator's explicit
		// "create-device-pool" opt-in — they have already accepted
		// the satellite will reuse the device. Default Wipe=true so
		// the satellite-side Attach path runs wipefs + rereadpt
		// BEFORE the kind-specific create command, clearing stale
		// partition tables (and ZFS-style sda1/sda9 leftovers from
		// prior aborted attempts) that would otherwise defeat
		// `zpool create` with `failed to detect device partitions
		// on '/dev/sdaN': 19`. The Free=False guard at the
		// pickFreeDeviceForAttach step still protects against
		// wiping a device the satellite knows carries an in-use
		// signature; defaulting Wipe=true here only affects
		// devices discovery has stamped Free=True at CDP time.
		// Mirrors upstream LINSTOR's DevicePoolHandler.createZPool
		// which relies on `zpool create -f` for the same intent but
		// does NOT carry a separate Wipe consent flag.
		Wipe: true,
	}

	if req.WithStoragePool != nil && req.WithStoragePool.Name != "" {
		out.StoragePoolName = req.WithStoragePool.Name
	} else {
		out.StoragePoolName = req.PoolName
	}

	if req.WithStoragePool != nil {
		out.VGName = req.WithStoragePool.Props["StorDriver/LvmVg"]
		out.ThinPoolName = req.WithStoragePool.Props["StorDriver/ThinPool"]
		out.ZPoolName = req.WithStoragePool.Props["StorDriver/ZPool"]
		out.Directory = req.WithStoragePool.Props["StorDriver/FileDir"]
	}

	// Bug 88: per-kind fallback to req.PoolName when the operator
	// didn't pre-populate `with_storage_pool.props` (the common case
	// for `linstor ps cdp --pool-name X` without a manifest). Treat
	// req.PoolName as the canonical OS-level pool identifier and
	// derive the provider-specific field from it. LVM_THIN parses
	// `vg/thin` and `bare` per upstream `LvmThinDriverKind.VGName`
	// / `LVName` — bare names get a `linstor_` VG prefix.
	apiv1.FillAttachToFromPoolName(out, req.ProviderKind, req.PoolName)

	return out
}

// physicalStorageEntry is the envelope golinstor expects on
// GET /v1/physical-storage — devices grouped by attributes (size,
// rotational), with each group carrying the per-node list of
// devices in that bucket.
type physicalStorageEntry struct {
	Size       int64                                            `json:"size,omitempty"`
	Rotational *bool                                            `json:"rotational,omitempty"`
	Nodes      map[string][]physicalStorageDeviceWireRepetition `json:"nodes,omitempty"`
}

// physicalStorageDeviceWireRepetition mirrors upstream's
// PhysicalStorageDevice (slimmer than our internal apiv1.PhysicalDevice).
type physicalStorageDeviceWireRepetition struct {
	Device string `json:"device,omitempty"`
	// Size is emitted WITHOUT omitempty: the python-linstor CLI reads
	// it as a required key (responses.py PhysicalStorageDevice.size ->
	// self._rest_data["size"]), so a missing key raises KeyError and
	// crashes `linstor physical-storage list` whenever the list is
	// non-empty. Upstream LINSTOR always carries size per device.
	Size   int64  `json:"size"`
	Model  string `json:"model,omitempty"`
	Serial string `json:"serial,omitempty"`
	WWN    string `json:"wwn,omitempty"`
}

// handlePhysicalStorageList groups all available PhysicalDevices
// (Phase=Available, AttachTo=nil) by (size, rotational) and
// returns them in the upstream-LINSTOR envelope shape.
func (s *Server) handlePhysicalStorageList(w http.ResponseWriter, r *http.Request) {
	devs, err := s.Store.PhysicalDevices().List(r.Context())
	if err != nil {
		writeStoreError(w, err)

		return
	}

	writeJSON(w, http.StatusOK, groupPhysicalDevices(filterAvailable(devs)))
}

// handlePhysicalStorageListForNode returns the per-node devices
// list — the bucket map for a single node, flattened. piraeus-
// operator uses this to know which devices a satellite has free.
func (s *Server) handlePhysicalStorageListForNode(w http.ResponseWriter, r *http.Request) {
	node := r.PathValue("node")

	devs, err := s.Store.PhysicalDevices().ListForNode(r.Context(), node)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	out := make([]physicalStorageDeviceWireRepetition, 0, len(devs))

	for i := range devs {
		if devs[i].Phase != "" && devs[i].Phase != crdv1alpha1.PhysicalDevicePhaseAvailable {
			continue
		}

		if devs[i].AttachTo != nil {
			continue
		}

		out = append(out, physicalStorageDeviceWireRepetition{
			Device: devs[i].DevicePath,
			Size:   devs[i].SizeBytes,
			Model:  devs[i].Model,
			Serial: devs[i].Serial,
			WWN:    devs[i].StableID,
		})
	}

	writeJSON(w, http.StatusOK, out)
}

// filterAvailable drops PhysicalDevices that are Attaching/Failed
// or already have an AttachTo target, AND devices the satellite
// has flagged with Status.Conditions[Free]=False (Bug 90: the list
// and ps-cdp endpoints MUST agree — without the Free check `ps l`
// would surface a candidate that `ps cdp` then refuses with 409,
// confusing the operator into thinking the system contradicts
// itself).
func filterAvailable(devs []apiv1.PhysicalDevice) []apiv1.PhysicalDevice {
	out := make([]apiv1.PhysicalDevice, 0, len(devs))

	for i := range devs {
		if devs[i].Phase != "" && devs[i].Phase != crdv1alpha1.PhysicalDevicePhaseAvailable {
			continue
		}

		if devs[i].AttachTo != nil {
			continue
		}

		if devs[i].Free != nil && !*devs[i].Free {
			continue
		}

		out = append(out, devs[i])
	}

	return out
}

// groupPhysicalDevices buckets devices by (size, rotational) and
// emits each bucket as a physicalStorageEntry. The shape matches
// upstream's grouping so `linstor physical-storage list` displays
// the same per-bucket counts blockstor users would see in vanilla
// LINSTOR.
func groupPhysicalDevices(devs []apiv1.PhysicalDevice) []physicalStorageEntry {
	type bucketKey struct {
		size       int64
		rotational bool
		hasRotaSet bool
	}

	buckets := map[bucketKey]*physicalStorageEntry{}

	for i := range devs {
		key := bucketKey{size: devs[i].SizeBytes}
		if devs[i].Rotational != nil {
			key.rotational = *devs[i].Rotational
			key.hasRotaSet = true
		}

		entry, ok := buckets[key]
		if !ok {
			entry = &physicalStorageEntry{Size: devs[i].SizeBytes, Nodes: map[string][]physicalStorageDeviceWireRepetition{}}

			if key.hasRotaSet {
				rota := key.rotational
				entry.Rotational = &rota
			}

			buckets[key] = entry
		}

		entry.Nodes[devs[i].NodeName] = append(entry.Nodes[devs[i].NodeName],
			physicalStorageDeviceWireRepetition{
				Device: devs[i].DevicePath,
				Size:   devs[i].SizeBytes,
				Model:  devs[i].Model,
				Serial: devs[i].Serial,
				WWN:    devs[i].StableID,
			})
	}

	out := make([]physicalStorageEntry, 0, len(buckets))
	for _, entry := range buckets {
		out = append(out, *entry)
	}

	return out
}

// normalizeProviderKind maps a CLI-typed provider name to the
// canonical upstream-LINSTOR enum the StoragePool CRD allows.
// Handles every variant the python-linstor CLI emits (lowercase,
// compressed `lvmthin` / `zfsthin` / `filethin`) plus the already-
// canonical uppercase tokens. Returns false for anything else so
// the handler surfaces a 400 instead of letting apiserver reject
// the create with an opaque enum error.
//
// Mirrors upstream's `DeviceProviderKind.valueOfIgnoreCase` —
// shape sourced from linstor-server's
// `controller/src/main/java/com/linbit/linstor/storage/kinds/
// DeviceProviderKind.java` and python-linstor's `consts.py`.
func normalizeProviderKind(raw string) (string, bool) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case providerKindLVM:
		return providerKindLVM, true
	case "LVMTHIN", providerKindLVMThin:
		return providerKindLVMThin, true
	case providerKindZFS:
		return providerKindZFS, true
	case "ZFSTHIN", providerKindZFSThin:
		return providerKindZFSThin, true
	case providerKindFile:
		return providerKindFile, true
	case "FILETHIN", providerKindFileThin:
		return providerKindFileThin, true
	case providerKindDiskless:
		return providerKindDiskless, true
	default:
		return "", false
	}
}

// refuseSharedDevicePool refuses a `ps cdp` that would make a shared
// pool: a shared kind, a shared space or external locking.
func refuseSharedDevicePool(req *physicalStorageCreateRequest) error {
	if apiv1.IsSharedPoolKind(strings.ToUpper(strings.TrimSpace(req.ProviderKind))) {
		return validate.ErrSharedDevicePool
	}

	if req.WithStoragePool == nil {
		return nil
	}

	if req.WithStoragePool.ExternalLocking {
		return validate.ErrExternalLocking
	}

	if req.WithStoragePool.SharedSpace == "" {
		return nil
	}

	// docs/shared-lun.md 4.3: a shared space on `ps cdp lvm|lvmthin` is
	// the door that initialises one LUN, named by one device.
	if _, ok := sharedDevicePoolKinds[req.ProviderKind]; !ok || len(req.DevicePaths) != 1 || req.PoolName == "" {
		return validate.ErrSharedDevicePool
	}

	return nil
}
