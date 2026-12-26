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

// Package dispatcher hosts the CRD → DesiredResource translation
// the satellite c-r reconciler runs every time it observes a
// Resource event. Phase 10.6 retired the controller-side gRPC
// dispatch path; what remains is the pure-function `BuildDesired`
// + its helpers, kept in this package so the original RD → peer
// → DRBD-options walk has one home rather than being inlined
// across reconcilers.
package dispatcher

import (
	"crypto/sha256"
	"encoding/binary"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/drbd"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/passphrase"
	intent "github.com/cozystack/blockstor/pkg/satellite/intent"
	"github.com/cozystack/blockstor/pkg/store"
)

// drbdAddrAny is the placeholder address we put into the .res file
// when no NetInterface pins the peer's IP. drbd-9 silently drops the
// connection on `0.0.0.0`, so the satellite reconciler retries until
// an IP arrives.
const drbdAddrAny = "0.0.0.0"

// boolPropTrue is the canonical string-form `true` value blockstor
// stamps on bool-typed Resource/RD props (case-insensitive on read).
const boolPropTrue = "true"

// BuildDesired translates a Resource + its same-RD peers into the
// satellite-facing DesiredResource. Port/minor/node-id assignment is
// deterministic from the RD name + sorted peer list — good enough for
// the first stand smoke; the autoplacer will replace it with a real
// allocator once we wire the IPAM hookup.
//
// nodes is consulted for each peer's `SatelliteEndpoint` prop so
// `peer.<name>.address` carries a real (pod) IP rather than a 0.0.0.0
// placeholder; drbd-9 won't replicate to 0.0.0.0.
func BuildDesired(target *blockstoriov1alpha1.Resource, peers []blockstoriov1alpha1.Resource, nodes []blockstoriov1alpha1.Node, pools []blockstoriov1alpha1.StoragePool, rd *blockstoriov1alpha1.ResourceDefinition, effectiveProps map[string]string) *intent.DesiredResource {
	// node-id and port/minor are persisted on Status by the controller
	// before Apply runs. Falling back to derive*() is a transitional
	// safety net for the case where the allocator hasn't run yet — it
	// produces the same value as the legacy behaviour, so existing
	// clusters don't see ids change on the upgrade reconcile. New
	// clusters always go through the allocator.
	port := readDRBDPort(target, peers)
	minor := readDRBDMinor(target, rd)

	// Collect every replica's (node, id) — id sourced from Status.
	// We ONLY emit peers whose id is allocated; an unallocated peer
	// is skipped this round and will reappear once the controller
	// reconciles its Status and the parent RD requeues.
	//
	// Bug 342 C3: the map value is *int32, not int32, so an ABSENT
	// key (peer/target whose id the controller hasn't stamped yet)
	// is distinguishable from a key legitimately holding node-id 0.
	// A plain map[string]int32 Go-zero-defaulted an absent key to 0,
	// so an unresolved local node rendered `node-id 0` and the
	// satellite ran `drbdsetup new-peer <rd> 0 --_name=<self>` →
	// `peer node id cannot be my own node id (exit 10)`, colliding
	// with whichever peer legitimately owned id 0. We now omit
	// unresolved replicas entirely and emit a real id (incl. 0) only
	// when one is persisted — mirroring the nodeIDOf()==-1 skip
	// contract end-to-end.
	//
	// idOf is keyed by node (naming.Key), so a peer row and the target that
	// spell one node differently are one node; spelled keeps the spelling a
	// peer's row stores, which is the name its DRBD connection carries.
	idOf := map[string]*int32{}
	spelled := map[string]string{}

	if id := nodeIDOf(target); id >= 0 {
		v := id
		idOf[naming.Key(target.Spec.NodeName)] = &v
	}

	for i := range peers {
		if naming.Same(peers[i].Spec.NodeName, target.Spec.NodeName) {
			continue
		}

		// Why: upstream LINSTOR's `DrbdResourceFileUtils.
		// regenerateResFile` filters peers with `!Resource.Flags.
		// INACTIVE` — a deactivated peer disappears from sibling
		// .res files entirely (no `on { ... }` block, unlike
		// Diskless which keeps `disk none`). Without this filter
		// DRBD on the surviving siblings keeps dialling the
		// deactivated peer and quorum semantics diverge from
		// upstream. See Bug 350.
		if slices.Contains(peers[i].Spec.Flags, apiv1.ResourceFlagInactive) {
			continue
		}

		if id := nodeIDOf(&peers[i]); id >= 0 {
			v := id
			idOf[naming.Key(peers[i].Spec.NodeName)] = &v
			spelled[naming.Key(peers[i].Spec.NodeName)] = peers[i].Spec.NodeName
		}
	}

	dropped := make([]string, 0, len(spelled))

	for _, name := range spelled {
		dropped = append(dropped, name)
	}

	slices.Sort(dropped)

	drbdOpts := map[string]string{
		"port": strconv.Itoa(port),
		// PrefNic on the target's pool (storage pool prop) overrides
		// the default placeholder so DRBD binds replication to the
		// requested interface. Empty fallback → satellite picks its
		// pod IP at .res render time.
		"address": prefNicAddress(target.Spec.NodeName, targetPoolName(target), nodes, pools),
		"minor":   strconv.Itoa(minor),
	}

	// Bug 360 PREVENTION: emit the local `node-id` ONLY when the
	// controller has actually allocated one for this node (idOf holds
	// the key, sourced from Status.DRBDNodeID via nodeIDOf). When the
	// id is unresolved we OMIT the key entirely rather than rendering
	// `node-id 0` — node-id 0 is a legitimate allocation
	// (LowestFreeNodeID hands out 0 for the first/freed slot), so a
	// zero-defaulted unresolved node is INDISTINGUISHABLE from a real
	// id-0 once it is written into DrbdOptions. The satellite's
	// first-activation gate (refuseUnresolvedLocalNodeID) refuses to
	// render .res / run create-md / up while the key is absent, so
	// neither the kernel slot NOR the on-disk v09 metadata is ever
	// burned with a bogus id 0. Bug 342 C3 left this as a "satellite
	// refuses the malformed config" promise but still rendered an
	// ambiguous `node-id 0`; omitting the key is what makes that
	// promise enforceable.
	if id, ok := idLookup(idOf, target.Spec.NodeName); ok {
		drbdOpts["node-id"] = strconv.Itoa(int(id))
	}

	// Pick a single replica to seed initial Primary. Use the lowest
	// node-id that owns a diskful replica — id is stable across
	// reconciles, so the same replica wins every time. Without this
	// every diskful brand-new RD comes up Inconsistent and stays
	// there until something opens for write. The seed flag is
	// harmless on subsequent reconciles — satellite Reconciler runs
	// primary --force only on firstActivation.
	//
	// Bug 356: gate on "no existing diskful peer already holds data".
	// The seed-primary is the INITIAL-sync source for a brand-new RD
	// where every diskful replica is fresh. On a relocate (physical
	// `r d` of one diskful + fresh `r c` on another node) the new
	// replica may win the lowest-node-id election (the freed slot's id
	// is the lowest free), but an existing diskful peer already carries
	// the real data + Current UUID. Forcing `primary --force` on the
	// fresh replica then regenerates an UNRELATED Current UUID, the
	// existing peer declines the handshake ("Current UUID of peer does
	// not match my exposed UUID" / "Unrelated data, aborting!"), and
	// the relocate target wedges in StandAlone. Suppress auto-primary
	// whenever any diskful peer reports data so the fresh replica comes
	// up Inconsistent and SyncTargets from the peer. Only a genuinely
	// fresh RD — no diskful peer with data — runs the force-primary
	// seed.
	//
	// Respawn-StandAlone wedge (P0): the !anyDiskfulPeerHasData gate
	// above reads peer Status.DiskState from the informer cache, which
	// TRAILS a rapid `r d <node>` then `r c <node>` ("relocate /
	// respawn"). In that window the surviving UpToDate peer is briefly
	// invisible (its Status churns through the delete: quorum loss,
	// del-peer, a fresh new-current-uuid on the survivor), so
	// anyDiskfulPeerHasData returns false, this fresh replica wins the
	// lowest-node-id election, force-primaries, mints an unrelated
	// Current UUID, and the survivor declines the handshake
	// (`uuid_compare()=unrelated-data` -> `Unrelated data, aborting!`)
	// -> permanent mutual StandAlone that never auto-recovers.
	//
	// Why (rdInitialized latch): RD.Spec.Initialized is the controller's
	// APPEND-ONLY, persisted "real data has existed past day0 somewhere
	// in this replica set" latch (set once, never cleared - see
	// ensureSkipInitSyncDecision). It is immune to the cache trail that
	// defeats the per-peer DiskState scan: an already-initialized RD can
	// NEVER legitimately need a force-primary seed (the seed exists only
	// to bootstrap the FIRST replica of a brand-new RD), so any
	// auto-primary on an initialized RD is by definition the respawn
	// race. Gating on !rdInitialized(rd) suppresses it race-free while
	// leaving a genuinely-fresh RD (Initialized nil/false) free to seed.
	if selfID, ok := idLookup(idOf, target.Spec.NodeName); ok &&
		!slices.Contains(target.Spec.Flags, "DISKLESS") &&
		selfID == lowestDiskfulID(target, peers) &&
		!rdInitialized(rd) &&
		!anyDiskfulPeerHasData(peers) {
		drbdOpts["auto-primary"] = boolPropTrue
	}

	addPeerEntries(drbdOpts, dropped, peers, nodes, pools, port, idOf)

	return assembleDesired(target, peers, rd, dropped, drbdOpts, effectiveProps)
}

// assembleDesired packages the per-replica wire payload. Pulled out
// of BuildDesired so the caller stays under the funlen budget.
func assembleDesired(target *blockstoriov1alpha1.Resource, peers []blockstoriov1alpha1.Resource, rd *blockstoriov1alpha1.ResourceDefinition, dropped []string, drbdOpts, effectiveProps map[string]string) *intent.DesiredResource {
	desiredPeers := buildDesiredPeers(dropped, peers)

	wireProps := mergeEffectiveProps(target.Spec.Props, effectiveProps, drbdOpts)

	// A passphrase property never reaches the satellite: each LUKS
	// volume has its own password, stored wrapped on its replica, and a
	// property is plaintext on its CR. Dropped from both maps so it never
	// renders as a `passphrase` line in the .res options either.
	// mergeEffectiveProps hands back the replica's own map when there is
	// no resolved bag; clone it so the drop never edits the caller's CR.
	wireProps = maps.Clone(wireProps)
	passphrase.DropPlaintextProps(wireProps)
	passphrase.DropPlaintextProps(drbdOpts)

	var layerStack []string
	if rd != nil {
		layerStack = rd.Spec.LayerStack
	}

	return &intent.DesiredResource{
		// The definition's CR name, whatever spelling an older row keeps
		// in spec: the satellite names the DRBD resource, the volumes and
		// the snapshots by it, and the snapshot and delete paths ask for
		// it by the same name.
		Name:        naming.Key(target.Spec.ResourceDefinitionName),
		NodeName:    target.Spec.NodeName,
		Flags:       target.Spec.Flags,
		Props:       wireProps,
		Peers:       desiredPeers,
		Volumes:     withDeviceSizes(buildVolumes(rd, target), target, peers),
		DrbdOptions: drbdOpts,
		LayerStack:  layerStack,
		Connections: connectionsFromRD(rd),
		// Bug 342 / seed-GI safety: tell the satellite whether a
		// data-bearing diskful peer already exists so resolveSeedGI
		// refuses any GI seed (day0 OR controller SeedFromGI) on a
		// fresh replica that must SyncTarget from that peer instead.
		PeerHasData: anyDiskfulPeerHasData(peers),
		// Skip-init-sync hardening: the controller-authoritative,
		// persisted, OFFLINE-SAFE skip decision (Resource.Spec.
		// SkipInitialSync = !RD.Spec.Initialized, stamped once). This is
		// the AUTHORITATIVE source for resolveVolumeSeed's day0 skip,
		// replacing the unsafe live-kernel AnyConnectedPeerHasData probe.
		// Threaded verbatim (pointer tri-state preserved): nil/false →
		// no skip, true → skip.
		SkipInitialSync: copyBoolPtr(target.Spec.SkipInitialSync),
		PeerSlots:       replicaPeerSlots(target, rd),
		// A replica with no count recorded and none read yet has its
		// superblock read, so the controller records the count it was
		// created with rather than guess 15.
		MetadataPeerSlots:     copyInt32Ptr(target.Status.MetadataPeerSlots),
		ReadMetadataPeerSlots: readsMetadataPeerSlots(target),
		// The satellite's solo-promote reads these two to stay inside
		// LINSTOR's case: never promote a replica that is being deleted,
		// and never one whose definition has another diskful replica.
		Deleting:            isDeleting(target, rd),
		OtherDiskfulReplica: anyOtherDiskfulReplica(target, peers),
	}
}

// replicaPeerSlots is the peer-slot count the replica's metadata is
// created with and its lower disk sized for: the replica's own, which
// the controller copies from the definition when it allocates the
// replica's identities, else the definition's, which is what the
// controller is about to copy. A replica that had a node id before
// counts were recorded has the count its superblock holds; nil, for one
// whose superblock was not read yet or a definition with no count, is
// read as 15.
func replicaPeerSlots(target *blockstoriov1alpha1.Resource, rd *blockstoriov1alpha1.ResourceDefinition) *int32 {
	slots := target.Spec.PeerSlots

	switch {
	case target.PeerSlotsPredateRecord():
		// The count its superblock holds, once read, until the
		// controller records it.
		slots = target.Status.MetadataPeerSlots
	case slots == nil && rd != nil:
		slots = rd.Spec.PeerSlots
	}

	if slots == nil {
		return nil
	}

	v := *slots

	return &v
}

// isDeleting reports whether the target replica or its definition is
// being deleted: a deletion timestamp on either, the DELETE flag LINSTOR
// and the `rd d` path set on a definition before its replicas are
// walked, or the DELETING mark `r d` puts on a replica it is removing.
func isDeleting(target *blockstoriov1alpha1.Resource, rd *blockstoriov1alpha1.ResourceDefinition) bool {
	if target.DeletionTimestamp != nil ||
		slices.Contains(target.Spec.Flags, apiv1.ResourceFlagDelete) ||
		slices.Contains(target.Spec.Flags, apiv1.ResourceFlagDeleting) {
		return true
	}

	return rd != nil && (rd.DeletionTimestamp != nil || slices.Contains(rd.Spec.Flags, apiv1.ResourceFlagDelete))
}

// anyOtherDiskfulReplica reports whether any sibling Resource on another
// node is diskful. Unlike the desired peer list it counts deactivated
// replicas, replicas being deleted and replicas without a node-id yet:
// each of them holds or may hold data the target does not have.
func anyOtherDiskfulReplica(target *blockstoriov1alpha1.Resource, peers []blockstoriov1alpha1.Resource) bool {
	for i := range peers {
		if naming.Same(peers[i].Spec.NodeName, target.Spec.NodeName) {
			continue
		}

		if !isDisklessFlags(peers[i].Spec.Flags) {
			return true
		}
	}

	return false
}

// readsMetadataPeerSlots reports a diskful replica with a node id whose
// superblock nobody read yet. Read once, its count sizes every grow,
// and records the count of a replica that predates the record.
func readsMetadataPeerSlots(target *blockstoriov1alpha1.Resource) bool {
	hasNodeID := target.Spec.DRBDNodeID != nil || target.Status.DRBDNodeID != nil

	return hasNodeID && target.Status.MetadataPeerSlots == nil && !isDisklessFlags(target.Spec.Flags)
}

// copyInt32Ptr returns a fresh copy of an *int32, so the payload does not
// alias the caller's Resource.
func copyInt32Ptr(v *int32) *int32 {
	if v == nil {
		return nil
	}

	out := *v

	return &out
}

// isDisklessFlags reports a replica that keeps no disk: DISKLESS, or a
// TIE_BREAKER witness.
func isDisklessFlags(flags []string) bool {
	return slices.Contains(flags, apiv1.ResourceFlagDiskless) || slices.Contains(flags, apiv1.ResourceFlagTieBreaker)
}

// copyBoolPtr returns a fresh copy of a *bool so the DesiredResource
// does not alias the caller's Resource Spec pointer.
func copyBoolPtr(b *bool) *bool {
	if b == nil {
		return nil
	}

	v := *b

	return &v
}

// buildDesiredPeers walks the dropped peer-name list (already sorted
// + INACTIVE-filtered by BuildDesired) and joins each name against
// the peer Resource CR set to produce one DesiredPeer per entry:
// (name, peer DRBD node-id).
//
// Order matches `dropped` — callers that built drbdOpts off of
// dropped see the same name sequence here. Peers whose Resource CR
// is missing from `peers` (race window where the .res renderer
// reads addPeerEntries' output but the CR was deleted in-flight)
// land as name-only entries (nil node-id); the .res renderer omits
// peers without an allocated node-id.
func buildDesiredPeers(dropped []string, peers []blockstoriov1alpha1.Resource) []intent.DesiredPeer {
	if len(dropped) == 0 {
		return nil
	}

	byName := make(map[string]*blockstoriov1alpha1.Resource, len(peers))
	for i := range peers {
		byName[naming.Key(peers[i].Spec.NodeName)] = &peers[i]
	}

	out := make([]intent.DesiredPeer, 0, len(dropped))

	for _, name := range dropped {
		entry := intent.DesiredPeer{Name: name}

		if peerCR, ok := byName[naming.Key(name)]; ok {
			// Bug 342 C3: store the pointer (nil = unallocated, never
			// a spurious 0) so a peer legitimately on node-id 0 is
			// distinguishable from an unallocated peer downstream.
			if id := nodeIDOf(peerCR); id >= 0 {
				v := id
				entry.NodeID = &v
			}
		}

		out = append(out, entry)
	}

	return out
}

// mergeEffectiveProps splits the resolver's output into:
//   - DRBD options (DrbdOptions/...) → folded into drbdOpts so the
//     satellite's .res renderer drops them into the right section
//   - everything else → returned as the wire-side Props map
//
// nil effectiveProps falls back to target's own Spec.Props verbatim
// so the legacy single-scope path keeps working unchanged.
func mergeEffectiveProps(targetProps, effectiveProps, drbdOpts map[string]string) map[string]string {
	if effectiveProps == nil {
		return targetProps
	}

	wireProps := map[string]string{}

	for key, value := range effectiveProps {
		if strings.HasPrefix(key, drbd.PropPrefix) {
			drbdOpts[key] = value
		} else {
			wireProps[key] = value
		}
	}

	return wireProps
}

// nodeIDOf reads the persisted DRBD node-id off a Resource. The
// authoritative source is Spec.DRBDNodeID (identity-to-spec refactor);
// the legacy Status.DRBDNodeID is the fallback for not-yet-migrated
// objects mid-upgrade. Returns -1 when neither is allocated yet — the
// caller skips the replica from the wire so we never emit a stale id.
func nodeIDOf(r *blockstoriov1alpha1.Resource) int32 {
	if r.Spec.DRBDNodeID != nil {
		return *r.Spec.DRBDNodeID
	}

	if r.Status.DRBDNodeID != nil {
		return *r.Status.DRBDNodeID
	}

	return -1
}

// idLookup reports the persisted DRBD node-id for a replica name in
// the BuildDesired-scoped idOf map, distinguishing a key that is
// ABSENT (controller hasn't stamped the id yet) from one legitimately
// holding node-id 0. Bug 342 C3: the prior map[string]int32 form
// Go-zero-defaulted an absent key to 0, which rendered an unresolved
// local node as `node-id 0` and collided with whichever peer truly
// owned id 0 — the `peer node id cannot be my own node id (exit 10)`
// wedge on luks-autoplace. Returns (id, true) when present, (0, false)
// when absent.
func idLookup(idOf map[string]*int32, name string) (int32, bool) {
	p, ok := idOf[naming.Key(name)]
	if !ok || p == nil {
		return 0, false
	}

	return *p, true
}

// idValue is the value-form of idLookup for call sites that have
// already guaranteed the key is present (the satellite allocation
// gate for the local node; the `dropped` filter for peers). The
// false branch returns 0 only as a last-ditch fallback — callers
// that reach it on a genuinely-unresolved key produce a config the
// satellite will refuse rather than burn id 0 into the kernel.
func idValue(idOf map[string]*int32, name string) int32 {
	v, _ := idLookup(idOf, name)

	return v
}

// readDRBDPort returns the per-replica TCP port. Upstream LINSTOR
// allocates the port from the hosting node's range, not the RD's, so
// each replica owns its own value. Fallback to derivePort is the
// transitional safety net for in-flight reconciles before the
// controller's allocator catches up — new replicas always go through
// the per-node allocator.
func readDRBDPort(target *blockstoriov1alpha1.Resource, _ []blockstoriov1alpha1.Resource) int {
	if target.Spec.DRBDPort != nil {
		return int(*target.Spec.DRBDPort)
	}

	if target.Status.DRBDPort != nil {
		return int(*target.Status.DRBDPort)
	}

	return derivePort(naming.Key(target.Spec.ResourceDefinitionName))
}

// readDRBDMinor returns the BASE minor (volume 0) for the resource,
// used to populate DrbdOptions["minor"] and as the fallback for the
// satellite renderer when a per-volume DesiredVolume.Minor is unset.
// The authoritative per-volume minor lives on
// RD.Spec.VolumeDefinitions[].DRBDMinor (the satellite renders each
// volume's own minor); this base is the volume-0 minor on that RD,
// with fallbacks to the legacy Status mirror and the deterministic
// deriveMinor() for in-flight / mid-upgrade reconciles.
func readDRBDMinor(target *blockstoriov1alpha1.Resource, rd *blockstoriov1alpha1.ResourceDefinition) int {
	if rd != nil {
		for i := range rd.Spec.VolumeDefinitions {
			vd := &rd.Spec.VolumeDefinitions[i]
			if vd.VolumeNumber == 0 && vd.DRBDMinor != nil {
				return int(*vd.DRBDMinor)
			}
		}
	}

	if target.Status.DRBDMinor != nil {
		return int(*target.Status.DRBDMinor)
	}

	return deriveMinor(naming.Key(target.Spec.ResourceDefinitionName))
}

// peerPortOf reads the persisted DRBDPort off a peer Resource. The
// .res file's `peer.<name>.port` must reflect the port that peer
// listens on (its own allocation), not target's.
func peerPortOf(r *blockstoriov1alpha1.Resource, fallback int) int {
	if r.Spec.DRBDPort != nil {
		return int(*r.Spec.DRBDPort)
	}

	if r.Status.DRBDPort != nil {
		return int(*r.Status.DRBDPort)
	}

	return fallback
}

// addPeerEntries fills in `peer.<name>.{port,node-id,address}` keys
// on the DesiredResource's drbd_options map. Pulled out of
// BuildDesired to keep the latter under the funlen budget — this
// owns the per-peer fan-out plus the port/address lookups.
func addPeerEntries(drbdOpts map[string]string, dropped []string, peers []blockstoriov1alpha1.Resource, nodes []blockstoriov1alpha1.Node, pools []blockstoriov1alpha1.StoragePool, fallbackPort int, idOf map[string]*int32) {
	peerByName := make(map[string]*blockstoriov1alpha1.Resource, len(peers))
	for i := range peers {
		peerByName[naming.Key(peers[i].Spec.NodeName)] = &peers[i]
	}

	for _, peer := range dropped {
		peerPort := fallbackPort

		peerPool := ""

		if p, ok := peerByName[naming.Key(peer)]; ok {
			peerPort = peerPortOf(p, fallbackPort)
			peerPool = targetPoolName(p)
		}

		drbdOpts["peer."+peer+".port"] = strconv.Itoa(peerPort)
		// Bug 342 C3: dropped is already filtered to peers with a
		// resolved id, so idValue always hits here; the helper keeps
		// the absent->0 collision impossible if the filter ever drifts.
		drbdOpts["peer."+peer+".node-id"] = strconv.Itoa(int(idValue(idOf, peer)))
		drbdOpts["peer."+peer+".address"] = peerAddressWithPrefNic(peer, peerPool, nodes, pools)

		// Surface the peer's DISKLESS flag so the satellite's .res
		// renderer can emit `disk none;` instead of the diskful
		// placeholder for diskless peers.
		if p, ok := peerByName[naming.Key(peer)]; ok && slices.Contains(p.Spec.Flags, "DISKLESS") {
			drbdOpts["peer."+peer+".diskless"] = boolPropTrue
		}
	}
}

// targetPoolName extracts the StoragePool name a Resource lives in.
// Typed Spec.StoragePool wins (Phase 10.3); legacy props["StorPoolName"]
// is the fallback for clusters mid-migration.
func targetPoolName(r *blockstoriov1alpha1.Resource) string {
	if r.Spec.StoragePool != "" {
		return r.Spec.StoragePool
	}

	return r.Spec.Props["StorPoolName"]
}

// prefNicAddress resolves the node's NetInterface address named by
// the effective PrefNic prop (pool scope > node scope), falling back
// to drbdAddrAny when nothing pins an interface. drbdAddrAny is the
// placeholder the satellite swaps for its own pod IP at .res render
// time.
func prefNicAddress(nodeName, poolName string, nodes []blockstoriov1alpha1.Node, pools []blockstoriov1alpha1.StoragePool) string {
	prefNic := lookupPrefNic(nodeName, poolName, nodes, pools)
	if prefNic == "" {
		return drbdAddrAny
	}

	addr := lookupNetInterfaceAddress(nodeName, prefNic, nodes)
	if addr == "" {
		return drbdAddrAny
	}

	return addr
}

// peerAddressWithPrefNic returns the peer node's DRBD address with
// the PrefNic override on top: when the peer's storage pool (or the
// peer's Node CRD) carries a PrefNic prop, the matching NetInterface
// address wins over the generic SatelliteEndpoint discovery. Falls
// back to peerAddress() when nothing pins it (typical single-NIC
// clusters).
func peerAddressWithPrefNic(nodeName, poolName string, nodes []blockstoriov1alpha1.Node, pools []blockstoriov1alpha1.StoragePool) string {
	prefNic := lookupPrefNic(nodeName, poolName, nodes, pools)
	if prefNic != "" {
		if addr := lookupNetInterfaceAddress(nodeName, prefNic, nodes); addr != "" {
			return addr
		}
	}

	return peerAddress(nodeName, nodes)
}

// lookupPrefNic returns the PrefNic name DRBD must bind to on
// nodeName, honouring UG9's prop-scope precedence:
//
//  1. StoragePool.Spec.Props["PrefNic"] on the (nodeName, poolName)
//     pool — most-specific scope wins, matches `linstor
//     storage-pool set-property <node> <pool> PrefNic <nic>`.
//  2. Node.Spec.Props["PrefNic"] on the node — applies to every
//     storage pool on the node, including the diskless pool. Matches
//     `linstor node set-property <node> PrefNic <nic>` per
//     scenario 3.W03.
//
// Returns "" when neither scope sets the prop; the caller treats the
// empty result as "no override" and falls through to the next address
// source (peerAddress / drbdAddrAny).
func lookupPrefNic(nodeName, poolName string, nodes []blockstoriov1alpha1.Node, pools []blockstoriov1alpha1.StoragePool) string {
	if poolName != "" {
		for i := range pools {
			if !naming.Same(pools[i].Spec.NodeName, nodeName) {
				continue
			}

			if !naming.Same(pools[i].Spec.PoolName, poolName) {
				continue
			}

			if v := pools[i].Spec.Props["PrefNic"]; v != "" {
				return v
			}

			break
		}
	}

	for i := range nodes {
		if nodes[i].Name != naming.Key(nodeName) {
			continue
		}

		return nodes[i].Spec.Props["PrefNic"]
	}

	return ""
}

// lookupNetInterfaceAddress finds the NetInterface named ifaceName on
// the named Node CRD and returns its Address. Empty on any miss; the
// caller uses the empty result to fall through to the next address
// source rather than 500-ing.
func lookupNetInterfaceAddress(nodeName, ifaceName string, nodes []blockstoriov1alpha1.Node) string {
	for i := range nodes {
		if nodes[i].Name != naming.Key(nodeName) {
			continue
		}

		for j := range nodes[i].Spec.NetInterfaces {
			if nodes[i].Spec.NetInterfaces[j].Name == ifaceName {
				return nodes[i].Spec.NetInterfaces[j].Address
			}
		}

		return ""
	}

	return ""
}

// rdInitialized reports whether the RD's append-only `initialized`
// latch is set. The controller flips it true ONCE, the first time real
// data exists past day0 anywhere in the replica set, and NEVER clears
// it (internal/controller ensureSkipInitSyncDecision). A nil pointer
// (genuinely-fresh RD, or a CRD predating the field) reads as NOT
// initialized.
//
// Used by the auto-primary election: an initialized RD must never run
// the force-primary seed, because the seed only bootstraps the first
// replica of a brand-new RD. Reading this persisted latch is immune to
// the informer-cache trail that lets a respawned replica briefly miss a
// surviving data peer and wrongly win the election (the respawn-
// StandAlone wedge). Kept package-local here (rather than importing the
// internal/controller copy) to avoid an import cycle; the two readers
// are byte-identical and pinned by test.
func rdInitialized(rd *blockstoriov1alpha1.ResourceDefinition) bool {
	return rd != nil && rd.Spec.Initialized != nil && *rd.Spec.Initialized
}

// anyDiskfulPeerHasData reports whether any diskful PEER already holds
// committed data, observed via Status.Volumes[].DiskState. UpToDate,
// Consistent, and Outdated all mean the peer carries real data with a
// real Current UUID — a fresh local replica must SyncTarget from it
// rather than force-primary or day0-seed (either of which would mint /
// stamp an unrelated UUID and wedge the handshake in StandAlone). A
// fresh, never-promoted replica reports Inconsistent (or no DiskState
// at all until the observer reports), so a genuinely-fresh RD passes
// this gate and still gets its day0 skip-sync + force-primary seed.
//
// Day0-seeded fresh-sibling exception (staggered multi-replica create):
// a peer whose data-state volume reports a CurrentGI equal to the
// deterministic drbd.Day0GIFor value is a never-written day0 sibling —
// NOT a data source. Without this exception, a staggered create has the
// first replica reach UpToDate via its day0 set-gi seed BEFORE the
// second replica applies; the gate would then read that fresh sibling
// as data-bearing, deny the second replica its own day0 skip, and force
// a needless SyncTarget (and veto the seed-primary, risking the Bug 366
// recovery-promote wedge). A real relocate survivor mints a runtime
// current-UUID that cannot equal the deterministic day0 (2^-64
// collision), so it is still counted; a data-state volume with an empty
// / not-yet-observed CurrentGI is treated conservatively as
// data-bearing.
//
// Diskless peers never count: they have no backing data to seed from.
// Used both to suppress the seed-primary on a relocate (BuildDesired's
// auto-primary election) AND to gate the day0/peer GI-seed in the
// satellite (threaded via DesiredResource.PeerHasData → resolveVolumeSeed).
func anyDiskfulPeerHasData(peers []blockstoriov1alpha1.Resource) bool {
	for i := range peers {
		if slices.Contains(peers[i].Spec.Flags, apiv1.ResourceFlagDiskless) {
			continue
		}

		rdName := naming.Key(peers[i].Spec.ResourceDefinitionName)

		for j := range peers[i].Status.Volumes {
			vol := &peers[i].Status.Volumes[j]

			switch drbd.DiskState(vol.DiskState) {
			case drbd.DiskStateUpToDate,
				drbd.DiskStateConsistent,
				drbd.DiskStateOutdated:
				if !isDay0SeededVolume(rdName, vol) {
					return true
				}
				// Fresh day0-seeded sibling, never written — keep scanning.
			case drbd.DiskStateDiskless,
				drbd.DiskStateAttaching,
				drbd.DiskStateDetaching,
				drbd.DiskStateFailed,
				drbd.DiskStateNegotiating,
				drbd.DiskStateInconsistent,
				drbd.DiskStateDUnknown:
				// No committed data we can seed from; keep scanning.
			default:
				// Unknown/empty state — treat as "no data".
			}
		}
	}

	return false
}

// isDay0SeededVolume reports whether a peer's data-state volume carries
// nothing but the deterministic day0 GI — a fresh, never-written
// sibling that is NOT a data source. An empty CurrentGI returns false
// (conservative: not provably day0 ⇒ treat as data-bearing). Compares
// against the single drbd.Day0GIFor derivation the satellite stamps, so
// this gate and the satellite-side seed agree exactly.
func isDay0SeededVolume(rdName string, vol *blockstoriov1alpha1.ResourceVolumeStatus) bool {
	if vol.CurrentGI == "" {
		return false
	}

	return strings.EqualFold(vol.CurrentGI, drbd.Day0GIFor(rdName, vol.VolumeNumber))
}

// lowestDiskfulID picks the smallest allocated node-id among the
// diskful replicas of the RD. Used to deterministically choose which
// replica seeds the initial Primary on first activation.
//
// When ANY diskful peer is missing Status.DRBDNodeID the allocator
// hasn't finished yet — returning the sentinel here forces the
// auto-primary election to wait for the next reconcile. Without
// this guard each satellite sees only its own id (cache-trail race
// at first activation: peer's Resource is observed by the satellite
// before the controller-allocator stamps Status.DRBDNodeID on it),
// computes lowest==self, both stamp auto-primary=true, both run
// `drbdadm primary --force`, and the cluster lands in split-brain
// or both replicas stay Inconsistent. The satellite layer (see
// `waitForControllerAllocation`) is the primary defence; this is the
// dispatcher-level backstop for callers that pass an incomplete peer
// slice for reasons other than the c-r cache trail.
func lowestDiskfulID(target *blockstoriov1alpha1.Resource, peers []blockstoriov1alpha1.Resource) int32 {
	const sentinel int32 = 1 << 30

	if !diskfulPeersAllocated(target, peers) {
		return sentinel
	}

	low := sentinel

	consider := func(r *blockstoriov1alpha1.Resource) {
		if slices.Contains(r.Spec.Flags, "DISKLESS") {
			return
		}

		nodeID := nodeIDOf(r)
		if nodeID < 0 {
			return
		}

		if nodeID < low {
			low = nodeID
		}
	}

	consider(target)

	for i := range peers {
		// A peer on its way out is not this volume's replica to elect:
		// under a name whose earlier definition is still draining it
		// carries that volume's node id, and holding the lowest it kept
		// either new replica from seeding the initial Primary.
		if ReplicaLeaving(&peers[i]) {
			continue
		}

		consider(&peers[i])
	}

	return low
}

// ReplicaLeaving reports whether a replica is being deleted: its object
// carries a deletion timestamp, held by the satellite finalizer while DRBD
// tears it down, or the DELETE flag LINSTOR stamps on it. Such a replica
// still answers reads, with the node id, disk state and generation it had,
// and is no source for a decision about the replicas that stay.
func ReplicaLeaving(r *blockstoriov1alpha1.Resource) bool {
	return !r.DeletionTimestamp.IsZero() || slices.Contains(r.Spec.Flags, apiv1.ResourceFlagDelete)
}

// diskfulPeersAllocated reports whether every diskful replica (target
// + peers) carries an allocated Status.DRBDNodeID. Returns false the
// instant one diskful replica has a nil id — the caller must treat
// the auto-primary election as "not ready this pass" and let the
// next reconcile rerun once the controller-side allocator catches
// up. Diskless replicas are skipped: they never participate in the
// primary election (a diskless replica cannot host the initial
// SyncSource), and the allocator legitimately leaves their id nil
// during the brief window between Resource creation and the
// allocator stamping their Status.
func diskfulPeersAllocated(target *blockstoriov1alpha1.Resource, peers []blockstoriov1alpha1.Resource) bool {
	check := func(r *blockstoriov1alpha1.Resource) bool {
		if slices.Contains(r.Spec.Flags, "DISKLESS") {
			return true
		}

		return nodeIDOf(r) >= 0
	}

	if !check(target) {
		return false
	}

	for i := range peers {
		if !check(&peers[i]) {
			return false
		}
	}

	return true
}

// DiskfulPeersAllocated is the exported façade over
// `diskfulPeersAllocated`. The satellite reconciler calls it from
// `waitForControllerAllocation` (Bug 80) to gate the apply pass
// before any .res rendering — without an exported entry point the
// gate would have to re-implement the diskful filter, drifting from
// the dispatcher's own definition of "ready".
func DiskfulPeersAllocated(target *blockstoriov1alpha1.Resource, peers []blockstoriov1alpha1.Resource) bool {
	return diskfulPeersAllocated(target, peers)
}

// AllocatedNodeID is the exported façade over `nodeIDOf`: the replica's
// DRBD node-id, Spec first, and false when neither Spec nor Status
// carries one yet.
func AllocatedNodeID(r *blockstoriov1alpha1.Resource) (int32, bool) {
	id := nodeIDOf(r)

	return id, id >= 0
}

// replicaPool is the replica's default storage pool, in the precedence
// buildVolumes describes: the typed Spec.StoragePool, then the
// Resource's StorPoolName prop, then, for a diskful replica only, the
// definition's.
func replicaPool(rd *blockstoriov1alpha1.ResourceDefinition, target *blockstoriov1alpha1.Resource, diskless bool) string {
	pool := target.Spec.StoragePool
	if pool == "" {
		pool = target.Spec.Props["StorPoolName"]
	}

	if !diskless && pool == "" {
		pool = rd.Spec.Props["StorPoolName"]
	}

	return pool
}

// buildVolumes turns the parent ResourceDefinition's VolumeDefinitions
// into DesiredVolumes for the satellite. DISKLESS replicas still get
// volume entries — DRBD-9 needs a `volume { ... }` block per peer in
// the .res file (with `disk none;` for the diskless ones), otherwise
// the kernel side reports `"devices": []` and `drbdsetup status` has
// no per-volume info to surface state on. The applyStorage path on
// the satellite is gated by `!diskless` so emitting Volumes here is
// safe — it only feeds the .res renderer.
//
// StoragePool name comes from the per-VD `StorPoolName` prop (most
// specific — scenario 4.W26 / UG9 §"Placing volumes of one resource
// in different storage pools"), with fallback to the Resource's
// `StorPoolName` prop (LINSTOR-compatible key) and the RD-level
// default. For DISKLESS replicas it stays empty — the .res renderer
// treats empty as "no disk on this peer".
//
// The per-VD override (scenario 4.W26) lets `vol 0` land on a fast
// NVMe pool and `vol 1` on a slow HDD pool ON THE SAME NODE. Bug 76
// still enforces same-ProviderKind ACROSS REPLICAS of one VD (the
// placer never sees per-VD pool selection — that's a satellite-side
// routing decision made AFTER the placer has already picked the
// node), but the kinds across DIFFERENT VDs of the same RD are
// orthogonal.
func buildVolumes(rd *blockstoriov1alpha1.ResourceDefinition, target *blockstoriov1alpha1.Resource) []*intent.DesiredVolume {
	if rd == nil {
		return nil
	}

	diskless := slices.Contains(target.Spec.Flags, "DISKLESS")

	// Phase 10.3 step: typed `Spec.StoragePool` wins over the legacy
	// `Spec.Props["StorPoolName"]` so we don't read stale data when
	// the controller has already migrated. RD-level fallback still
	// goes through Props since RD has no typed slot for the pool
	// name (it lives on a per-volume VG.Props in
	// ResourceGroupVolumeGroup; the RD-prop fallback is the legacy
	// shim).
	// Pool resolution differs subtly between the diskful and
	// diskless paths. Diskful: full upstream-LINSTOR precedence chain
	// (Spec.StoragePool typed → Resource.Props legacy → RD.Props
	// legacy). Diskless: typed + Resource.Props only, NEVER the RD
	// fallback — a fresh DISKLESS replica that never had storage
	// MUST emit an empty pool so the satellite's reclaim path
	// (Bug 267) skips it; a toggled-to-diskless replica keeps the
	// historical Spec.StoragePool that the REST handler preserved on
	// demote, which is exactly the marker the satellite needs to
	// know which provider to call DeleteVolume against.
	rdPool := replicaPool(rd, target, diskless)

	// External-metadata pool (scenario 6.18, UG9
	// §"Using external DRBD metadata"). Resolves the
	// `StorPoolNameDrbdMeta` prop in the upstream-LINSTOR precedence
	// order — most-specific scope wins, terminated as soon as a
	// non-empty value is found. Diskless replicas don't carry a
	// backing disk and therefore have no metadata to route, so we
	// leave the field empty in that case.
	metaPool := ""
	if !diskless {
		metaPool = resolveMetaPool(target, rd)
	}

	// Optional clone source — set by the snapshot-restore-resource
	// REST handler on the target RD's Props. Format `<srcRD>:<snap>`.
	// When present, satellite materialises each volume via
	// Provider.RestoreVolumeFromSnapshot instead of CreateVolume so
	// the new replica starts with the snapshot's data instead of an
	// empty volume.
	const restoreFromKey = "BlockstorRestoreFromSnapshot"

	srcSnapshot := ""
	if rd.Spec.Props != nil {
		srcSnapshot = restoreSourceOnDisk(rd.Spec.Props[restoreFromKey])
	}

	out := make([]*intent.DesiredVolume, 0, len(rd.Spec.VolumeDefinitions))

	for _, vd := range rd.Spec.VolumeDefinitions {
		// A volume definition flagged DELETE is no volume of this replica
		// any more: leaving it out of the .res is what drops it from DRBD,
		// and the satellite deletes its storage once the apply went
		// through.
		if vd.Deleting() {
			continue
		}

		// Per-VD `StorPoolName` (scenario 4.W26) is the most-specific
		// scope and overrides the RD/Resource default. Empty value
		// falls through to the RD-level pool resolved above.
		// Diskless replicas still ignore per-VD pool — no backing
		// disk to provision regardless of what the prop says.
		pool := rdPool

		if !diskless {
			if v := vd.Props["StorPoolName"]; v != "" {
				pool = v
			}
		}

		// Per-volume minor (authoritative on RD.Spec). 0 == not yet
		// allocated; the satellite renderer falls back to the
		// DrbdOptions["minor"] base + volumeNumber derivation.
		minor := int32(0)
		if vd.DRBDMinor != nil {
			minor = *vd.DRBDMinor
		}

		out = append(out, &intent.DesiredVolume{
			VolumeNumber:   vd.VolumeNumber,
			SizeKib:        vd.SizeKib,
			StoragePool:    pool,
			SeedFromGI:     seedFromGI(target, vd.VolumeNumber),
			ObservedGI:     observedGI(target, vd.VolumeNumber),
			AppliedSizeKib: appliedSizeKib(target, vd.VolumeNumber),
			SourceSnapshot: srcSnapshot,
			Restored:       srcSnapshot != "" || store.VolumeWasRestored(rd.Spec.Props, vd.VolumeNumber),
			MetaPool:       metaPool,
			Minor:          minor,
		})
	}

	return out
}

// restoreSourceOnDisk names a restore's source definition the way its
// satellite named it on disk: by its CR name, as buildDesired does.
// The prop carries the source as the REST request spelled it, and a
// source registered as Pvc-Src was laid down as pvc-src. Anything that is
// not <srcRD>:<snap>, such as the cross-cluster form, is left for the
// satellite to refuse as it is.
func restoreSourceOnDisk(value string) string {
	parts := strings.Split(value, ":")
	if len(parts) != 2 || parts[0] == "" {
		return value
	}

	return naming.Key(parts[0]) + ":" + parts[1]
}

// StorPoolNameDrbdMetaKey is the upstream-LINSTOR prop key that
// routes DRBD activity-log + bitmap + generation-id state to a
// separate storage pool. Set by operators with e.g.
// `linstor rd set-property <rd> StorPoolNameDrbdMeta ssd-meta`.
//
// Exposed for the satellite-side reconciler which keys its meta
// volume naming on the same well-known string.
const StorPoolNameDrbdMetaKey = "StorPoolNameDrbdMeta"

// resolveMetaPool walks the upstream-LINSTOR scope precedence for
// StorPoolNameDrbdMeta — Resource → RD — returning the first non-
// empty value found. The full UG9 hierarchy (Node → RG → RD →
// Resource → VG → VD, most-specific wins) lives in
// pkg/effectiveprops; we only need the two scopes the dispatcher
// has direct objects for, because effectiveProps (already
// resolved upstream of this call) covers the Controller / RG /
// Node / VG / VD scopes via a merged map. We re-walk Resource and
// RD here because effectiveProps strips non-DrbdOptions/... keys
// into wireProps and isn't plumbed into buildVolumes today — a
// follow-up pass can unify the two readers once buildVolumes
// takes effectiveProps directly.
func resolveMetaPool(target *blockstoriov1alpha1.Resource, rd *blockstoriov1alpha1.ResourceDefinition) string {
	if v := target.Spec.Props[StorPoolNameDrbdMetaKey]; v != "" {
		return v
	}

	if rd != nil {
		if v := rd.Spec.Props[StorPoolNameDrbdMetaKey]; v != "" {
			return v
		}
	}

	return ""
}

// seedFromGI looks up the controller-allocated SeedFromGI for the
// given volume number. Empty when the controller hasn't picked a peer
// yet (fresh-cluster, no UpToDate peer to seed from); the satellite
// then skips drbdmeta seeding and pays the full initial-sync cost
// for that volume. Phase 8.1.
func seedFromGI(target *blockstoriov1alpha1.Resource, volumeNumber int32) string {
	for i := range target.Spec.Volumes {
		if target.Spec.Volumes[i].VolumeNumber == volumeNumber {
			return target.Spec.Volumes[i].SeedFromGI
		}
	}

	return ""
}

// withDeviceSizes stamps every volume with the largest DRBD device size
// any replica of the definition reports for it, this one included. A
// diskless replica reports the size its peers agreed on, so a replica
// toggled to diskful finds it on its own status as well.
func withDeviceSizes(vols []*intent.DesiredVolume, target *blockstoriov1alpha1.Resource, peers []blockstoriov1alpha1.Resource) []*intent.DesiredVolume {
	for _, vol := range vols {
		vol.DeviceSizeKib = reportedDeviceSize(target, vol.VolumeNumber)

		for i := range peers {
			vol.DeviceSizeKib = max(vol.DeviceSizeKib, reportedDeviceSize(&peers[i], vol.VolumeNumber))
		}
	}

	return vols
}

// reportedDeviceSize is the DRBD device size res reports for the given
// volume, 0 when it reports none.
func reportedDeviceSize(res *blockstoriov1alpha1.Resource, volumeNumber int32) int64 {
	for i := range res.Status.Volumes {
		if res.Status.Volumes[i].VolumeNumber == volumeNumber {
			return res.Status.Volumes[i].DeviceSizeKib
		}
	}

	return 0
}

// observedGI is the current GI the satellite last reported for the given
// volume of target, or "" when it never reported one.
func observedGI(target *blockstoriov1alpha1.Resource, volumeNumber int32) string {
	for i := range target.Status.Volumes {
		if target.Status.Volumes[i].VolumeNumber == volumeNumber {
			return target.Status.Volumes[i].CurrentGI
		}
	}

	return ""
}

// appliedSizeKib returns the size the satellite last finished applying
// for this volume on the target replica, or 0 when it never reported one.
func appliedSizeKib(target *blockstoriov1alpha1.Resource, volumeNumber int32) int64 {
	for i := range target.Status.Volumes {
		if target.Status.Volumes[i].VolumeNumber == volumeNumber {
			return target.Status.Volumes[i].AppliedSizeKib
		}
	}

	return 0
}

// kubeInternalNICName is the well-known NetInterface name carrying the
// corev1.Node InternalIP (a host-routable address). Populated by the
// register / label-sync path when blockstor knows the kube view of a
// node; preferred over arbitrarily-ordered NetInterfaces so we don't
// trip over piraeus-operator's habit of overwriting
// `Spec.NetInterfaces[0].Address` with the satellite **pod** IP (a
// pod-CIDR address that's only routable inside the CNI — DRBD peer
// connect fails). See Bug 48.
const kubeInternalNICName = "k8s-internal"

// defaultNICName is the upstream-LINSTOR convention for "the
// satellite endpoint" when nodes carry multiple NetInterfaces. We
// prefer it over a positional [0] read so manifest reordering doesn't
// silently flip which address gets stamped into peer blocks.
const defaultNICName = "default"

// lookupEndpoint reads the satellite endpoint from the matching Node CRD.
// Precedence:
//
//  1. typed `Spec.SatelliteEndpoint` (Phase 10.3 native field)
//  2. legacy `Spec.Props["SatelliteEndpoint"]` (partially-migrated clusters)
//  3. `Spec.NetInterfaces` by name: "k8s-internal" → "default" → first
//     non-empty entry. The named lookups exist because piraeus-operator
//     installed alongside blockstor (LinstorCluster.spec.externalController.url
//     pointing at blockstor's apiserver) overwrites
//     `Spec.NetInterfaces[0].Address` with the satellite pod IP — a
//     pod-CIDR address that isn't routable peer-to-peer. The
//     register / label-sync layer publishes the routable
//     corev1.Node InternalIP under the "k8s-internal" name so the
//     dispatcher can prefer it without doing CIDR detection here.
//     When no named interface is present we fall through to the
//     legacy "first non-empty" behaviour so single-NIC clusters keep
//     working unchanged. (Bug 48)
//
// Match is by naming.Key, so a replica that stores the node's CR name and
// one written before in the registered spelling both resolve.
func lookupEndpoint(nodeName string, nodes []blockstoriov1alpha1.Node) string {
	for i := range nodes {
		if nodes[i].Name != naming.Key(nodeName) {
			continue
		}

		if ep := nodes[i].Spec.SatelliteEndpoint; ep != "" {
			return ep
		}

		if ep := nodes[i].Spec.Props["SatelliteEndpoint"]; ep != "" {
			return ep
		}

		return preferredNetInterfaceAddress(nodes[i].Spec.NetInterfaces)
	}

	return ""
}

// preferredNetInterfaceAddress walks a node's NetInterfaces in the
// dispatcher's name-preference order — "k8s-internal" first (the
// host-routable corev1 InternalIP), then "default" (the upstream-
// LINSTOR convention), then the first non-empty entry as a final
// fallback for single-NIC clusters. Empty when no NetInterface
// carries an address; the caller treats that as "node not ready"
// and emits the drbdAddrAny placeholder.
func preferredNetInterfaceAddress(ifaces []blockstoriov1alpha1.NodeNetInterface) string {
	for _, name := range []string{kubeInternalNICName, defaultNICName} {
		for j := range ifaces {
			if ifaces[j].Name == name && ifaces[j].Address != "" {
				return ifaces[j].Address
			}
		}
	}

	for j := range ifaces {
		if ifaces[j].Address != "" {
			return ifaces[j].Address
		}
	}

	return ""
}

// peerAddress looks up `nodeName`'s SatelliteEndpoint and returns
// just the host part (no port). Falls back to the 0.0.0.0 placeholder
// when the node is unknown or hasn't registered yet — the satellite
// will surface a per-resource error in that case which is exactly the
// signal the controller needs to retry.
func peerAddress(nodeName string, nodes []blockstoriov1alpha1.Node) string {
	endpoint := lookupEndpoint(nodeName, nodes)
	if endpoint == "" {
		return drbdAddrAny
	}

	host, _, err := net.SplitHostPort(endpoint)
	if err == nil {
		return host
	}

	// NetInterface addresses are bare literals, including IPv6 without a port.
	return strings.Trim(endpoint, "[]")
}

// DerivePort exposes derivePort to the controller's bootstrap-time
// allocation path — the controller falls back to it for the first
// replica of a fresh RD when no sibling has a persisted port yet.
// Production clusters should swap this for a TcpPortPool allocator
// (Phase 8.1) that detects collisions; deterministic hashing means
// two RDs with the same name-prefix-hash collide silently today.
func DerivePort(rd string) int { return derivePort(rd) }

// DeriveMinor mirrors DerivePort for /dev/drbd<N>.
func DeriveMinor(rd string) int { return deriveMinor(rd) }

// derivePort hashes the RD name into blockstor's default TCP-port
// allocation window 20000–20999 — disjoint from upstream LINSTOR's
// 7000–7999 so the two can coexist on the same nodes. This is only the
// transitional fallback used before the controller's allocator stamps a
// real port; collisions on a real cluster are handled by the autoplacer,
// but for the smoke we live with the hash.
func derivePort(rd string) int {
	const (
		portBase  = 20000
		portRange = 1000
	)

	digest := sha256.Sum256([]byte(rd))

	return portBase + int(binary.BigEndian.Uint16(digest[:2])%portRange)
}

// deriveMinor likewise hashes into 20000–28999 — blockstor's default
// minor window, disjoint from upstream LINSTOR's 1000+ defaults.
func deriveMinor(rd string) int {
	const (
		minorBase  = 20000
		minorRange = 9000
	)

	digest := sha256.Sum256([]byte(rd))

	return minorBase + int(binary.BigEndian.Uint16(digest[2:4])%minorRange)
}
