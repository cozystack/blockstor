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

package satellite

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/cozystack/blockstor/pkg/drbd"
	"github.com/cozystack/blockstor/pkg/luks"
	"github.com/cozystack/blockstor/pkg/naming"
	intent "github.com/cozystack/blockstor/pkg/satellite/intent"
	"github.com/cozystack/blockstor/pkg/storage"
)

// ReconcilerConfig parametrises a Reconciler.
//
// Providers maps the satellite's local storage-pool names to provisioned
// `storage.Provider` instances; an unknown pool fails the per-resource
// Apply with a surfaced error message.
//
// Adm, StateDir and NodeName drive the DRBD half: when set, Apply also
// renders the `.res` file under StateDir, runs `drbdadm create-md` on
// first activation, and `drbdadm adjust` on every reconcile.
type ReconcilerConfig struct {
	Providers map[string]storage.Provider

	// Adm is the drbdadm wrapper. nil → DRBD half is disabled (storage
	// only). Useful for unit tests of the storage path without DRBD.
	Adm *drbd.Adm

	// StateDir is where `.res` files land. Required when Adm is set.
	StateDir string

	// DeviceWaitTimeout/DeviceWaitPoll bound waitForBlockDevice, which
	// closes the zfs-create/udev race before a freshly created zvol is
	// consumed. Zero values fall back to deviceWaitTimeoutDefault /
	// deviceWaitPollDefault; tests shrink them to keep the wait loop fast.
	DeviceWaitTimeout time.Duration
	DeviceWaitPoll    time.Duration

	// DeviceSizeKib reads a block device's size; a pass that grew a
	// volume reports the size applied only once the device shows it.
	// nil reads sysfs; tests inject a fake.
	DeviceSizeKib func(ctx context.Context, device string) (int64, error)

	// NodeName is this satellite's identifier; the reconciler uses it
	// to know which Peer entries describe local vs. remote.
	NodeName string

	// LocalAddress is the IP this satellite's DRBD layer should bind
	// to. Falls back into the .res file's `address` line on the local
	// `on <node>` block whenever the controller-supplied address is
	// the placeholder "0.0.0.0" (which it always is until controller
	// learns each satellite's pod IP).
	LocalAddress string

	// ShipExec runs the snapshot-ship subprocess (zfs send|recv,
	// thin-send-recv, …). Production wires storage.RealExec; tests
	// inject FakeExec to assert the command line without spinning up
	// a real ssh / zfs / thin tool.
	ShipExec storage.Exec

	// Cryptsetup is the LUKS-layer wrapper. nil → LUKS in the layer
	// stack is rejected (the satellite can't fulfil it). Production
	// wires luks.NewCryptsetup(storage.RealExec{}); tests inject
	// FakeExec.
	Cryptsetup *luks.Cryptsetup

	// LUKSKeys provides each LUKS volume's password. nil → LUKS in the
	// layer stack is rejected. The agent injects it post-manager
	// construction via SetLUKSKeys: it needs the manager's clients.
	LUKSKeys LUKSKeys

	// CrossNodeFetcher pulls a snapshot from a peer satellite when
	// the local node doesn't host it. nil → no cross-node fallback,
	// materializeVolume falls through to a blank CreateVolume (the
	// pre-Phase-11 behaviour). The agent injects this post-manager
	// construction via SetCrossNodeFetcher because the implementation
	// needs the controller-runtime client only the manager owns.
	CrossNodeFetcher CrossNodeFetcher

	// MetadataCreatedStamper writes the `MetadataCreated=True`
	// Status Condition onto the parent Resource CRD after
	// `drbdmeta create-md` succeeds. nil → the satellite falls
	// back to the legacy on-disk `<rd>.md-created` marker for
	// firstActivation derivation (compatible with unit tests that
	// don't wire an apiserver). The agent injects this
	// post-manager construction via SetMetadataCreatedStamper —
	// the implementation needs the controller-runtime client only
	// the manager owns. Phase 11.3 Stage 1.
	MetadataCreatedStamper MetadataCreatedStamper

	// FilesystemFormattedStamper writes the
	// `FilesystemFormatted=True` Status Condition onto the parent
	// Resource CRD after `runAutoMkfs` reports every diskful
	// volume as carrying a filesystem (freshly mkfs'd or adopted
	// via blkid). nil → the satellite falls back to the legacy
	// on-disk `<rd>.mkfs.done` marker for both the
	// `needsAutoMkfsRetry` predicate and the `runAutoMkfs`
	// fast-path (compatible with unit tests that don't wire an
	// apiserver). The agent injects this post-manager construction
	// via SetFilesystemFormattedStamper — the implementation needs
	// the controller-runtime client only the manager owns. Phase
	// 11.3 Stage 2.
	FilesystemFormattedStamper FilesystemFormattedStamper

	// SkipDiskClearer releases the satellite's SSA claim on the
	// `DrbdOptions/SkipDisk` Spec.Props key when the kernel
	// re-emerges healthy (Bug 278: Talos kernel upgrade reattach).
	// nil → auto-clear path is disabled (compatible with unit tests
	// that don't wire an apiserver). The agent injects this
	// post-manager construction via SetSkipDiskClearer — the
	// implementation needs the controller-runtime client only the
	// manager owns.
	SkipDiskClearer SkipDiskClearer

	// Exec runs auxiliary shell-outs the reconciler owns directly
	// (currently: `mkfs.<type>` for the RG-driven auto-mkfs path,
	// scenario 9.W14). Production wires `storage.RealExec`; tests
	// inject `storage.FakeExec` and assert the exact command line.
	// nil disables auto-mkfs entirely — the seed path still promotes
	// and demotes via Adm, but a configured `FileSystem/Type` prop
	// becomes a no-op rather than panicking.
	Exec storage.Exec

	// UnresolvedPoolDwell is how long a diskful replica whose volumes
	// name no storage pool waits for one before its apply fails.
	// Zero means unresolvedPoolDwellDefault.
	UnresolvedPoolDwell time.Duration
}

// CrossNodeFetcher abstracts the "fetch a snapshot from a peer that
// hosts it locally" half of the cross-node clone path. Lives behind
// an interface so satellite.Reconciler stays free of a direct
// controller-runtime client dependency — the K8s lookup + peer-IP
// resolution + stream HTTP GET sits in pkg/satellite/controllers
// where the cached client already lives.
type CrossNodeFetcher interface {
	// Fetch opens a byte stream of (srcRD, snap, vol) from a peer
	// satellite. Returns the stream + the peer node name it came
	// from (for logging). On storage.ErrNotFound, NO peer hosts the
	// snapshot locally — the caller must decide whether to fall
	// through to a blank create or surface the error.
	Fetch(ctx context.Context, srcRD, snap string, vol int32) (io.ReadCloser, string, error)
}

// LUKSVolume names one volume of this node's replica to the LUKS key
// provider: the definition's and the node's CR names, the volume number,
// and the snapshot the volume was restored from, `<rd>:<snap>`, if any.
type LUKSVolume struct {
	Resource       string
	Node           string
	Volume         int32
	SourceSnapshot string
}

// LUKSCandidate is a password a restored volume may have been encrypted
// under: the one a snapshot recorded for the source replica on Node. Adopt
// stores it on this node's replica.
type LUKSCandidate struct {
	Node     string
	Password []byte
	Adopt    func(ctx context.Context) error
}

// LUKSKeys hands the LUKS layer each volume's password. The passwords are
// stored wrapped on the replica's Resource; the implementation, in
// pkg/satellite/controllers, unwraps them with the cluster master key.
type LUKSKeys interface {
	// Stored returns the volume's password, luks.ErrNoLUKSKey when the
	// replica carries none, luks.ErrMasterKeyLocked when the master key
	// is not unlocked, luks.ErrMasterKeyMismatch when the password is
	// wrapped under another master key.
	Stored(ctx context.Context, vol LUKSVolume) ([]byte, error)

	// Generate makes a new password for the volume and returns it only
	// once the replica carries it, so no device is ever formatted with a
	// password that is not stored.
	Generate(ctx context.Context, vol LUKSVolume) ([]byte, error)

	// SnapshotCandidates returns the passwords the volume's source
	// snapshot recorded for it, this node's first.
	SnapshotCandidates(ctx context.Context, vol LUKSVolume) ([]LUKSCandidate, error)
}

// MetadataCreatedStamper abstracts the "stamp the
// `MetadataCreated=True` Status Condition on a Resource CRD" verb.
// Mirrors `CrossNodeFetcher`: the K8s SSA call lives in
// pkg/satellite/controllers (where the cached client owns the
// apiserver wire) while the satellite's apply chain stays free of
// a controller-runtime client dependency. Phase 11.3 Stage 1.
type MetadataCreatedStamper interface {
	// StampMetadataCreated SSA-patches a `MetadataCreated=True`
	// Condition onto the Resource CR of the replica of resourceName
	// on nodeName, both as the apply chain knows them (the
	// definition's and the node's CR names); the stamper maps them
	// to the CR the store named. Idempotent — repeat calls converge
	// on the same Condition shape (LastTransitionTime moves forward
	// on apiserver-side transition only, not on every patch).
	StampMetadataCreated(ctx context.Context, resourceName, nodeName string) error

	// StampMetadataFound stamps the same Condition with a distinct
	// Reason for a replica whose metadata dump-md found on every
	// volume, so create-md did not run (an adopted replica, or one
	// re-probed after its marker was lost).
	StampMetadataFound(ctx context.Context, resourceName, nodeName string) error
}

// FilesystemFormattedStamper abstracts the "stamp the
// `FilesystemFormatted=True` Status Condition on a Resource CRD"
// verb. Mirrors `MetadataCreatedStamper`: the K8s SSA call lives
// in pkg/satellite/controllers (where the cached client owns the
// apiserver wire) while the satellite's apply chain stays free of
// a controller-runtime client dependency. Phase 11.3 Stage 2.
type FilesystemFormattedStamper interface {
	// StampFilesystemFormatted SSA-patches a
	// `FilesystemFormatted=True` Condition onto Resource
	// <resourceName>.Status.Conditions. Idempotent — repeat calls
	// converge on the same Condition shape (LastTransitionTime
	// moves forward on apiserver-side transition only, not on
	// every patch).
	StampFilesystemFormatted(ctx context.Context, resourceName, nodeName string) error

	// StampFilesystemObserved SSA-patches the same
	// `FilesystemFormatted=True` Condition with a distinct
	// `Reason` (FilesystemObserved vs MkfsSucceeded) so the audit
	// trail distinguishes filesystems the satellite formatted
	// itself from filesystems it merely observed via blkid on a
	// device created by an external actor (Ganesha sidecar, manual
	// `mkfs.ext4 -F`, operator-recovery). Same FieldOwner + SSA
	// shape as StampFilesystemFormatted — only Reason/Message
	// differ — so the listMap merge on `type=FilesystemFormatted`
	// keeps both writers cleanly sharing one Condition entry
	// without disturbing `.status.volumes` ownership.
	StampFilesystemObserved(ctx context.Context, resourceName, nodeName string) error
}

// SkipDiskClearer abstracts the "release the satellite's SSA claim
// on Spec.Props[DrbdOptions/SkipDisk]" verb used by the Bug 278
// auto-clear path. The clearer applies a Spec.Props document under
// the same FieldOwner the observer used to stamp SkipDisk
// defensively, but without the SkipDisk key — SSA's per-key map
// merge releases that owner's claim and, when nobody else owns the
// key, the apiserver deletes it from Spec.Props. The next
// dispatcher cycle re-resolves the Spec without SkipDisk, the
// reconciler's `isSkipDiskEnabled` gate flips false, and the next
// `drbdadm adjust` re-attaches the kernel-healthy lower disk.
//
// Lives behind an interface so satellite.Reconciler stays free of
// a controller-runtime client dependency — the K8s SSA call lives
// in pkg/satellite/controllers (where the cached client owns the
// apiserver wire). Mirrors MetadataCreatedStamper /
// FilesystemFormattedStamper. Bug 278.
type SkipDiskClearer interface {
	// ClearSkipDisk SSA-applies Resource <resourceName>.Spec.Props
	// without the SkipDisk key, under the observer's own
	// FieldOwner. Idempotent — repeat calls converge on the
	// "owner releases the key" state (the apiserver no-ops the
	// second apply because the claim is already gone). NotFound
	// on the Resource CRD is silently swallowed by the
	// implementation: the convergence-pending case is the same as
	// the observer's stamp path and surfacing it here would force
	// every caller to re-implement the same silence.
	ClearSkipDisk(ctx context.Context, resourceName string) error
}

// Reconciler turns a controller-pushed DesiredResource set into local
// state. Phase-3 cut: storage provisioning + DRBD .res / drbdadm.
//
// The Reconciler also keeps an in-memory map of which storage pool each
// resource lives in (last-seen from Apply). Snapshot RPCs use it to
// dispatch to the correct provider without the controller having to
// pass the pool on every call.
type Reconciler struct {
	cfg ReconcilerConfig

	// ensureDeviceNode creates /dev/drbd<minor> where no udev does;
	// drbd.EnsureDeviceNode, swapped out by tests.
	ensureDeviceNode func(minor int) error

	mu             sync.Mutex
	resourceToPool map[string]string

	// droppedOptions is why the .res rendered for each resource during
	// the apply in flight left options out; see noteDroppedOptions.
	droppedOptions map[string][]string

	// seenStuckAt is the in-memory debounce table for the Bug 342
	// v3 proactive kernel cleanup (Pass 3 stuck-slot probe). Keyed
	// by "<rd>/<peerName>"; value is the first wall-clock time the
	// satellite observed that slot in the Connecting / StandAlone
	// state with no peer-device configured. Subsequent reconciles
	// compare time.Since(first) against the configurable grace
	// before tearing the slot down; any reconcile where the slot
	// is no longer stuck clears the entry so the timer resets on
	// the next healthy probe. Lives in process memory only — a
	// satellite restart resets the table, at worst delaying
	// recovery by `grace` (default 30s).
	seenStuckAt map[string]time.Time

	// adoptionHeldSince records, per resource name, when this node first
	// held the first render of an adopted kernel slot because a peer it
	// is connected to has no Resource yet (AdoptedPeersWithoutResource).
	// Process memory only: a restart restarts the wait.
	adoptionHeldSince map[string]time.Time

	// lastRecordedGI is the last GI RecordObservedGI wrote per
	// "<resource>/<volume>", so a steady GI is not rewritten every tick.
	lastRecordedGI map[string]string

	// restoreBlankFallback records, per "<resource>/<volNumber>", that a
	// snapshot-restore-backed volume could NOT be materialised from the
	// snapshot on THIS node and fell back to a blank CreateVolume (no local
	// snapshot, and cross-node fetch absent or missed). It is written in
	// materializeVolume during applyStorage and consulted in the SAME
	// reconcile pass by resolveVolumeSeed (Bug 397, P0 DATA INTEGRITY): a
	// blank-fallback replica MUST NOT take the day0 skip-init-sync seed — it
	// holds NO snapshot data, so it has to come up Inconsistent and
	// SyncTarget the real restored peer instead of latching UpToDate empty.
	//
	// A volume that genuinely received the clone (RestoreVolumeFromSnapshot
	// or cross-node recv succeeded) is recorded as false, so the legitimate
	// all-clone restore fast-path keeps its skip (every diskful replica is
	// byte-identical to the snapshot). Process-memory only; a restart loses
	// the marker, so resolveVolumeSeed additionally requires the positive
	// restoreClonedHere proof before a restore-backed volume may day0-skip.
	restoreBlankFallback map[string]bool

	// growSteps records, per "<resource>/<volNumber>", the grow step
	// this pass took for a grow the replica has not finished (planGrow).
	// Written in applyStorage and read by buildVolumeResults in the same
	// pass, which then reports the size applied only once the device
	// shows it.
	growSteps map[string]growStep

	// resizeRetries counts, per "<resource>/<volNumber>", the passes in
	// a row whose re-run resize left the device short (noteRetryInVain).
	// Process memory only: a restart allows another resizeRetryLimit.
	resizeRetries map[string]resizeRetry

	// metadataSlots records, per "<resource>/<volNumber>", the peer-slot
	// count the volume's superblock holds, as this process created it
	// or read it: a grow sizes the metadata for it before the read is
	// published (Status.MetadataPeerSlots), and it is not read twice.
	// Process memory only: after a restart the published count serves.
	metadataSlots map[string]int32

	// luksHeaders records, per "<resource>/<volNumber>", what the LUKS
	// header on the volume's backing takes from its front, as this
	// process read it (luksHeaderKib), so it is read once and not on
	// every pass. Process memory only.
	luksHeaders map[string]luksHeader

	// luksUnfitted lists, per "<resource>/<volNumber>", the backings this
	// process formatted and has not yet grown to hold their header
	// (fitBackingToLUKSHeader). Process memory only.
	luksUnfitted map[string]struct{}

	// restoreClonedHere records, per "<resource>/<volNumber>", whether
	// this process itself cloned or received the snapshot into a volume
	// that was not on disk before (true), or first found the volume
	// already there (false). Only true lets a restored replica seed
	// itself UpToDate (restoredCloneSeed): a provider reports a restore
	// onto an existing volume as done, so after a restart a blank
	// fallback whose metadata step never finished would otherwise read
	// as a clone. Process-memory only, and a lost record reads as "not
	// cloned here", which costs a sync, never data.
	restoreClonedHere map[string]bool

	// lastRecoveryPromoteAt throttles the Bug 366 recovery-promote
	// self-heal (maybeRecoveryPromote). Keyed by resource name; value
	// is the last wall-clock time this node fired a recovery-promote
	// for it. runAutoPromote (`primary --force` → mkfs → `secondary`)
	// itself churns kernel state, generating events2 frames that
	// re-trigger the reconcile while the predicate still holds (peer
	// Inconsistent + no Primary mid-resync) — without a throttle the
	// self-heal hot-loops at ~3 Hz, starving the very resync it is
	// meant to drive (stand-measured: ~589 re-arms on one staggered
	// create). The throttle fires the promote at most once per
	// recoveryPromoteThrottle so the kernel-driven SyncTarget has room
	// to make progress between nudges. Process-memory only; a restart
	// resets it (at worst one extra promote).
	lastRecoveryPromoteAt map[string]time.Time

	// firstLateAddStallAt records, per resource name, the first wall-clock
	// time this node observed a STALLED late-add resync (BUG-048
	// NeedsLateAddResyncKick) without yet kicking it. The kick
	// (disconnect+adjust) only fires once the stall has PERSISTED beyond
	// lateAddStallDwell, so the normal, transient DRBD volume-resync
	// serialization (vol-N legitimately PausedSyncS/dependency for a few
	// seconds while vol-(N-1) finishes) is never mistaken for the wedge
	// and disrupted. Cleared when the stall clears (predicate stops
	// holding). Process-memory only; a restart resets it (at worst one
	// extra dwell window before the kick).
	firstLateAddStallAt map[string]time.Time

	// restoreSnapshotMissingTries counts, per "<resource>/<volNumber>",
	// how many consecutive reconcile passes a snapshot-restore-backed
	// volume found its source `@snap` ABSENT locally (ErrNotFound from
	// RestoreVolumeFromSnapshot) with no cross-node fetcher configured.
	// Bug 038 (defense-in-depth): the per-node `@snap` is materialised
	// ASYNCHRONOUSLY by the SnapshotReconciler, so a node-local restore
	// replica that reconciles a beat early would otherwise fall straight
	// through to a TERMINAL blank CreateVolume (poisoning datasetExists
	// so the later clone never runs). Instead we REQUEUE the reconcile
	// up to restoreSnapshotMissingBudget times — giving the local
	// snapshot time to land — before falling back to the blank create.
	// A genuinely cross-node / ship-only replica (the snapshot will
	// never be local) exhausts the budget quickly and degrades to the
	// pre-fix blank-fallback + DRBD resync path. The REST-side
	// snapshot-readiness gate is the primary fix; this is the backstop
	// for the residual CRD-status-vs-on-disk window. Process-memory
	// only; a restart resets the counter (at worst a few extra requeues).
	restoreSnapshotMissingTries map[string]int

	// demotes paces the retry of a demote this satellite still owes a
	// replica it promoted itself; see auto_demote.go.
	demotes demoteRetry

	// inflight marks the resources an apply or delete is changing; see
	// inflight.go.
	inflight inFlight

	// retryAt is, per resource name, when a pass put off work that is
	// due again with no event to bring it: a dwell window, a throttle,
	// a best-effort step that failed. The satellite runs no periodic
	// pass of a converged replica, so the controller asks for it with
	// TakeRetry once the pass is done. Serialised by mu.
	retryAt map[string]time.Time
	// adjustFailed records the resources whose last adjust failed, so
	// the next one is a full adjust (adjustFailedBefore). The marker file
	// beside the .res carries it across a satellite restart. A delete
	// drops both, so a resource re-created under the name does not
	// inherit the record.
	adjustFailed map[string]bool

	// firstUnresolvedPoolAt records, per resource name, when an apply
	// first met the diskful replica without a storage pool. The apply
	// waits for the pool until unresolvedPoolDwell has passed, then
	// fails. Process-memory only; a restart starts the wait over.
	firstUnresolvedPoolAt map[string]time.Time

	// failedDRBDApply holds the resources whose last DRBD apply failed,
	// so tearDownReidentifiedPeers reads the kernel on the next pass even
	// when the .res already names every peer under its current node-id.
	// Process memory only: after a restart the first failing pass sets it
	// again.
	failedDRBDApply map[string]bool
}

// unresolvedPoolDwellDefault is how long a diskful replica without a
// storage pool waits for one. A fresh replica the satellite sees a beat
// before the write that gives it its pool gets the pool within seconds.
// One still without a pool after this was created or promoted without
// one, which nothing on the controller side fills in later, so its
// apply fails, with the Event and the back-off that tell the operator.
// Kept under controllerWaitReportAfter, so the wait never reads as a
// controller that cannot stamp the replica.
const unresolvedPoolDwellDefault = 30 * time.Second

// recoveryPromoteThrottle bounds how often a single resource may fire
// the Bug 366 recovery-promote self-heal. Generous relative to a
// kernel resync's progress cadence but short enough that a genuine
// wedge (peer truly stuck Inconsistent with no Primary) still gets a
// fresh nudge promptly.
const recoveryPromoteThrottle = 10 * time.Second

// lateAddStallDwell is how long a late-add resync must REMAIN stalled
// (LateAddResyncKickVolumes continuously non-empty) before
// maybeKickLateAddResync fires the per-volume invalidate. It is a SECONDARY
// guard against disrupting the normal, transient DRBD volume-resync
// serialization — the PRIMARY guard is peerDeviceResyncInProgress, which
// already backs the kick off whenever any resync on the volume is actively
// progressing (so a freshly-serialized vol-N that is about to start is not
// invalidated). The dwell adds a small settling margin so a stall that is
// momentarily mis-read clears on its own first. Kept short so a genuine
// FROZEN wedge (oos never moves) recovers well inside the operator/L7
// convergence budget; far longer than the sub-second window in which a
// just-added volume transitions through its handshake states.
const lateAddStallDwell = 20 * time.Second

// restoreSnapshotMissingBudget bounds how many consecutive reconcile
// passes a node-local snapshot-restore volume may REQUEUE on a
// not-yet-materialised local `@snap` before falling through to the
// blank-fallback CreateVolume (Bug 038 defense-in-depth — see
// Reconciler.restoreSnapshotMissingTries). Controller-runtime requeues
// with backoff, so a handful of attempts covers the
// SnapshotReconciler's sub-second per-node create latency with room to
// spare, while a genuinely cross-node / ship-only replica (snapshot
// never local) exhausts the budget within seconds and degrades to the
// pre-fix DRBD-resync blank fallback.
const restoreSnapshotMissingBudget = 5

// NewReconciler constructs a Reconciler from cfg.
//
//nolint:gocritic // value receiver matches the public constructor convention; ReconcilerConfig is the agent's flag bundle.
func NewReconciler(cfg ReconcilerConfig) *Reconciler {
	if cfg.Providers == nil {
		// ApplyStoragePools registers providers into this map at
		// runtime; nil-init would panic on the first dynamic pool.
		cfg.Providers = map[string]storage.Provider{}
	}

	return &Reconciler{
		cfg:                         cfg,
		ensureDeviceNode:            drbd.EnsureDeviceNode,
		resourceToPool:              map[string]string{},
		seenStuckAt:                 map[string]time.Time{},
		adoptionHeldSince:           map[string]time.Time{},
		restoreBlankFallback:        map[string]bool{},
		growSteps:                   map[string]growStep{},
		resizeRetries:               map[string]resizeRetry{},
		metadataSlots:               map[string]int32{},
		luksHeaders:                 map[string]luksHeader{},
		luksUnfitted:                map[string]struct{}{},
		restoreClonedHere:           map[string]bool{},
		lastRecoveryPromoteAt:       map[string]time.Time{},
		firstLateAddStallAt:         map[string]time.Time{},
		restoreSnapshotMissingTries: map[string]int{},
		demotes:                     newDemoteRetry(),
		adjustFailed:                map[string]bool{},
		firstUnresolvedPoolAt:       map[string]time.Time{},
		failedDRBDApply:             map[string]bool{},
	}
}

// RegisterProvider adds (or replaces) a `storage.Provider` in the
// reconciler's pool registry under the given pool name. Phase 10.5:
// gives `ApplyStoragePools` a way to wire dynamic pools without
// restarting the satellite. Idempotent — re-registering the same
// pool overwrites the old Provider, which is what
// piraeus-operator-style "edit pool config" workflows expect.
//
// `nil` provider deregisters the pool (used for `DISKLESS` apply
// frames the controller pushes for completeness).
func (r *Reconciler) RegisterProvider(pool string, provider storage.Provider) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.cfg.Providers == nil {
		r.cfg.Providers = map[string]storage.Provider{}
	}

	if provider == nil {
		delete(r.cfg.Providers, pool)

		return
	}

	r.cfg.Providers[pool] = provider
}

// SetCrossNodeFetcher injects the cross-node fetcher post-construction.
// Called by the agent after the controller-runtime manager is built —
// the fetcher needs the manager's cached client to look up Snapshot +
// Node CRDs which doesn't exist at NewReconciler time. Safe to call
// before the first Apply: applyOne reads cfg.CrossNodeFetcher inside
// a single struct-field load, no extra synchronisation needed under
// "set once, then read many" semantics.
func (r *Reconciler) SetCrossNodeFetcher(f CrossNodeFetcher) {
	r.cfg.CrossNodeFetcher = f
}

// SetLUKSKeys injects the LUKS key provider post-construction, like
// SetCrossNodeFetcher. Safe to call before the first Apply.
func (r *Reconciler) SetLUKSKeys(k LUKSKeys) {
	r.cfg.LUKSKeys = k
}

// SetMetadataCreatedStamper injects the MetadataCreated stamper
// post-construction. Mirrors `SetCrossNodeFetcher`: the stamper
// needs the controller-runtime manager's cached client which doesn't
// exist at NewReconciler time. Safe to call before the first Apply.
// Phase 11.3 Stage 1.
func (r *Reconciler) SetMetadataCreatedStamper(s MetadataCreatedStamper) {
	r.cfg.MetadataCreatedStamper = s
}

// SetFilesystemFormattedStamper injects the FilesystemFormatted
// stamper post-construction. Mirrors `SetMetadataCreatedStamper`:
// the stamper needs the controller-runtime manager's cached client
// which doesn't exist at NewReconciler time. Safe to call before
// the first Apply. Phase 11.3 Stage 2.
func (r *Reconciler) SetFilesystemFormattedStamper(s FilesystemFormattedStamper) {
	r.cfg.FilesystemFormattedStamper = s
}

// SetSkipDiskClearer injects the SkipDisk clearer post-construction.
// Mirrors `SetMetadataCreatedStamper`: the clearer needs the
// controller-runtime manager's cached client which doesn't exist at
// NewReconciler time. Safe to call before the first Apply. Bug 278.
func (r *Reconciler) SetSkipDiskClearer(c SkipDiskClearer) {
	r.cfg.SkipDiskClearer = c
}

// StateDir returns the on-disk directory the reconciler uses for
// per-resource `.res` files and state markers. The OrphanSweeperRunnable
// consults it (Bug 299) to distinguish kernel-resident DRBD slots
// blockstor itself provisioned (`<StateDir>/<rsc>.res` present —
// `handleDelete` removes it only after a clean tear-down) from foreign
// slots written by a co-resident DRBD manager (e.g. an upstream
// piraeus / linstor-satellite running side-by-side on the same node).
// Without this distinction the sweeper used to issue `drbdsetup down`
// on every kernel slot that lacked a matching blockstor Resource CRD,
// which on a piraeus-coexistence stand reliably tore down LINSTOR's
// own resources between create and first-attach and surfaced as
// "Failed to adjust DRBD resource …" / "Cannot resize volume, because
// we have a non-UpToDate DRBD device" upstream.
//
// Empty string leaves the sweeper with no ownership record, so it
// tears nothing down; production always passes the real on-disk path
// from cmd/satellite.
func (r *Reconciler) StateDir() string {
	if r == nil {
		return ""
	}

	return r.cfg.StateDir
}

// Apply walks res and brings local storage in line with each item.
// Each input gets a ResourceApplyResult — partial success is the norm
// (one missing pool shouldn't sink the rest of a batch).
//
// The signature returns an error too, but reserves it for context
// cancellation — per-resource failures land in the Result entries.
func (r *Reconciler) Apply(ctx context.Context, res []*intent.DesiredResource) ([]*intent.ResourceApplyResult, error) {
	results := make([]*intent.ResourceApplyResult, 0, len(res))

	for _, dr := range res {
		err := ctx.Err()
		if err != nil {
			return results, errors.Wrap(err, "apply: context cancelled")
		}

		// A peer about to be configured may give this replica data it
		// then holds only in part, so its solo-birth record goes before
		// anything else the apply does: a later step that fails must not
		// leave the record standing for a replica no longer alone.
		err = r.forgetSoloBirthUnlessAlone(dr)
		if err != nil {
			results = append(results, &intent.ResourceApplyResult{
				Name:     dr.GetName(),
				NodeName: dr.GetNodeName(),
				Message:  err.Error(),
			})

			continue
		}

		res := r.applyOne(ctx, dr)
		res.MetadataPeerSlots = r.superblockPeerSlots(ctx, dr, res)
		results = append(results, res)
	}

	return results, nil
}

// CreateSnapshot dispatches to the storage provider that backs the
// resource (looked up via the resource→pool map populated by Apply).
// Returns ok=false in the response when the resource is unknown — the
// satellite never auto-creates snapshots of state it doesn't own.
//
// Terminal classification policy:
//   - providerForResource fails ⇒ Terminal=true. "Unknown resource"
//     means the parent volume never got materialised on this node;
//     a future Apply pass MIGHT change that, but the SnapshotReconciler
//     can still treat the snapshot as failed and rely on the operator
//     to delete + recreate once the parent lands. (Retrying forever on
//     an indefinitely-missing parent leaks Reconcile pressure.)
//   - provider.CreateSnapshot returns ErrTerminal (or wraps ErrNotFound)
//     ⇒ Terminal=true. Same logic.
//   - any other error ⇒ Terminal=false. Transient lvm/zfs noise.
func (r *Reconciler) CreateSnapshot(ctx context.Context, req *intent.CreateSnapshotRequest) (*intent.CreateSnapshotResponse, error) {
	pool, provider, err := r.poolForResource(req.GetResourceName())
	if err != nil {
		//nolint:nilerr // per-resource errors land in Ok=false; gRPC error reserved for transport faults
		return &intent.CreateSnapshotResponse{Ok: false, Terminal: true, Message: err.Error()}, nil
	}

	err = provider.CreateSnapshot(ctx, storage.Snapshot{
		ResourceName: req.GetResourceName(),
		SnapshotName: req.GetSnapshotName(),
	})
	if err != nil {
		terminal := errors.Is(err, storage.ErrTerminal) || errors.Is(err, storage.ErrNotFound)

		return &intent.CreateSnapshotResponse{Ok: false, Terminal: terminal, Message: err.Error()}, nil
	}

	return &intent.CreateSnapshotResponse{
		Ok: true,
		// Upstream LINSTOR's OpenAPI declares
		// `create_timestamp` as **milliseconds** since unix
		// epoch in UTC (pkg/api/openapi/types.gen.go), and the
		// python CLI's `linstor s l` "CreatedOn" column divides
		// by 1000 before formatting. UnixMilli matches; Unix
		// (seconds) would render the stamp as 1970-01-21.
		CreateTimestampUnix: time.Now().UnixMilli(),
		StoragePool:         pool,
	}, nil
}

// SnapshotPools lists, sorted, the registered pools that hold the named
// snapshot of rdName. Pools whose provider cannot tell are left out, and
// so is one whose probe fails: a pool listed here holds the copy.
func (r *Reconciler) SnapshotPools(ctx context.Context, rdName, snapName string) []string {
	r.mu.Lock()
	providers := maps.Clone(r.cfg.Providers)
	r.mu.Unlock()

	pools := slices.Sorted(maps.Keys(providers))
	holding := make([]string, 0, 1)

	for _, pool := range pools {
		prober, ok := providers[pool].(storage.SnapshotProber)
		if !ok {
			continue
		}

		has, err := prober.HasSnapshot(ctx, storage.Snapshot{ResourceName: rdName, SnapshotName: snapName})
		if err == nil && has {
			holding = append(holding, pool)
		}
	}

	return holding
}

// DeleteSnapshot mirrors CreateSnapshot. Idempotency lives at the
// provider layer (lvremove on missing LV is non-fatal there).
//
// The snapshot outlives its replica: deleting the replica keeps the
// snapshots on disk, and the satellite then no longer knows which pool the
// resource used. The request's pools are searched instead, and every one of
// them must be registered, so a satellite that has not reconciled its pools
// yet keeps the Snapshot's finalizer rather than reporting nothing to delete.
func (r *Reconciler) DeleteSnapshot(ctx context.Context, req *intent.DeleteSnapshotRequest) (*intent.DeleteSnapshotResponse, error) {
	providers, err := r.snapshotProviders(req)
	if err != nil {
		//nolint:nilerr // per-resource errors land in Ok=false; gRPC error reserved for transport faults
		return &intent.DeleteSnapshotResponse{Ok: false, Message: err.Error()}, nil
	}

	for _, provider := range providers {
		err = provider.DeleteSnapshot(ctx, storage.Snapshot{
			ResourceName:  req.GetResourceName(),
			SnapshotName:  req.GetSnapshotName(),
			DeletedSuffix: req.GetDeletedSuffix(),
		})
		if err != nil {
			//nolint:nilerr // per-resource errors land in Ok=false; gRPC error reserved for transport faults
			return &intent.DeleteSnapshotResponse{Ok: false, Message: err.Error()}, nil
		}
	}

	return &intent.DeleteSnapshotResponse{Ok: true}, nil
}

// SuspendResource freezes the local DRBD layer's I/O for `resName`
// via `drbdsetup suspend-io`. Phase 1 of the Bug-351 snapshot
// orchestration: every diskful peer suspend-io's the resource
// before any of them runs the local provider.CreateSnapshot, so
// the LV/zvol bytes the kernel captures reflect the same
// point-in-time DRBD-block-stream cursor on every node.
//
// nil Adm (DRBD half disabled — unit tests of the storage path
// without drbdadm wired) returns nil without erroring: the
// orchestration only matters for replicated resources, and a
// non-DRBD provider's `provider.CreateSnapshot` is already
// point-in-time on its own.
func (r *Reconciler) SuspendResource(ctx context.Context, resName string) error {
	if r.cfg.Adm == nil {
		return nil
	}

	err := r.cfg.Adm.SuspendIO(ctx, resName)
	if err != nil {
		return errors.Wrapf(err, "suspend-io %s", resName)
	}

	return nil
}

// ResumeResource is the counterpart to SuspendResource. MUST be
// called on every node SuspendResource fired on, even on the
// abort path — a partially-suspended cluster with no follow-up
// resume leaves application I/O hung forever. The controller-side
// orchestration unconditionally flips Spec.SuspendIO=false on
// terminal states (Phase 3 success / any per-node Failed) so this
// fires on every targeted satellite.
//
// nil Adm short-circuits to nil for the same reason
// SuspendResource does.
func (r *Reconciler) ResumeResource(ctx context.Context, resName string) error {
	if r.cfg.Adm == nil {
		return nil
	}

	err := r.cfg.Adm.ResumeIO(ctx, resName)
	if err != nil {
		return errors.Wrapf(err, "resume-io %s", resName)
	}

	return nil
}

// DRBDEnabled reports whether this satellite drives a DRBD layer at
// all. Without one nothing is ever suspended, so a snapshot window has
// nothing to guard.
func (r *Reconciler) DRBDEnabled() bool {
	return r != nil && r.cfg.Adm != nil
}

// ResourceSuspendState reads the kernel's suspend state for resName.
// An unloaded resource, or a satellite without DRBD, reports
// Loaded=false.
func (r *Reconciler) ResourceSuspendState(ctx context.Context, resName string) (drbd.SuspendState, error) {
	if r.cfg.Adm == nil {
		return drbd.SuspendState{}, nil
	}

	state, err := r.cfg.Adm.SuspendState(ctx, resName)
	if err != nil {
		return drbd.SuspendState{}, errors.Wrapf(err, "suspend state %s", resName)
	}

	return state, nil
}

// ReplicaNotCurrent says why the kernel cannot vouch for this node's
// replica of resName holding the same data as the replicas on nodes, or
// "" when it can. See drbd.KernelResource.NotCurrent. A satellite without
// DRBD has no peers to be behind.
//
// suspended is nil before the resource's I/O is suspended, and the nodes
// that suspended it afterwards. From then on the kernel must have the
// resource, which before is left for the suspend to fail on, and no other
// node may be Primary: its writes would reach the replicas while each of
// them is copied at a moment of its own.
func (r *Reconciler) ReplicaNotCurrent(
	ctx context.Context, resName string, nodes, suspended []string,
) (string, error) {
	if r.cfg.Adm == nil {
		return "", nil
	}

	resources, err := r.cfg.Adm.KernelResourceStatus(ctx, resName)
	if err != nil {
		return "", errors.Wrapf(err, "replica state %s", resName)
	}

	if len(resources) == 0 {
		if suspended != nil {
			return "the kernel does not have the resource", nil
		}

		return "", nil
	}

	res := &resources[0]
	peers := slices.DeleteFunc(slices.Clone(nodes), func(n string) bool { return naming.Same(n, r.cfg.NodeName) })

	if suspended != nil {
		for _, writer := range res.Writers() {
			if !slices.ContainsFunc(suspended, func(n string) bool { return naming.Same(n, writer) }) {
				return "node '" + writer + "' is Primary and did not suspend I/O", nil
			}
		}
	}

	reason := res.NotCurrent(peers)
	away := res.Away()

	if reason != "" || len(away) == 0 {
		return reason, nil
	}

	// Only nodes the caller did not ask about are away here.
	data, err := r.cfg.Adm.DataPeersWithoutQuorum(ctx, resName)
	if err != nil {
		return "", errors.Wrapf(err, "quorum of %s", resName)
	}

	for _, node := range away {
		if slices.Contains(data, node) {
			return "node '" + node + "' is away and quorum is off", nil
		}
	}

	return "", nil
}

// SuspendStates reads the kernel's suspend state for every resource in
// one call. A satellite without DRBD reports none.
func (r *Reconciler) SuspendStates(ctx context.Context) (map[string]drbd.SuspendState, error) {
	if r.cfg.Adm == nil {
		return map[string]drbd.SuspendState{}, nil
	}

	states, err := r.cfg.Adm.SuspendStates(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "suspend states")
	}

	return states, nil
}

// ResumeMinors resumes I/O by kernel minor, for a resource whose .res
// may be gone. Every minor is tried; the first error is returned.
func (r *Reconciler) ResumeMinors(ctx context.Context, minors []int32) error {
	if r.cfg.Adm == nil {
		return nil
	}

	var first error

	for _, minor := range minors {
		err := r.cfg.Adm.ResumeIOMinor(ctx, minor)
		if err != nil && first == nil {
			first = err
		}
	}

	return first
}

// FlushBeforeSuspend writes back what sits above the device a snapshot
// is about to freeze, so the snapshot holds the data a writer has
// already handed to the kernel and not only what reached the disk.
//
// It runs before suspend-io and never after it. Once a DRBD device is
// suspended, any writeback that targets it waits for the resume, so a
// flush issued inside the window waits on the window itself; a global
// sync(2) does exactly that on the node where the device is Primary and
// mounted. LINSTOR flushes nothing at all around a snapshot: the
// satellite suspends the root layer and lets the storage layer take the
// snapshot (SuspendManager.manageSuspendIo, DeviceHandlerImpl
// processResources), which leaves the snapshot crash-consistent. The
// per-device flush here adds the page cache of a filesystem mounted on
// the device, and only when the Primary is one of the snapshot's nodes:
// those are the diskful nodes, as in LINSTOR, so a diskless Primary
// gets no flush and its snapshot stays crash-consistent.
//
// With DRBD the flush targets /dev/drbd<minor> and only on the Primary:
// BLKFLSBUF on a device that carries a mounted filesystem syncs that
// filesystem, and a Secondary has no writer above it. Without DRBD the
// storage device is the top of the stack and is flushed instead.
// BLKFLSBUF also invalidates the device's clean page cache, so a busy
// Primary rereads what it had cached; that costs time, not data.
// Failures are logged and ignored: the snapshot is then crash-consistent,
// which is what LINSTOR gives in every case.
func (r *Reconciler) FlushBeforeSuspend(ctx context.Context, resName string, state drbd.SuspendState, volumeNumbers []int32) {
	if r == nil || r.cfg.Exec == nil {
		return
	}

	if r.cfg.Adm == nil {
		r.FlushStorageDevices(ctx, resName, volumeNumbers)

		return
	}

	if !state.Loaded || state.Role != drbdRolePrimary {
		return
	}

	for _, volNum := range volumeNumbers {
		minor, ok := state.Minors[volNum]
		if !ok {
			continue
		}

		device := "/dev/drbd" + strconv.Itoa(int(minor))

		_, err := r.cfg.Exec.Run(ctx, "blockdev", "--flushbufs", device)
		if err != nil {
			log.FromContext(ctx).Info("flush before suspend failed; the snapshot is crash-consistent",
				"resource", resName, "volume", volNum, "device", device, "error", err.Error())

			continue
		}

		log.FromContext(ctx).V(1).Info("flushed before suspend",
			"resource", resName, "volume", volNum, "device", device)
	}
}

// FlushStorageDevices flushes the storage device of each volume, for a
// resource no DRBD layer sits above, whether or not this satellite runs
// DRBD for other resources.
func (r *Reconciler) FlushStorageDevices(ctx context.Context, resName string, volumeNumbers []int32) {
	if r == nil || r.cfg.Exec == nil {
		return
	}

	provider, err := r.providerForResource(resName)
	if err != nil {
		return
	}

	r.mu.Lock()
	pool := r.resourceToPool[resName]
	r.mu.Unlock()

	for _, volNum := range volumeNumbers {
		status, statusErr := provider.VolumeStatus(ctx, storage.Volume{
			PoolName:     pool,
			ResourceName: resName,
			VolumeNumber: volNum,
		})
		if statusErr != nil || status.DevicePath == "" {
			continue
		}

		_, runErr := r.cfg.Exec.Run(ctx, "blockdev", "--flushbufs", status.DevicePath)
		if runErr != nil {
			log.FromContext(ctx).Info("flush before snapshot failed; the snapshot is crash-consistent",
				"resource", resName, "volume", volNum, "device", status.DevicePath, "error", runErr.Error())
		}
	}
}

// drbdRolePrimary is the role token `drbdsetup status` reports for
// the node that has the device open for writing.
const drbdRolePrimary = "Primary"

// DeleteResource tears down a resource: drbdadm down (best-effort —
// the kernel handles a missing one fine), DeleteVolume on every
// requested volume_number through the named Provider, then remove
// the .res file. Idempotent on a missing resource. Per-step errors
// land in the response body so the controller can surface granular
// status without aborting the rest of the cleanup.
func (r *Reconciler) DeleteResource(ctx context.Context, req *intent.DeleteResourceRequest) (*intent.DeleteResourceResponse, error) {
	defer r.inflight.enter(req.GetName())()

	return r.deleteResource(ctx, req)
}

// deleteResource is DeleteResource while the resource is marked busy.
//
//nolint:unparam // DeleteResource's signature, error reserved for transport faults
func (r *Reconciler) deleteResource(ctx context.Context, req *intent.DeleteResourceRequest) (*intent.DeleteResourceResponse, error) {
	var downMsg string

	if r.cfg.Adm != nil {
		// Bug 358 Step 3: force-resume I/O before `drbdadm down`. A
		// snapshot whose suspend-io was never matched by a resume-io
		// (force-deleted Snapshot CRD, controller crash between Phase 1
		// and Phase 3) leaves the device `suspended:user` with wedged
		// D-state writers pinning it open. `drbdadm down` then fails
		// "Device is held open" and the kernel slot leaks past CRD
		// deletion (issue 288 minor-leak). resume-io is idempotent —
		// the kernel folds it into a no-op on a non-suspended device —
		// so this is safe to fire unconditionally. Best-effort: a
		// "not configured" failure (resource unknown to the kernel)
		// is the no-op case and must not abort teardown.
		_ = r.cfg.Adm.ResumeIO(ctx, req.GetName())

		// Try `drbdadm down` first — it's the canonical teardown
		// path and exercises drbd-utils' full graceful sequence
		// (Secondary → Detach → Disconnect → Down).
		err := r.cfg.Adm.Down(ctx, req.GetName())
		if err != nil {
			// drbdadm fails with "not defined in your config (for
			// this host)" / "no resources defined!" whenever the
			// .res file in /etc/drbd.d is missing — which is the
			// state we land in when DeleteResource ran once already
			// (cleanup wiped the .res below) but the kernel slot
			// somehow survived. Fall back to `drbdsetup down`
			// (kernel-direct, no .res file needed) so the kernel
			// slot doesn't leak past CRD deletion (issue 288: the
			// leaked slot pins the resource's minor in the kernel,
			// blocking any subsequent RD re-using that minor with
			// "Device '<minor>' is configured!" on create-md).
			//
			// Best-effort either way: a "not configured" failure
			// on both is fine (kernel didn't know the resource).
			// Surface the original drbdadm error so operators can
			// see whether the fallback fired.
			downMsg = "drbdadm down: " + err.Error()

			setupErr := r.cfg.Adm.SetupDown(ctx, req.GetName())
			if setupErr != nil {
				downMsg += "; drbdsetup down: " + setupErr.Error()
			}
		}
	}

	// Tear down LUKS mappers BEFORE DeleteVolume — once the underlying
	// LV is gone, `cryptsetup luksClose` would either error out or hang
	// trying to flush the now-missing block device. Best-effort: a
	// missing mapper (delete-after-restart, never opened) is fine.
	if r.cfg.Cryptsetup != nil {
		for _, n := range req.GetVolumeNumbers() {
			r.closeLUKSMappers(ctx, req.GetName(), n)
		}
	}

	err := r.deleteVolumes(ctx, req)
	if err != nil {
		//nolint:nilerr // surfaced as ok=false; gRPC error reserved for transport faults
		return &intent.DeleteResourceResponse{Ok: false, Message: err.Error()}, nil
	}

	err = r.removeResourceState(req.GetName())
	if err != nil {
		//nolint:nilerr // surfaced as ok=false; gRPC error reserved for transport faults
		return &intent.DeleteResourceResponse{Ok: false, Message: err.Error()}, nil
	}

	err = r.forgetResource(req.GetName(), req.GetVolumeNumbers())
	if err != nil {
		//nolint:nilerr // surfaced as ok=false; error reserved for transport faults
		return &intent.DeleteResourceResponse{Ok: false, Message: err.Error()}, nil
	}

	r.clearUnresolvedPool(req.GetName())

	return &intent.DeleteResourceResponse{Ok: true, Message: downMsg}, nil
}

// snapshotProviders is every diskful pool the request names, which is every
// one this node has, plus the resource's own pool when the satellite knows
// it. The resource's current pool is not enough: a replica that moved to
// another pool on this node left the snapshot, under the zvol its delete
// renamed, in the pool it moved from. A pool that is named but not
// registered yet (the satellite just started) may hold the snapshot, so the
// delete waits for it. A node without any diskful pool has nowhere to hold a
// copy.
func (r *Reconciler) snapshotProviders(req *intent.DeleteSnapshotRequest) ([]storage.Provider, error) {
	pools := slices.Clone(req.GetStoragePools())

	own, known := r.poolOf(req.GetResourceName())

	if known && !slices.Contains(pools, own) {
		if _, ok := r.provider(own); ok {
			pools = append(pools, own)
		}
	}

	providers := make([]storage.Provider, 0, len(pools))

	for _, pool := range pools {
		provider, ok := r.provider(pool)
		if !ok {
			return nil, errors.Errorf("storage pool %q is not registered on this satellite; snapshot %s of %s is not deleted yet",
				pool, req.GetSnapshotName(), req.GetResourceName())
		}

		providers = append(providers, provider)
	}

	return providers, nil
}

// deleteVolumes deletes every requested volume through the replica's pool.
// A diskful replica's pool that is not registered yet (the satellite just
// started and its StoragePool has not been reconciled) or no longer (the pool
// was removed) cannot delete anything. Reporting success then would release
// the finalizer over storage that is still on disk, so the delete stays
// pending until the pool is back.
func (r *Reconciler) deleteVolumes(ctx context.Context, req *intent.DeleteResourceRequest) error {
	// Clear restore proof before storage deletion, including when the pool
	// is empty or not registered yet. A marker left behind after a volume
	// is gone would be a false clone proof for the next restore under the
	// same name.
	for _, n := range req.GetVolumeNumbers() {
		err := r.forgetRestoreRecord(req.GetName(), n)
		if err != nil {
			return errors.Wrapf(err, "forget restore record %s/%d", req.GetName(), n)
		}
	}

	pool := req.GetStoragePool()
	if pool == "" {
		return nil
	}

	provider, ok := r.provider(pool)
	if !ok {
		return errors.Errorf("storage pool %q is not registered on this satellite; its volumes are not deleted yet", pool)
	}

	for _, n := range req.GetVolumeNumbers() {
		vol := storage.Volume{ResourceName: req.GetName(), VolumeNumber: n}

		var err error

		if suffixed, ok := provider.(storage.SuffixedDeleter); ok {
			err = suffixed.DeleteVolumeWithSuffix(ctx, vol, req.GetDeletedSuffix())
		} else {
			err = provider.DeleteVolume(ctx, vol)
		}

		if err != nil {
			return errors.Wrapf(err, "delete volume %s/%d", req.GetName(), n)
		}
	}

	return nil
}

// noteDroppedOptions records why the last .res rendered for a resource
// left options out, for the apply result to carry to the replica's
// Warning event.
func (r *Reconciler) noteDroppedOptions(resourceName string, dropped []string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.droppedOptions == nil {
		r.droppedOptions = map[string][]string{}
	}

	r.droppedOptions[resourceName] = dropped
}

// takeDroppedOptions returns and forgets what noteDroppedOptions recorded
// for a resource during this apply.
func (r *Reconciler) takeDroppedOptions(resourceName string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	dropped := r.droppedOptions[resourceName]
	delete(r.droppedOptions, resourceName)

	return dropped
}

// removeResourceState drops what this satellite keeps about a deleted
// resource beside its kernel slot and volumes: the failed-adjust record
// and, with a StateDir, the per-resource state files and GI history.
func (r *Reconciler) removeResourceState(name string) error {
	r.forgetAdjustFailed(name)

	if r.cfg.StateDir == "" {
		return nil
	}

	// Drop the per-resource state files together. Leaving
	// `.md-created` behind would make a re-created RD with the
	// same name see firstActivation=false on its first apply,
	// skip create-md, and fail drbdadm adjust with
	// "No valid meta data found". `.owned` (Bug 432) is the
	// sweeper's ownership marker — must be removed AFTER the
	// kernel slot is gone so a concurrent sweeper tick sees a
	// clean post-state (kernel + marker both absent). A
	// candidate .res a crash left between write and rename goes
	// too: nothing reads it, but nothing else would remove it.
	for _, suffix := range []string{
		".res", ResFileCandidateSuffix, ".md-created", ".mkfs.done", ".owned", bornSoloSuffix, adjustFailedSuffix,
		demotePendingSuffix, ReconnectPendingSuffix,
	} {
		err := os.Remove(filepath.Join(r.cfg.StateDir, name+suffix))
		if err != nil && !os.IsNotExist(err) {
			return errors.WithStack(err)
		}
	}

	return r.forgetGIHistory(name)
}

// forgetPool drops the resource from the resource→pool map so a
// future Apply with a different pool starts clean.
func (r *Reconciler) forgetPool(resourceName string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	delete(r.resourceToPool, resourceName)
}

// failApply records err as the outcome of res, and whether it only
// waits for the controller's stamp (WaitsForController).
func failApply(res *intent.ResourceApplyResult, err error) {
	res.Ok = false
	res.Message = err.Error()
	res.WaitingForController = WaitsForController(err)
}

// applyOne reconciles a single DesiredResource. Diskless replicas skip
// the storage path (they're memory-backed by the DRBD stack); everything
// else routes one CreateVolume per DesiredVolume. When the DRBD half is
// enabled (cfg.Adm != nil), also renders the `.res` file and runs
// drbdadm create-md / adjust.
func (r *Reconciler) applyOne(ctx context.Context, dr *intent.DesiredResource) *intent.ResourceApplyResult {
	defer r.inflight.enter(dr.GetName())()

	return r.applyResource(ctx, dr)
}

// applyResource is applyOne while the resource is marked busy.
func (r *Reconciler) applyResource(ctx context.Context, dr *intent.DesiredResource) *intent.ResourceApplyResult {
	res := &intent.ResourceApplyResult{
		Name:     dr.GetName(),
		NodeName: dr.GetNodeName(),
		Ok:       true,
	}

	// Whatever path the apply ends on, the options a .res rendered on
	// the way left out go back with the result.
	defer func() { res.DroppedOptions = r.takeDroppedOptions(dr.GetName()) }()

	ctx = withApplyResult(ctx, res)

	diskless := isDiskless(dr.GetFlags())

	r.keepGIHistoryOf(dr.GetName(), desiredVolumeNumbers(dr))

	if isInactive(dr.GetFlags()) {
		r.applyInactive(ctx, dr, res)

		return res
	}

	devices, resized, cloned, err := r.applyStorageIfDiskful(ctx, dr, diskless)
	if err != nil {
		failApply(res, err)

		return res
	}

	devices, luksGrew, err := r.maybeLUKS(ctx, dr, diskless, devices, resized)
	if err != nil {
		failApply(res, err)

		return res
	}

	// LUKS layer may have driven a convergent resize even when the
	// storage layer did not (Bug LUKS-RESIZE-CONVERGE crash-recovery
	// path: prior reconcile widened the LV but the satellite restart
	// happened before cryptsetup-resize fired, so this reconcile sees
	// storage already at spec — resized=false — but the mapper is
	// still small). Fold the LUKS signal into the resize bool so the
	// downstream `drbdadm resize` fires.
	resized = resized || luksGrew

	// Skip DRBD when the layer_stack explicitly omits it. Empty
	// layer_stack defaults to ["DRBD","STORAGE"] so legacy clients
	// (and pre-Phase-9 dispatchers) keep getting full DRBD treatment.
	withDRBD := r.cfg.Adm != nil && needsDRBD(dr.GetLayerStack())
	if withDRBD {
		err := r.applyDRBD(ctx, dr, diskless, devices, resized, cloned)
		r.recordDRBDApply(dr.GetName(), err)

		if err != nil {
			failApply(res, err)

			return res
		}
	} else {
		// Storage-only resources (layerList=storage, the linstor-csi
		// "local" SC shape) bypass applyDRBD entirely, which means the
		// DRBD-side runAutoPromote → runAutoMkfs chain never runs and
		// `FileSystem/Type` set by linstor-csi on the RD would be
		// silently ignored. linstor-csi v1.10.1's NodePublishVolume
		// does `fsck` + plain `mount(2)` on the device (no
		// FormatAndMount fallback), so without satellite-side mkfs the
		// kubelet's fsck rejects the unformatted volume with exit 8.
		// Match the DRBD-stack contract by running the same auto-mkfs
		// path against the raw device map from applyStorage.
		err := r.runStorageOnlyMkfs(ctx, dr, diskless, devices)
		if err != nil {
			failApply(res, err)

			return res
		}
	}

	res.Volumes, res.GrowPending = r.buildVolumeResults(ctx, dr, devices, diskless, withDRBD)

	return res
}

// superblockPeerSlots reads the peer-slot count of the replica's
// superblock when the dispatcher asks for it, once per diskful replica.
// A grow sizes the metadata for it, so the device stays at the
// definition. For a replica created before counts were recorded it is
// the only way to tell whether blockstor created its metadata with 15 or
// LINSTOR with its definition's count, 7 by default, before it was
// adopted; the controller records what it reads.
//
// The volumes of a replica are created with one count. When they hold
// different ones, nothing is reported: one count would undersize the
// grow of a volume with more slots, and the grow keeps sizing for at
// least 15. Zero also when any volume cannot be read, to be asked again
// on a later pass, after a pass that failed, and on one that grows a
// volume: dump-md is kept off a device in the middle of a resize
// (BUG-048).
func (r *Reconciler) superblockPeerSlots(ctx context.Context, dr *intent.DesiredResource, res *intent.ResourceApplyResult) int32 {
	if !r.readsSuperblockPeerSlots(dr, res) {
		return 0
	}

	var read int32

	for _, vol := range dr.GetVolumes() {
		if vol.GetAppliedSizeKib() > 0 && vol.GetSizeKib() > vol.GetAppliedSizeKib() {
			return 0
		}

		slots, ok := r.superblockSlotsOf(ctx, dr, vol)
		if !ok {
			return 0
		}

		if read != 0 && slots != read {
			log.FromContext(ctx).Info("the volumes' superblocks hold different peer-slot counts; not reported",
				"resource", dr.GetName(), "counts", []int32{read, slots})

			return 0
		}

		read = slots
	}

	return read
}

// superblockSlotsOf is the peer-slot count of vol's superblock: the one
// this process created it with or read before, else read now with
// dump-md and kept. A new replica's metadata is created here, so its
// count is known without reading the disk again.
func (r *Reconciler) superblockSlotsOf(ctx context.Context, dr *intent.DesiredResource, vol *intent.DesiredVolume) (int32, bool) {
	if slots, ok := r.knownMetadataSlots(dr.GetName(), vol.GetVolumeNumber()); ok {
		return slots, true
	}

	target := fmt.Sprintf("%s/%d", dr.GetName(), vol.GetVolumeNumber())

	found, err := r.cfg.Adm.MetadataGeometry(ctx, target)
	if err != nil {
		log.FromContext(ctx).V(1).Info("cannot read the peer slots of the superblock yet", "volume", target, "error", err.Error())

		return 0, false
	}

	slots, ok := drbd.PeerSlotCount(found.MaxPeers)
	if !ok {
		return 0, false
	}

	r.noteMetadataSlots(target, found.MaxPeers)

	return slots, true
}

// noteMetadataSlots records the peer-slot count of the superblock of
// target, "<resource>/<volNumber>", that this process created or read.
func (r *Reconciler) noteMetadataSlots(target string, maxPeers int) {
	slots, ok := drbd.PeerSlotCount(maxPeers)
	if !ok {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.metadataSlots[target] = slots
}

// knownMetadataSlots is the count noteMetadataSlots recorded for a
// volume, if any.
func (r *Reconciler) knownMetadataSlots(rdName string, vn int32) (int32, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	slots, ok := r.metadataSlots[growKey(rdName, vn)]

	return slots, ok
}

// readsSuperblockPeerSlots reports whether the pass that produced res
// reads the superblock's peer slots: asked to, on a diskful DRBD replica
// whose pass succeeded and grows nothing.
func (r *Reconciler) readsSuperblockPeerSlots(dr *intent.DesiredResource, res *intent.ResourceApplyResult) bool {
	return dr.GetReadMetadataPeerSlots() && r.cfg.Adm != nil && needsDRBD(dr.GetLayerStack()) &&
		!isDiskless(dr.GetFlags()) && res.GetOk() && !res.GetGrowPending()
}

// maybeLUKS conditionally layers cryptsetup over the raw storage
// devices when the layer stack names "LUKS". Returns the (possibly
// rewritten) volume → device map and a bool reporting whether the
// LUKS layer just grew the dm-crypt mapper (so the caller can
// chain a downstream `drbdadm resize` even when the storage layer
// didn't change this reconcile — see Bug LUKS-RESIZE-CONVERGE).
// Skips entirely for diskless replicas — they never open the
// underlying disk.
func (r *Reconciler) maybeLUKS(ctx context.Context, dr *intent.DesiredResource, diskless bool, devices map[int32]string, resized bool) (map[int32]string, bool, error) {
	if diskless || !needsLUKS(dr.GetLayerStack()) {
		return devices, false, nil
	}

	return r.applyLUKS(ctx, dr, devices, resized)
}

// needsLUKS reports whether the satellite should layer cryptsetup
// over the storage device for this resource. Empty stack defaults to
// the no-LUKS legacy behaviour; LUKS only runs when explicitly named.
func needsLUKS(stack []string) bool {
	for _, s := range stack {
		if strings.EqualFold(s, "LUKS") {
			return true
		}
	}

	return false
}

// applyLUKS formats (first activation only) and opens every volume's
// raw device under /dev/mapper/<rd>-<volnum>, returning the new
// volNumber→DevicePath map for downstream layers (DRBD or direct
// consumer) and a bool reporting whether the dm-crypt mapper just
// grew during this reconcile (so the caller can chain a downstream
// `drbdadm resize` even when the storage layer didn't change).
//
// Resize trigger: cryptsetup resize fires when EITHER the storage
// layer just grew this reconcile (resized=true from applyStorage)
// OR the dm-crypt mapper was opened on a previous reconcile pass
// AND the underlying device has grown since (Bug LUKS-RESIZE-
// CONVERGE). The second trigger is the convergence path: if a prior
// reconcile widened the LV but the satellite crashed / lost its
// scheduler tick before reaching the cryptsetup-resize step, the
// `vol.SizeKib > status.UsableKib` predicate goes false on the next
// pass — applyStorage finds nothing to grow — and `resized` stays
// false. Without the convergence path the LUKS mapper would stay
// pinned at the old size forever, starving every consumer above it.
//
// To avoid an unconditional cryptsetup-resize shell-out on every
// steady-state reconcile (would spawn ~3 children per reconcile per
// volume), we only run resize when Open returned ErrAlreadyOpen
// (mapper carried over from a previous Apply) AND blockdev reports
// the underlying device is larger than the mapper. A fresh Open
// (Format-then-Open path) always lines up with the underlying size
// out of cryptsetup luksFormat's geometry so the probe is skipped.
//
// A third trigger grows an open mapper too small for the device the
// replicas report while the kernel holds the volume Diskless, whatever
// it lags its backing by; that grow lets the disk attach and is not
// reported as one (luksMapperTooSmallForDevice).
//
// Each volume's password is its own, stored wrapped on the replica (see
// luksPassword); a device is formatted only after its password is stored.
// A mapper that is already open and has nothing to grow is left alone
// without reading its password (luksMapperSettled).
func (r *Reconciler) applyLUKS(ctx context.Context, dr *intent.DesiredResource, devices map[int32]string, resized bool) (map[int32]string, bool, error) {
	if r.cfg.Cryptsetup == nil {
		return nil, false, errors.New("LUKS in layer stack but no cryptsetup wrapper configured")
	}

	if r.cfg.LUKSKeys == nil {
		return nil, false, errors.New("LUKS in layer stack but no LUKS key provider configured")
	}

	volumes := make(map[int32]*intent.DesiredVolume, len(dr.GetVolumes()))
	for _, vol := range dr.GetVolumes() {
		volumes[vol.GetVolumeNumber()] = vol
	}

	out := make(map[int32]string, len(devices))
	mapperGrew := false
	kernel := newDisklessProbe(r.cfg.Adm, dr.GetName())

	for vol, dev := range devices {
		dmName, active := r.luksMapperOf(ctx, dr.GetName(), vol, dev)

		settled, toAttach := r.luksMapperState(ctx, dr, volumes[vol], dmName, dev, active, resized, kernel)
		if settled {
			out[vol] = luks.DevicePath(dmName)

			continue
		}

		key, err := r.luksPassword(ctx, LUKSVolume{
			Resource: dr.GetName(), Node: dr.GetNodeName(), Volume: vol, SourceSnapshot: volumes[vol].GetSourceSnapshot(),
		}, dev)
		if err != nil {
			return nil, false, errors.Wrapf(err, "luks volume %d", vol)
		}

		if !active {
			err = r.fitBackingToLUKSHeader(ctx, dr, volumes[vol], dev)
			if err != nil {
				clear(key)

				return nil, false, errors.Wrapf(err, "luks volume %d", vol)
			}
		}

		header := func() int64 { return r.luksHeaderKib(ctx, dr, vol, dev) }

		mapperPath, grew, err := r.openLUKS(ctx, dmName, dev, key, resized || toAttach, header)

		clear(key)

		if err != nil {
			return nil, false, err
		}

		// A mapper grown only so the kernel can attach it leaves the
		// device's size alone (luksMapperTooSmallForDevice).
		mapperGrew = mapperGrew || (grew && !toAttach)
		out[vol] = mapperPath
	}

	return out, mapperGrew, nil
}

// luksMapperOf names the dm-crypt mapper vol runs on, and whether it is
// open. That is blockstor's own, unless dev is still held by the mapper
// LINSTOR opened before the cluster was adopted: that one is kept, under
// LINSTOR's name, for as long as it stays open. Opening blockstor's name
// beside it fails, since the device is in use, and closing it to reopen
// under another name would pull the disk out from under a live DRBD
// device. The switch happens when blockstor itself next takes the
// replica down and closes the mapper (closeLUKSMappers).
//
// LINSTOR's mapper is taken only when the live device-mapper table shows
// a crypt target over dev itself, so a name that merely matches is not
// enough.
func (r *Reconciler) luksMapperOf(ctx context.Context, rdName string, vol int32, dev string) (string, bool) {
	own := luksMapperName(rdName, vol)
	if r.cfg.Cryptsetup.IsActive(ctx, own) {
		return own, true
	}

	adopted := linstorLUKSMapperName(rdName, vol)
	if r.cfg.Cryptsetup.MapsDevice(ctx, adopted, dev) {
		return adopted, true
	}

	return own, false
}

// luksMapperState reports whether dmName is already open and has nothing
// to grow, so the reconcile needs no password for it, and whether it has
// to grow only so the kernel can attach it (luksMapperTooSmallForDevice).
// Only opening, formatting and resizing take the password: reading it
// costs API reads and, on a cold cache, an Argon2id unlock, and on a
// locked cluster it fails. An open mapper keeps serving whether or not
// the master key is unlocked, so its replica reconciles as usual.
func (r *Reconciler) luksMapperState(
	ctx context.Context, dr *intent.DesiredResource, vol *intent.DesiredVolume,
	dmName, dev string, active, resized bool, kernel *disklessProbe,
) (bool, bool) {
	if resized || !active {
		return false, false
	}

	devBytes, mapperBytes, ok := r.luksSizes(ctx, dev, luks.DevicePath(dmName))
	if !ok {
		return true, false
	}

	if r.luksMapperTooSmallForDevice(ctx, dr, vol, mapperBytes/bytesPerKib, kernel) {
		return false, true
	}

	lags := luksMapperBehind(devBytes, mapperBytes) &&
		luksMapperLagsHeader(devBytes, mapperBytes, r.luksHeaderKib(ctx, dr, vol.GetVolumeNumber(), dev))

	return !lags, false
}

// luksPassword returns the password dev opens with, formatting dev first
// when it has no header yet:
//
//   - stored password, header: the password, to open with; a mismatch
//     surfaces at open as luks.ErrLUKSKeyMismatch and is never
//     re-formatted;
//   - stored password, no header: format with it (Format refuses a device
//     that holds data);
//   - no password, header: a restored volume adopts the snapshot's
//     password that opens the header; anything else is
//     luks.ErrLUKSKeyMissing, neither opened nor formatted;
//   - no password, no header: on a device blkid finds empty, generate a
//     password, store it, and only then format.
func (r *Reconciler) luksPassword(ctx context.Context, vol LUKSVolume, dev string) ([]byte, error) {
	header := r.cfg.Cryptsetup.IsLUKS(ctx, dev)

	key, err := r.cfg.LUKSKeys.Stored(ctx, vol)
	if err == nil {
		if header {
			return key, nil
		}

		return key, r.formatLUKS(ctx, vol, dev, key)
	}

	if !errors.Is(err, luks.ErrNoLUKSKey) {
		return nil, err //nolint:wrapcheck // the provider names the replica and the reason
	}

	if header {
		return r.adoptSnapshotPassword(ctx, vol, dev)
	}

	err = r.cfg.Cryptsetup.EnsureEmpty(ctx, dev)
	if err != nil {
		return nil, errors.Wrapf(err, "refusing to format %s", dev)
	}

	key, err = r.cfg.LUKSKeys.Generate(ctx, vol)
	if err != nil {
		return nil, err //nolint:wrapcheck // the provider names the replica and the reason
	}

	return key, r.formatLUKS(ctx, vol, dev, key)
}

// formatLUKS writes a LUKS header on dev, which holds nothing else, and
// records it for fitBackingToLUKSHeader. Only a header this call wrote is
// recorded: dev may carry one after all, when the probe luksPassword ran
// failed for a moment, as right after a reboot, and Format then leaves
// it as it is. That device holds data behind its header, and growing its
// backing before the open would move what DRBD keeps at its end.
func (r *Reconciler) formatLUKS(ctx context.Context, vol LUKSVolume, dev string, key []byte) error {
	wrote, err := r.cfg.Cryptsetup.FormatNew(ctx, dev, key)
	if err != nil {
		clear(key)

		return errors.Wrapf(err, "luks format %s", dev)
	}

	if wrote {
		r.noteLUKSFormatted(vol.Resource, vol.Volume)
	}

	return nil
}

// adoptSnapshotPassword finds, among the passwords the source snapshot
// recorded, the one that opens dev's header, and stores it on the replica
// before returning it. A volume restored from a peer's snapshot carries
// that peer's header, so every recorded node is tried, this one first.
func (r *Reconciler) adoptSnapshotPassword(ctx context.Context, vol LUKSVolume, dev string) ([]byte, error) {
	if vol.SourceSnapshot == "" {
		return nil, errors.Wrapf(luks.ErrLUKSKeyMissing, "%s", dev)
	}

	candidates, err := r.cfg.LUKSKeys.SnapshotCandidates(ctx, vol)
	if err != nil {
		return nil, err //nolint:wrapcheck // the provider names the snapshot and the reason
	}

	var found []byte

	for i := range candidates {
		if found == nil {
			found, err = r.tryLUKSCandidate(ctx, dev, &candidates[i], err)
		}

		clear(candidates[i].Password)
	}

	if found != nil {
		return found, nil
	}

	return nil, errors.Wrapf(errors.WithSecondaryError(luks.ErrLUKSKeyMissing, err),
		"%s: no password recorded by snapshot %s opens it", dev, vol.SourceSnapshot)
}

// tryLUKSCandidate returns a copy of the candidate's password when it opens
// dev and is stored on the replica, nil otherwise; failures to test or to
// store join errs, for the report when no candidate fits.
func (r *Reconciler) tryLUKSCandidate(ctx context.Context, dev string, candidate *LUKSCandidate, errs error) ([]byte, error) {
	ok, err := r.cfg.Cryptsetup.TestKey(ctx, dev, candidate.Password)
	if err != nil || !ok {
		return nil, errors.CombineErrors(errs, err) //nolint:wrapcheck // accumulated; the caller wraps the report
	}

	err = candidate.Adopt(ctx)
	if err != nil {
		return nil, errors.CombineErrors(errs, err) //nolint:wrapcheck // accumulated; the caller wraps the report
	}

	return bytes.Clone(candidate.Password), errs
}

// openLUKS opens dev under dmName and grows the mapper on the two resize
// triggers applyLUKS describes. header reports what the LUKS header on
// dev takes from its front (luksHeaderKib).
func (r *Reconciler) openLUKS(
	ctx context.Context, dmName, dev string, key []byte, resized bool, header func() int64,
) (string, bool, error) {
	openErr := r.cfg.Cryptsetup.Open(ctx, dev, dmName, key)
	alreadyOpen := errors.Is(openErr, luks.ErrAlreadyOpen)

	if openErr != nil && !alreadyOpen {
		// EEXIST is the every-reconcile-after-first idempotent path —
		// classified via the typed luks.ErrAlreadyOpen sentinel so we are
		// immune to cryptsetup output locale (Bug 215).
		return "", false, errors.Wrapf(openErr, "luks open %s -> %s", dev, dmName)
	}

	mapperPath := luks.DevicePath(dmName)

	needResize := resized
	if !needResize && alreadyOpen && r.luksMapperBehindUnderlying(ctx, dev, mapperPath, header) {
		needResize = true
	}

	if !needResize {
		return mapperPath, false, nil
	}

	err := r.cfg.Cryptsetup.Resize(ctx, dmName, key)
	if err != nil {
		return "", false, errors.Wrapf(err, "luks resize %s", dmName)
	}

	return mapperPath, true, nil
}

// luksMapperBehindUnderlying reports whether the dm-crypt mapper at
// mapperPath is currently sized smaller than the underlying device
// at devicePath, accounting for the LUKS header carve-out.
//
// LUKS2 reserves a 16 MiB header by default (cryptsetup 2.x — older
// LUKS1 reserves ~2 MiB; older LUKS2 builds 4 MiB), and more on a
// device whose I/O size it aligns the data to. The mapper is
// ALWAYS smaller than the underlying by at least that header amount,
// so a naive `underlying > mapper` comparison fires on every healthy
// LUKS device. We use a 32 MiB tolerance, and 16 MiB over a larger
// header read off the device (luksMapperLagsHeader): anything beyond
// that gap is a real grow that the mapper hasn't picked up.
//
// Both probes shell out to `blockdev --getsize64`. Probe failures
// (Exec nil in unit tests, blockdev missing on a minimal image,
// transient EBUSY mid-attach) fall through to (false, nil): no probe
// → no convergence push, and the resized=true fast path still works
// for fresh resize-pending events. This mirrors the "best-effort
// drift detection" pattern used by readDeviceSizeMiB elsewhere in
// this file.
func (r *Reconciler) luksMapperBehindUnderlying(ctx context.Context, devicePath, mapperPath string, header func() int64) bool {
	devSize, mapperSize, ok := r.luksSizes(ctx, devicePath, mapperPath)

	return ok && luksMapperBehind(devSize, mapperSize) && luksMapperLagsHeader(devSize, mapperSize, header())
}

// luksSizes reads the sizes, in bytes, of the device under a LUKS mapper
// and of the mapper, reporting false when either probe fails.
func (r *Reconciler) luksSizes(ctx context.Context, devicePath, mapperPath string) (int64, int64, bool) {
	if r.cfg.Exec == nil {
		return 0, 0, false
	}

	devSize, ok := readDeviceSizeBytes(ctx, r.cfg.Exec, devicePath)
	if !ok {
		return 0, 0, false
	}

	mapperSize, ok := readDeviceSizeBytes(ctx, r.cfg.Exec, mapperPath)
	if !ok {
		return 0, 0, false
	}

	return devSize, mapperSize, true
}

// luksMapperBehind reports whether a mapper of mapperSize bytes lags the
// devSize bytes under it by more than a LUKS header.
func luksMapperBehind(devSize, mapperSize int64) bool {
	// 32 MiB covers the largest possible LUKS2 header (16 MiB default,
	// some LUKS2 variants 4 MiB with extended secondary header) with
	// margin for cryptsetup's per-volume alignment rounding. A real
	// resize grows the underlying by at least an FS block (≥4 KiB) but
	// in practice operator-driven resizes move at least one MiB at a
	// time; 32 MiB is conservative without missing any real grow.
	// False negatives only delay the next reconcile's resize; false
	// positives cost one idempotent cryptsetup resize.
	const luksHeaderToleranceBytes int64 = 32 << 20 // 32 MiB

	return devSize > mapperSize+luksHeaderToleranceBytes
}

// readDeviceSizeBytes is the byte-precision counterpart of
// readDeviceSizeMiB used by the attach-wipe path. Pulled out so the
// LUKS-mapper drift probe can compare to the underlying device at
// byte granularity (a MiB-rounded comparison would lose any sub-MiB
// header carve-out and surface as a false-positive resize loop on
// every reconcile).
func readDeviceSizeBytes(ctx context.Context, exec storage.Exec, devicePath string) (int64, bool) {
	out, err := exec.Run(ctx, "blockdev", "--getsize64", devicePath)
	if err != nil {
		return 0, false
	}

	sizeBytes, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil {
		return 0, false
	}

	return sizeBytes, true
}

// luksMapperName picks the dm-crypt name for an (rd, vol) pair. The
// satellite needs a stable identifier across reconciles so a re-Open
// after restart re-uses the existing mapping when present.
func luksMapperName(rdName string, vol int32) string {
	return fmt.Sprintf("%s-%d-luks", rdName, vol)
}

// linstorLUKSMapperName is the name LINSTOR's satellite opens the same
// volume's dm-crypt mapper under: a fixed prefix, the resource name and
// the volume number padded to five digits. A replica adopted from LINSTOR
// can still be running on it (luksMapperOf).
func linstorLUKSMapperName(rdName string, vol int32) string {
	return fmt.Sprintf("Linstor-Crypt-%s_%05d", rdName, vol)
}

// closeLUKSMappers closes vol's mapper under each name it can be open
// under, once blockstor has taken DRBD off it. Best-effort: the name that
// is not open fails, and the kernel refuses to close a mapper something
// still holds, so a DRBD device that did not come down keeps its disk.
func (r *Reconciler) closeLUKSMappers(ctx context.Context, rdName string, vol int32) {
	_ = r.cfg.Cryptsetup.Close(ctx, luksMapperName(rdName, vol))
	_ = r.cfg.Cryptsetup.Close(ctx, linstorLUKSMapperName(rdName, vol))
}

// needsDRBD reports whether the satellite should render a .res and
// run drbdadm for this resource. Empty stack → default-true (legacy
// + Phase-1..8 wire compatibility); explicit stack → only run DRBD
// when it's named in the stack.
func needsDRBD(stack []string) bool {
	if len(stack) == 0 {
		return true
	}

	for _, s := range stack {
		if strings.EqualFold(s, "DRBD") {
			return true
		}
	}

	return false
}

// applyStorage walks dr.Volumes and ensures each LV/zvol/loopfile
// exists. Returns a `volNumber → DevicePath` map the DRBD half uses
// to wire the `disk` line in the .res file — this is what the
// kernel actually opens, so we never want the satellite to guess
// (`/dev/<pool>/<rd>_<vol>` only works for LVM/ZFS, not loopfile).
//
// Records the resource→pool mapping (first volume's pool) so
// subsequent snapshot RPCs can route without the controller passing
// applyInactive runs the `drbdadm down` half of the INACTIVE flag
// path. Pulled out of applyOne to keep the latter under funlen.
// Storage + .res file are intentionally untouched — activate later
// brings the kernel resource back without losing port/node-id or
// triggering a re-sync.
func (r *Reconciler) applyInactive(ctx context.Context, dr *intent.DesiredResource, res *intent.ResourceApplyResult) {
	if r.cfg.Adm == nil {
		return
	}

	// Bug 350 down-veto (defense-in-depth behind the controller's
	// uncached authoritative-flag adoption). Probe the live kernel
	// before committing to `drbdadm down` and FAIL CLOSED: defer the
	// down whenever we cannot positively confirm the slot is a
	// genuinely-idle INACTIVE replica.
	//
	//   - DownVetoResync: a peer-device is mid-resync
	//     (SyncSource/SyncTarget). Downing now aborts that resync and
	//     strands the peer Inconsistent forever (out-of-sync=0, never
	//     finalizes) — the exact wedge a stale INACTIVE flag would
	//     inflict on a just-reactivated replica.
	//   - DownVetoInconclusive: the kernel probe failed/timed-out or
	//     returned ambiguous output that is NOT the verbatim
	//     "resource not loaded" branch — the cold-satellite timing
	//     window where a slot is most likely still loaded or mid-
	//     bring-up. The pre-fix code failed OPEN here and let the down
	//     proceed, which is exactly how the cold-start cycle-1 flake
	//     killed a resync at ~5%. We now defer instead.
	//
	// In BOTH cases refuse the down on this pass and surface a
	// transient failure so the reconcile requeues (applyFailureRequeue
	// in runApply). The next pass re-evaluates against authoritative
	// flags (cache caught up → no longer INACTIVE → no down at all) or
	// against a warm kernel (resync finished / slot conclusively gone →
	// down proceeds). EvaluateDownVeto maps a CONCLUSIVE not-loaded
	// probe (clean exit-10 "No such resource") to DownAllowed, so a
	// genuinely downed/idle resource is never deferred indefinitely —
	// the defer is bounded by the slot actually disappearing.
	switch r.cfg.Adm.EvaluateDownVeto(ctx, dr.GetName()) {
	case drbd.DownVetoResync:
		res.Ok = false
		res.Message = "deferring drbdadm down: resync in flight"

		return
	case drbd.DownVetoInconclusive:
		res.Ok = false
		res.Message = "deferring drbdadm down: kernel probe inconclusive, cannot confirm the resource is idle"

		return
	case drbd.DownAllowed:
		// Fall through to the down.
	}

	err := r.cfg.Adm.Down(ctx, dr.GetName())
	if err != nil {
		res.Ok = false
		res.Message = err.Error()

		return
	}

	// An inactive replica keeps blockstor's own mapper open, as it always
	// has, but lets go of one LINSTOR left behind: with DRBD down nothing
	// holds it, and closing it here is what moves the volume onto
	// blockstor's name when the replica is activated again.
	if r.cfg.Cryptsetup != nil && needsLUKS(dr.GetLayerStack()) {
		for _, vol := range dr.GetVolumes() {
			_ = r.cfg.Cryptsetup.Close(ctx, linstorLUKSMapperName(dr.GetName(), vol.GetVolumeNumber()))
		}
	}
}

// applyStorageIfDiskful skips storage provisioning for diskless
// replicas (they have no backing disk) and routes diskful ones to
// applyStorage. Pulled out of applyOne to keep the latter under
// funlen.
//
// Bug 267 (HIGH, capacity leak): when a previously-diskful replica
// is toggled to diskless via `linstor r td <node> <rd> --diskless`,
// the REST handler flips Spec.Flags=[DISKLESS] but keeps Spec.
// StoragePool intact so the operator can toggle back. The dispatcher
// stamps the historical pool onto every DesiredVolume on the
// toggle-to-diskless path. THIS function detects that shape
// (diskless=true AND at least one Volume carries a non-empty
// StoragePool) and invokes provider.DeleteVolume to reclaim the
// backing LV / zvol — without this, the volume sits on disk forever
// counted against the pool's free-space budget; repeated
// demote-promote cycles compound the leak.
//
// Fresh DISKLESS replicas (no prior storage, every Volume's
// StoragePool empty) hit the no-op short-circuit at the top.
func (r *Reconciler) applyStorageIfDiskful(ctx context.Context, dr *intent.DesiredResource, diskless bool) (map[int32]string, bool, bool, error) {
	if diskless {
		r.clearUnresolvedPool(dr.GetName())

		// Bug 330 (P1, real stand): `linstor r td --diskless` returned
		// REST SUCCESS but `linstor r l` kept reporting the replica as
		// `UpToDate`. Root cause: the reconciler had no detach path —
		// the FSM dispatched plain `drbdadm adjust` against the loaded
		// slot, and drbd-utils' compare_volume does NOT cross the
		// kern->disk=<path> → conf->disk="none" boundary on its own
		// (the inverse of the Bug 319 attach direction). Without an
		// explicit `drbdadm detach`, the kernel never releases the
		// lower disk, and reclaimVolumesForDiskless below would then
		// destroy the LV out from under a still-attached DRBD slot.
		//
		// Match upstream LINSTOR's DrbdLayer.deactivateVolume sequence:
		// detach BEFORE the storage layer reclaims the backing volume.
		// detachIfStillAttached is a no-op when the kernel has already
		// dropped to Diskless on its own (idempotent re-entry on a
		// satellite restart mid-toggle).
		err := r.detachIfStillAttached(ctx, dr)
		if err != nil {
			return nil, false, false, err
		}

		// Bug-hunt v2 E.1b / E.1c: when LUKS sits between DRBD and
		// storage, `cryptsetup luksClose` MUST run between the DRBD
		// detach and the storage DeleteVolume — exactly the order
		// `DeleteResource` follows for full-RD teardown above. Before
		// this hook the toggle path skipped LUKS cleanup entirely;
		// the dm-crypt mapper survived on the now-diskless host
		// holding `/dev/zvol/...` open, so `reclaimVolumesForDiskless`
		// next-line either error'd ("dataset is busy") or — in the
		// observed dev-stand case — silently no-op'd because the ZFS
		// provider's DeleteVolume swallowed the leftover, leaving the
		// zvol AND the LUKS mapper resident on the host. The
		// subsequent `r d` then skipped the storage layer entirely
		// (Spec.Flags already DISKLESS) and the zvol leaked
		// permanently (bug-hunt2 E.1c).
		//
		// Best-effort, identical to DeleteResource's cryptsetup loop:
		// a mapper that was never opened (fresh toggle on a Resource
		// that hadn't yet promoted past `Created`) returns non-zero
		// and we don't care; the missing-mapper path can't strand
		// the toggle.
		if r.cfg.Cryptsetup != nil && needsLUKS(dr.GetLayerStack()) {
			for _, vol := range dr.GetVolumes() {
				r.closeLUKSMappers(ctx, dr.GetName(), vol.GetVolumeNumber())
			}
		}

		err = r.reclaimVolumesForDiskless(ctx, dr)
		if err != nil {
			return nil, false, false, err
		}

		return map[int32]string{}, false, false, nil
	}

	return r.applyStorage(ctx, dr)
}

// detachIfStillAttached invokes `drbdadm detach --force <rd>` when
// the kernel slot is currently loaded with a non-Diskless local
// volume. This is the satellite's response to `linstor r td
// --diskless` on a previously-diskful replica (Bug 330).
//
// Probe order matters: IsLoaded → HasAttachedDisk. A slot that
// isn't loaded at all (never brought up, or torn down by an earlier
// DeleteResource) has nothing to detach; a slot already reporting
// disk:Diskless has converged to the target state and re-issuing
// detach would be a no-op shell-out but still costs a netlink
// round-trip on every reconcile pass.
//
// A slot that goes away between the two probes, as it does while an
// operator takes the kernel resource down, is not a failed probe:
// HasAttachedDisk reads drbdsetup's "No such resource" as no disk
// attached, so nothing is detached, whatever the volumes name. Any
// other failed probe falls through to a best-effort detach only when
// the replica has a volume to reclaim, one whose pool has a provider
// on this node: a transient netlink hiccup shouldn't strand the
// toggle, and the LV must not be reclaimed under a disk that may
// still be attached. A replica with nothing to reclaim, such as a
// TieBreaker or a witness migrated from LINSTOR on the diskless pool,
// has no disk to detach, and drbdadm refuses the detach anyway
// because its configuration gives none. The detach itself runs with
// --force so the kernel doesn't block on outstanding I/O references
// when the satellite has already declared the replica diskless at the
// REST layer.
//
// Why not gate inside the FSM transition table: the FSM currently
// models Spec→Phase but not the diskful→Diskless intra-Running flip
// as a distinct edge (the Bug 319 diskless→diskful flip is the
// only intra-Running transition wired today). Detach is wired here
// at the storage-layer entry point so it runs BEFORE the LV is
// reclaimed, which is the load-bearing ordering constraint. A
// future Phase will retire this in favour of a proper FSM
// ActionDetach + Phase transition.
func (r *Reconciler) detachIfStillAttached(ctx context.Context, dr *intent.DesiredResource) error {
	if r.cfg.Adm == nil {
		return nil
	}

	loaded, err := r.cfg.Adm.IsLoaded(ctx, dr.GetName())
	if errors.Is(err, drbd.ErrStatusTimeout) {
		// The slot may still hold the disk the caller is about to
		// reclaim; stop the toggle until the kernel answers.
		return errors.Wrapf(err, "probe %s before detach", dr.GetName())
	}

	if err != nil || !loaded {
		// Slot absent / netlink hiccup → nothing to detach; the LV
		// reclaim path is safe to proceed without a detach.
		return nil //nolint:nilerr // probe failure is "no-op" by design
	}

	attached, err := r.cfg.Adm.HasAttachedDisk(ctx, dr.GetName())
	if err != nil && !r.hasReclaimableVolume(dr) {
		return nil
	}

	if err == nil && !attached {
		// Kernel has already converged to Diskless (operator-driven
		// detach, prior reconcile pass, or a peer-driven event), or
		// shows no local volume at all, as a TieBreaker's slot did
		// after its kernel resource was taken down by hand. drbdadm
		// refuses a detach on a resource configured without a disk,
		// and that refusal failed the apply of a diskless witness.
		return nil
	}

	detachErr := r.cfg.Adm.Detach(ctx, dr.GetName())
	if detachErr != nil {
		return errors.Wrapf(detachErr, "detach %s on diskless toggle", dr.GetName())
	}

	return nil
}

// hasReclaimableVolume reports whether reclaimVolumesForDiskless would
// delete a volume of the diskless replica: one that names a pool with a
// provider on this node. A pool name alone does not mean a disk, since
// a witness migrated from LINSTOR names the diskless pool, which
// registers no provider.
func (r *Reconciler) hasReclaimableVolume(dr *intent.DesiredResource) bool {
	return slices.ContainsFunc(dr.GetVolumes(), func(vol *intent.DesiredVolume) bool {
		_, ok := r.cfg.Providers[vol.GetStoragePool()]

		return ok
	})
}

// reclaimVolumesForDiskless iterates the DesiredResource's volumes
// and calls provider.DeleteVolume on each that carries a non-empty
// StoragePool (the dispatcher's marker for a toggle-to-diskless
// transition — see applyStorageIfDiskful's godoc). Idempotent:
// the provider's DeleteVolume is a no-op on already-missing
// volumes, so a re-reconcile after a partial first pass safely
// finishes the cleanup.
//
// An unknown pool is an error, not a skip: nothing else deletes the
// volume later, so the toggle stays pending until the pool is
// registered (a satellite that just started has not reconciled its
// StoragePools yet).
func (r *Reconciler) reclaimVolumesForDiskless(ctx context.Context, dr *intent.DesiredResource) error {
	for _, vol := range dr.GetVolumes() {
		pool := vol.GetStoragePool()
		if pool == "" {
			continue
		}

		provider, ok := r.provider(pool)
		if !ok {
			return errors.Errorf("reclaim volume %s/%d on diskless toggle: storage pool %q is not registered on this satellite",
				dr.GetName(), vol.GetVolumeNumber(), pool)
		}

		// Invalidate the clone proof before reclaiming its backing volume.
		err := r.forgetRestoreRecord(dr.GetName(), vol.GetVolumeNumber())
		if err != nil {
			return err
		}

		err = provider.DeleteVolume(ctx, storage.Volume{
			ResourceName: dr.GetName(),
			VolumeNumber: vol.GetVolumeNumber(),
			PoolName:     pool,
		})
		if err != nil {
			return errors.Wrapf(err,
				"reclaim volume %s/%d on diskless toggle",
				dr.GetName(), vol.GetVolumeNumber())
		}
	}

	return nil
}

// the pool.
func (r *Reconciler) applyStorage(ctx context.Context, dr *intent.DesiredResource) (map[int32]string, bool, bool, error) {
	devices := map[int32]string{}
	resized := false
	cloned := false
	kernel := newDisklessProbe(r.cfg.Adm, dr.GetName())

	err := r.checkStoragePoolsResolved(dr)
	if err != nil {
		return nil, false, false, err
	}

	for _, vol := range dr.GetVolumes() {
		provider, ok := r.provider(vol.GetStoragePool())
		if !ok {
			return nil, false, false, errors.Errorf("unknown storage pool %q", vol.GetStoragePool())
		}

		// Clone path: when DesiredVolume.SourceSnapshot is set (the
		// snapshot-restore-resource handler stamps it on the target
		// RD's Props, the dispatcher pipes it through), materialise
		// the volume via Provider.RestoreVolumeFromSnapshot instead
		// of CreateVolume so the new replica starts populated with
		// the snapshot's data. Idempotent: provider's clone op skips
		// when the target volume already exists.
		lowerDisk := lowerDiskKib(dr, vol)

		err := r.materializeVolume(ctx, provider, dr.GetName(), vol, lowerDisk)
		if err != nil {
			return nil, false, false, errors.Wrapf(err, "create/restore volume %s/%d", dr.GetName(), vol.GetVolumeNumber())
		}

		if vol.GetSourceSnapshot() != "" {
			cloned = true
		}

		status, err := provider.VolumeStatus(ctx, storage.Volume{
			ResourceName: dr.GetName(),
			VolumeNumber: vol.GetVolumeNumber(),
		})
		if err != nil {
			return nil, false, false, errors.Wrapf(err, "volume status %s/%d", dr.GetName(), vol.GetVolumeNumber())
		}

		grew, err := r.growBacking(ctx, provider, dr, vol, status, kernel)
		if err != nil {
			return nil, false, false, err
		}

		resized = resized || grew

		devices[vol.GetVolumeNumber()] = status.DevicePath

		// zfs-create/udev race: `zfs create -V` returns before udev has
		// finished creating the /dev/zvol/<pool>/<vol> symlink, so the
		// device path reported by VolumeStatus may not exist on disk yet.
		// The storage-only (local SC) path is the most exposed: it runs
		// runStorageOnlyMkfs -> runAutoMkfs immediately, with no DRBD
		// setup in between to give udev time to settle, so it raced the
		// symlink and failed with "mkfs.ext4 ...: The file ... does not
		// exist and no size was specified." The DRBD path can lose the
		// same race when drbdadm attaches the backing device. Block here
		// until the device is usable so every downstream consumer (mkfs,
		// DRBD attach, LUKS) sees a ready node; re-queue the resource if
		// it never appears rather than acting on a missing device.
		err = r.waitForBlockDevice(ctx, status.DevicePath)
		if err != nil {
			return nil, false, false, errors.Wrapf(err,
				"wait for backing device %s/%d", dr.GetName(), vol.GetVolumeNumber())
		}
	}

	if len(dr.GetVolumes()) > 0 {
		r.rememberPool(dr.GetName(), dr.GetVolumes()[0].GetStoragePool())
	}

	return devices, resized, cloned, nil
}

// growBacking takes this pass's grow step for vol (planGrow): the
// controller's VolumeDefinition update set a new size this replica has
// not finished growing to. It extends the LV/zvol/file to what the
// layers above need; the LUKS layer (when present) and `drbdadm resize`
// are layered on top by their own reconcile steps, which run when this
// reports true. That is also the case for a grow whose backing grew on
// an earlier pass but whose `drbdadm resize` failed: nothing else would
// ask for the resize again.
//
// With no grow pending, a backing too small to attach to the device the
// replicas report grows before the attach (planAttachGrow). That leaves
// the device's size alone, so it reports false.
func (r *Reconciler) growBacking(
	ctx context.Context, provider storage.Provider, dr *intent.DesiredResource, vol *intent.DesiredVolume,
	status storage.VolumeStatus, kernel *disklessProbe,
) (bool, error) {
	withDRBD := r.cfg.Adm != nil && needsDRBD(dr.GetLayerStack())

	header := func() int64 { return r.luksHeaderKib(ctx, dr, vol.GetVolumeNumber(), status.DevicePath) }

	step := r.planGrow(dr, vol, status.UsableKib, withDRBD, header)
	if !step.pending && withDRBD {
		step = r.planAttachGrow(ctx, dr, vol, status, kernel)
	}

	r.recordGrowStep(dr.GetName(), vol.GetVolumeNumber(), step)

	if step.backingKib > 0 {
		err := provider.ResizeVolume(ctx, storage.Volume{
			ResourceName: dr.GetName(),
			VolumeNumber: vol.GetVolumeNumber(),
			SizeKib:      step.backingKib,
		})
		if err != nil {
			return false, errors.Wrapf(err, "resize volume %s/%d to %d KiB",
				dr.GetName(), vol.GetVolumeNumber(), step.backingKib)
		}

		return !step.beforeAttach, nil
	}

	return step.retryResize, nil
}

// lowerDiskKib is the size, in KiB, of the lower disk a volume is
// created at; a grow sizes it the same way (growBackingKib), for the
// slots the superblock holds (Reconciler.grownPeerSlots).
//
// Under DRBD with internal metadata the lower disk holds the data area
// and the metadata after it, so it is sized like LINSTOR sizes it: the
// data area plus the metadata blockstor writes on it, for the replica's
// peer slots (replicaGeometry). A lower disk the definition's
// size exposes a DRBD device smaller than the volume, and the kernel
// refuses to attach it to a resource whose device is already larger.
//
// The data area is the definition's size or the largest device any
// replica reports, whichever is larger. A volume adopted from LINSTOR
// was sized for LINSTOR's peer slots and rounded up to its pool's
// allocation unit, so its device can be a few KiB larger than the
// definition, and a replica joining it must hold that.
//
// External metadata lives on its own volume and a resource without DRBD
// has no metadata, so their lower disk is the definition's size.
//
// A LUKS layer sits between DRBD and the storage and takes its header
// from the front of the storage volume, so the storage volume holds the
// header on top of whatever the layer above needs, as LINSTOR sizes it.
// A volume adopted from LINSTOR was sized that way, and a replica
// joining it without the header could not attach. The header is not
// written yet when the volume is created, so it is sized for the 16 MiB
// cryptsetup takes by default, as LINSTOR assumes; a header that takes
// more grows the volume right after the format (fitBackingToLUKSHeader).
func lowerDiskKib(dr *intent.DesiredResource, vol *intent.DesiredVolume) int64 {
	return lowerDiskKibUnder(dr, vol, luks.HeaderKiB)
}

// lowerDiskKibUnder is lowerDiskKib for a LUKS header of headerKib.
func lowerDiskKibUnder(dr *intent.DesiredResource, vol *intent.DesiredVolume, headerKib int64) int64 {
	size := vol.GetSizeKib()

	if needsDRBD(dr.GetLayerStack()) && vol.GetMetaPool() == "" {
		data := max(vol.GetSizeKib(), vol.GetDeviceSizeKib())
		size = drbd.InternalMetadataGrossKiB(data, replicaGeometry(dr))
	}

	if needsLUKS(dr.GetLayerStack()) {
		size += headerKib
	}

	return size
}

// replicaGeometry is the layout metadata is created in on a lower disk
// of the replica's own: its peer slots, which LINSTOR copies from the
// definition when it creates the replica, and the default activity log.
func replicaGeometry(dr *intent.DesiredResource) drbd.MetadataGeometry {
	return drbd.GeometryForPeerSlots(int(drbd.EffectivePeerSlots(dr.GetPeerSlots())))
}

// deviceWaitTimeoutDefault/deviceWaitPollDefault back the same-named
// ReconcilerConfig knobs when those are left zero (the production path).
const (
	deviceWaitTimeoutDefault = 60 * time.Second
	deviceWaitPollDefault    = 500 * time.Millisecond
)

// waitForBlockDevice blocks until `device` is a usable block device or the
// bounded deadline elapses. It exists to close the zfs-create/udev race
// described at the applyStorage call site: after `zfs create -V` the
// /dev/zvol/<pool>/<vol> symlink is created asynchronously by udev, and
// callers that consume the path immediately (notably the storage-only mkfs
// path) would otherwise act on a node that does not exist yet.
//
// `blockdev --getsize64` is the authoritative readiness probe — it opens
// the device and so errors on a missing or dangling node. Best-effort
// `udevadm settle` between attempts nudges udev to drain its event queue;
// it is intentionally ignored on error (it may be absent in unit tests or
// already idle). An empty device path (diskless replica) or a nil Exec is
// a no-op. On timeout it returns an error so the caller re-queues the
// resource instead of mkfs-ing / attaching a path that is not there.
func (r *Reconciler) waitForBlockDevice(ctx context.Context, device string) error {
	if device == "" || r.cfg.Exec == nil {
		return nil
	}

	timeout := r.cfg.DeviceWaitTimeout
	if timeout <= 0 {
		timeout = deviceWaitTimeoutDefault
	}

	poll := r.cfg.DeviceWaitPoll
	if poll <= 0 {
		poll = deviceWaitPollDefault
	}

	deadline := time.Now().Add(timeout)

	for {
		_, err := r.cfg.Exec.Run(ctx, "blockdev", "--getsize64", device)
		if err == nil {
			return nil
		}

		if time.Now().After(deadline) {
			return errors.Errorf("block device %s did not appear within %s "+
				"(zfs create -> udev /dev/zvol symlink race)", device, timeout)
		}

		_, _ = r.cfg.Exec.Run(ctx, "udevadm", "settle", "--timeout=5")

		select {
		case <-ctx.Done():
			return errors.Wrap(ctx.Err(), "wait for block device")
		case <-time.After(poll):
		}
	}
}

// materializeVolume picks the right provider call: clone from a
// snapshot when SourceSnapshot is set on the desired volume,
// otherwise create blank. Parses `<srcRD>:<snapName>` for the
// clone form — matches what the snapshot-restore-resource REST
// handler stamps onto the target RD's Props.
//
// Cross-node path: when SourceSnapshot is set but the snapshot
// doesn't physically exist on THIS node (autoplace landed the new
// replica on a node outside snap.Nodes), the local clone returns
// storage.ErrNotFound. With a configured CrossNodeFetcher we then
// stream the snapshot from a peer satellite that hosts it locally
// (upstream LINSTOR's `zfs send | zfs recv` shape). Without one,
// fall back to a blank CreateVolume — DRBD network resync will
// populate the data, at the cost of a known cloned-metadata vs
// fresh-metadata GI mismatch on the wire (see Phase 11 notes).
func (r *Reconciler) materializeVolume(ctx context.Context, provider storage.Provider, rdName string, vol *intent.DesiredVolume, sizeKib int64) error {
	target := storage.Volume{
		ResourceName: rdName,
		VolumeNumber: vol.GetVolumeNumber(),
		SizeKib:      sizeKib,
	}

	src := vol.GetSourceSnapshot()
	if src == "" {
		// Not a restore-backed volume; nothing for the Bug 397 seed gate
		// to constrain. A plain blank create is not a snapshot fallback.
		return r.createBlank(ctx, provider, target)
	}

	// Cross-cluster ship guard (scenario 4.17). Upstream LINSTOR's
	// `BackupShip` payload references a remote-cluster snapshot via
	// `<remote_name>:<srcRD>:<snap>` (three colon-separated parts).
	// Cozystack's satellite knows only the local CrossNodeFetcher
	// pipeline — there is no wire shape for fetching a snapshot
	// from a different cluster's controller. Reject the 3-part form
	// up-front with an actionable error so it surfaces on the
	// resource's Status.Conditions instead of being silently mis-
	// parsed as a malformed 2-part srcRD that happens to contain
	// a colon.
	if remotePrefix, rest, hasRemote := strings.Cut(src, ":"); hasRemote {
		if _, _, hasSnap := strings.Cut(rest, ":"); hasSnap && remotePrefix != "" {
			return errors.Errorf(
				"SourceSnapshot %q references a cross-cluster remote (%q); "+
					"cluster-to-cluster ship via LINSTOR remote is not "+
					"implemented; use snapshot-restore-resource for "+
					"in-cluster ship", src, remotePrefix)
		}
	}

	srcRD, snapName, ok := strings.Cut(src, ":")
	if !ok || srcRD == "" || snapName == "" {
		return errors.Errorf("SourceSnapshot %q must be <srcRD>:<snapName>", src)
	}

	source := storage.Snapshot{
		ResourceName: srcRD,
		SnapshotName: snapName,
		PoolName:     vol.GetStoragePool(),
	}

	onDisk, err := r.restoreTargetOnDisk(ctx, provider, target, source)
	if err != nil {
		return err
	}

	err = provider.RestoreVolumeFromSnapshot(ctx, target, source)
	if err == nil {
		return r.recordMaterializedRestore(rdName, vol.GetVolumeNumber(), !onDisk)
	}

	resumeReceive := errors.Is(err, storage.ErrSnapshotReceiveIncomplete)
	if !resumeReceive && !errors.Is(err, storage.ErrNotFound) {
		return err //nolint:wrapcheck // caller wraps
	}

	// Only a fresh restore can create a blank target if no peer is available.
	if r.cfg.CrossNodeFetcher == nil {
		if resumeReceive {
			return err //nolint:wrapcheck // preserve the unfinished receive for a later attempt
		}

		return r.restoreWithoutFetcher(ctx, provider, target, src)
	}

	return r.crossNodeClone(ctx, provider, target, srcRD, snapName, onDisk, resumeReceive)
}

// recordMaterializedRestore persists the clone result and resets the snapshot
// requeue budget after a successful local clone or cross-node receive.
func (r *Reconciler) recordMaterializedRestore(rdName string, volNum int32, cloned bool) error {
	err := r.recordRestoreBlankFallback(rdName, volNum, false)
	if err != nil {
		return err
	}

	err = r.recordRestoreClonedHere(rdName, volNum, cloned)
	if err != nil {
		return err
	}

	r.clearRestoreSnapshotMissing(rdName, volNum)

	return nil
}

// A local snapshot can land after the restore first reconciles (Bug 038).
// Give it a bounded number of retries before allocating a DRBD sync target.
func (r *Reconciler) restoreWithoutFetcher(ctx context.Context, provider storage.Provider, target storage.Volume, source string) error {
	if r.bumpRestoreSnapshotMissing(target.ResourceName, target.VolumeNumber) <= restoreSnapshotMissingBudget {
		return errors.Wrapf(storage.ErrNotFound,
			"snapshot %s for %s/%d not yet materialised on this node; requeueing",
			source, target.ResourceName, target.VolumeNumber)
	}

	// This replica holds no snapshot data, so it must sync from a real copy.
	r.clearRestoreSnapshotMissing(target.ResourceName, target.VolumeNumber)

	err := r.recordRestoreBlankFallback(target.ResourceName, target.VolumeNumber, true)
	if err != nil {
		return err
	}

	return provider.CreateVolume(ctx, target) //nolint:wrapcheck // caller wraps
}

// restoreTargetOnDisk reports whether the volume a restore is about to
// materialise is already on disk and holds nothing of the snapshot, the first
// time this process sees it. The provider treats a restore onto an existing
// volume as done, which says nothing about what is in it: it may be a blank
// fallback from before a restart. Once this process has recorded where the
// volume came from, the record stands and the probe is skipped.
//
// A volume a restore of source created on an earlier pass, or in an earlier
// process, is a copy like any other (storage.RestoreProber): the backend knows
// it even if nobody lived to write it down.
//
// A probe that fails proves neither. The answer is recorded for good and a
// wrong one costs the volume its only copy, so the error goes to the caller and
// the next pass asks again.
func (r *Reconciler) restoreTargetOnDisk(ctx context.Context, provider storage.Provider, target storage.Volume, source storage.Snapshot) (bool, error) {
	r.mu.Lock()
	_, known := r.restoreClonedHere[restoreSeedKey(target.ResourceName, target.VolumeNumber)]
	r.mu.Unlock()

	if known {
		return true, nil
	}

	present, err := volumeOnDisk(ctx, provider, target)
	if err != nil || !present {
		return false, err
	}

	prober, ok := provider.(storage.RestoreProber)
	if !ok {
		return true, nil
	}

	restored, err := prober.RestoredFrom(ctx, target, source)

	return !restored, errors.Wrap(err, "find out where the volume came from")
}

// volumeOnDisk asks the provider whether the volume exists. Only the backend
// saying so counts as missing (storage.ErrNotFound is how LVM answers).
func volumeOnDisk(ctx context.Context, provider storage.Provider, vol storage.Volume) (bool, error) {
	status, err := provider.VolumeStatus(ctx, vol)
	if errors.Is(err, storage.ErrNotFound) {
		return false, nil
	}

	if err != nil {
		return false, errors.Wrap(err, "look for the volume on disk")
	}

	return status.State != storage.StateNotProvisioned, nil
}

// createBlank creates a volume that is not restored from anything. The clone
// proof of a volume that is gone, together with its disk or by hand, must not
// pass for one of the empty volume made in its place.
func (r *Reconciler) createBlank(ctx context.Context, provider storage.Provider, target storage.Volume) error {
	if r.isRestoredFromSnapshot(target.ResourceName, target.VolumeNumber) {
		present, err := volumeOnDisk(ctx, provider, target)
		if err != nil {
			return err
		}

		if !present {
			err = r.dropCloneProof(target.ResourceName, target.VolumeNumber)
			if err != nil {
				return err
			}
		}
	}

	return provider.CreateVolume(ctx, target) //nolint:wrapcheck // caller wraps
}

// dropCloneProof forgets that the volume was cloned here, on disk and in memory.
func (r *Reconciler) dropCloneProof(rdName string, volNum int32) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	delete(r.restoreClonedHere, restoreSeedKey(rdName, volNum))

	return r.removeCloneProofLocked(rdName, volNum)
}

// recordRestoreClonedHere records, once, whether this process cloned or
// received the snapshot into a volume that was not on disk before. The
// first record stands: every later pass finds the volume on disk. A
// positive clone is also persisted as a StateDir marker so a genuine
// clone keeps its restore fast path across a satellite restart. If the
// marker write failed earlier, a later pass retries persistence from the
// retained positive record even though the volume is already on disk.
func (r *Reconciler) recordRestoreClonedHere(rdName string, volNum int32, cloned bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	key := restoreSeedKey(rdName, volNum)
	if r.restoreBlankFallback[key] {
		return nil
	}

	if _, known := r.restoreClonedHere[key]; !known {
		r.restoreClonedHere[key] = cloned
	}

	if r.restoreClonedHere[key] {
		return r.writeCloneProofLocked(rdName, volNum)
	}

	return nil
}

// forgetResource drops what this process holds about a resource deleted
// here: its pool, and the restore records of its volumes.
func (r *Reconciler) forgetResource(rdName string, volNums []int32) error {
	r.forgetPool(rdName)

	for _, n := range volNums {
		err := r.forgetRestoreRecord(rdName, n)
		if err != nil {
			return err
		}
	}

	return nil
}

// forgetRestoreRecord drops what this process recorded about restoring a
// volume once that volume is deleted here, so a definition re-created
// under the same name starts clean instead of inheriting a blank fallback
// or a clone that no longer exists, and the peer slots of the metadata
// that went with it.
func (r *Reconciler) forgetRestoreRecord(rdName string, volNum int32) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	err := r.removeCloneProofLocked(rdName, volNum)
	if err != nil {
		return err
	}

	key := restoreSeedKey(rdName, volNum)
	delete(r.restoreBlankFallback, key)
	delete(r.restoreClonedHere, key)
	delete(r.restoreSnapshotMissingTries, key)
	delete(r.metadataSlots, growKey(rdName, volNum))
	delete(r.luksHeaders, growKey(rdName, volNum))
	delete(r.luksUnfitted, growKey(rdName, volNum))

	return nil
}

// bumpRestoreSnapshotMissing increments and returns the consecutive
// "local snapshot still absent" counter for a restore-backed volume
// (Bug 038 defense-in-depth requeue budget — see materializeVolume).
// Keyed by "<resource>/<volNumber>".
func (r *Reconciler) bumpRestoreSnapshotMissing(rdName string, volNum int32) int {
	r.mu.Lock()
	defer r.mu.Unlock()

	key := restoreSeedKey(rdName, volNum)
	r.restoreSnapshotMissingTries[key]++

	return r.restoreSnapshotMissingTries[key]
}

// clearRestoreSnapshotMissing resets the requeue budget for a
// restore-backed volume once the local clone succeeded or the budget
// was conceded to the blank fallback. Keeps the map from growing
// without bound across distinct resources.
func (r *Reconciler) clearRestoreSnapshotMissing(rdName string, volNum int32) {
	r.mu.Lock()
	defer r.mu.Unlock()

	delete(r.restoreSnapshotMissingTries, restoreSeedKey(rdName, volNum))
}

// crossNodeClone is materializeVolume's cross-node fallback branch.
// Fetches the snapshot byte stream from a peer satellite and pipes
// it into the local provider's RecvSnapshot. The provider must
// implement storage.SnapshotShipper — backends that can't ship
// (legacy file driver pre-Phase-11) fall through to a blank create
// so DRBD network resync still has somewhere to drop bytes.
func (r *Reconciler) crossNodeClone(
	ctx context.Context,
	provider storage.Provider,
	target storage.Volume,
	srcRD, snapName string,
	onDisk, resumeReceive bool,
) error {
	shipper, ok := provider.(storage.SnapshotShipper)
	if !ok {
		if resumeReceive {
			return errors.Wrapf(storage.ErrSnapshotReceiveIncomplete, "provider %s cannot resume the receive", provider.Kind())
		}

		// Provider can't receive a shipped snapshot — blank fallback.
		blankErr := r.recordRestoreBlankFallback(target.ResourceName, target.VolumeNumber, true)
		if blankErr != nil {
			return blankErr
		}

		return provider.CreateVolume(ctx, target) //nolint:wrapcheck // caller wraps
	}

	body, peer, err := r.cfg.CrossNodeFetcher.Fetch(ctx, srcRD, snapName, target.VolumeNumber)
	if err != nil {
		if !resumeReceive && errors.Is(err, storage.ErrNotFound) {
			// No peer has the snapshot — DRBD resync is the last
			// resort. Bug 397: blank fallback, this replica holds NO
			// snapshot data, so resolveVolumeSeed must refuse the day0
			// skip and let DRBD SyncTarget the real restored peer.
			blankErr := r.recordRestoreBlankFallback(target.ResourceName, target.VolumeNumber, true)
			if blankErr != nil {
				return blankErr
			}

			return provider.CreateVolume(ctx, target) //nolint:wrapcheck // caller wraps
		}

		return errors.Wrapf(err, "cross-node fetch %s/%s", srcRD, snapName)
	}

	defer func() { _ = body.Close() }()

	err = shipper.RecvSnapshot(ctx, target, storage.Snapshot{ResourceName: srcRD, SnapshotName: snapName}, body)
	if err != nil {
		return errors.Wrapf(err, "recv %s/%s from %s", srcRD, snapName, peer)
	}

	// An unfinished receive overwrites the existing target with snapshot data.
	return r.recordMaterializedRestore(target.ResourceName, target.VolumeNumber, resumeReceive || !onDisk)
}

// recordRestoreBlankFallback stores, for a snapshot-restore-backed volume,
// whether THIS node fell back to a blank CreateVolume (true) because it
// could not materialise the snapshot, or genuinely received the clone
// (false). resolveVolumeSeed reads this within the same reconcile pass to
// decide whether the day0 skip-init-sync seed is safe (Bug 397). Keyed by
// "<resource>/<volNumber>".
//
// A blank fallback stays recorded until the volume is deleted here
// (forgetRestoreRecord): the volume it created is never cloned over
// afterwards, and the provider reports a later restore onto it as done
// because the volume exists. Clearing the record then would seed the empty
// volume as a copy of the snapshot on a pass after the one that created it.
func (r *Reconciler) recordRestoreBlankFallback(rdName string, volNum int32, blank bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	key := restoreSeedKey(rdName, volNum)
	if !blank && r.restoreBlankFallback[key] {
		return nil
	}

	r.restoreBlankFallback[key] = blank
	if blank {
		delete(r.restoreClonedHere, key)

		return r.removeCloneProofLocked(rdName, volNum)
	}

	return nil
}

// isRestoredFromSnapshot reports whether the given (resource, volume) was
// materialised from the snapshot on this node, by a local clone or a
// cross-node receive into a volume that was not on disk before. The proof
// may be the current process's record or the durable StateDir marker left
// by an earlier process. False when nothing is recorded, when the volume
// was already there, or for a blank fallback.
func (r *Reconciler) isRestoredFromSnapshot(rdName string, volNum int32) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	key := restoreSeedKey(rdName, volNum)
	if r.restoreBlankFallback[key] {
		return false
	}

	return r.restoreClonedHere[key] || r.hasCloneProofLocked(rdName, volNum)
}

// restoreSeedKey builds the map key for the blank-fallback table.
func restoreSeedKey(rdName string, volNum int32) string {
	return rdName + "/" + strconv.Itoa(int(volNum))
}

// cloneProofPath is the durable per-volume marker that this node genuinely
// cloned/received the restore source into a volume that was not on disk
// before. It lives beside the other per-resource state files in StateDir.
func (r *Reconciler) cloneProofPath(rdName string, volNum int32) string {
	return filepath.Join(r.cfg.StateDir, fmt.Sprintf("%s_%05d.cloned", rdName, volNum))
}

// The marker and its in-memory record are updated together under r.mu.
func (r *Reconciler) writeCloneProofLocked(rdName string, volNum int32) error {
	if r.cfg.StateDir == "" {
		return nil
	}

	path := r.cloneProofPath(rdName, volNum)

	err := os.WriteFile(path, []byte("cloned\n"), resFilePerm)
	if err != nil {
		return errors.Wrapf(err, "write clone proof marker %s", path)
	}

	return nil
}

func (r *Reconciler) hasCloneProofLocked(rdName string, volNum int32) bool {
	if r.cfg.StateDir == "" {
		return false
	}

	info, err := os.Stat(r.cloneProofPath(rdName, volNum))

	return err == nil && info.Mode().IsRegular()
}

func (r *Reconciler) removeCloneProofLocked(rdName string, volNum int32) error {
	if r.cfg.StateDir == "" {
		return nil
	}

	path := r.cloneProofPath(rdName, volNum)

	err := os.Remove(path)
	if err != nil && !os.IsNotExist(err) {
		return errors.Wrapf(err, "remove clone proof marker %s", path)
	}

	return nil
}

// tearDownRemovedPeers runs `drbdadm del-peer` AND `drbdmeta
// forget-peer` for every peer that was in the previous .res but
// is no longer in the new desired set.
//
// `drbdadm adjust` only adds / reconfigures peers; the kernel's
// connection slot for a dropped peer would otherwise stay alive
// in StandAlone forever. del-peer needs the peer's `on <node>`
// block still in the .res to resolve its node-id, so run it
// BEFORE overwriting the file.
//
// forget-peer clears the peer's per-peer GI / bitmap slot from
// every diskful volume's on-disk metadata block. Without it,
// DRBD-9 v09 metadata keeps the departed peer's slot occupied
// for the lifetime of the resource — after enough node-replace
// cycles the resource exhausts the peer-slot budget
// `drbdadm create-md --max-peers` carved at first activation,
// and the next replica add fails with drbdmeta running out of
// room. Errors on individual forget-peer calls are logged and
// not bubbled up: leaving a stale slot is a slow leak (recoverable
// at any point in the future), while wedging the entire reconcile
// on it would block the convergent steady-state path the dispatcher
// drives. del-peer failures still bubble — those leak a live
// kernel connection, which is a faster correctness issue.
func (r *Reconciler) tearDownRemovedPeers(ctx context.Context, dr *intent.DesiredResource, resPath string, devices map[int32]string) error {
	removed := computeRemovedPeers(resPath, dr, r.cfg.NodeName)
	if len(removed) == 0 {
		return nil
	}

	// Peer-name → node-id from the OLD .res. The desired bag may
	// no longer carry the removed peer's `peer.<name>.node-id`
	// entry (dispatcher already pruned the spec), so the .res
	// file we're about to overwrite is the only stable source.
	peerIDs := extractResFilePeerNodeIDs(resPath)

	for _, peer := range removed {
		err := r.cfg.Adm.DelPeer(ctx, dr.GetName(), peer)
		if err != nil {
			return errors.Wrapf(err, "del-peer %s from %s", peer, dr.GetName())
		}

		// forget-peer reclaims the peer's metadata slot on every
		// volume at once, through the kernel. Skip a peer without a
		// resolvable node-id (.res malformed, or a brand-new resource
		// torn down before its peer ever rendered) and a local replica
		// with no device at all (DISKLESS: no metadata to clean).
		peerID, hasID := peerIDs[peer]
		if !hasID || !anyDevice(devices) {
			continue
		}

		// forget-peer errors are non-fatal: a stale slot leaks one of
		// the peer-slot budget entries but the resource keeps serving
		// I/O, and the next reconcile retries. del-peer errors still
		// bubble (above): those leak a live kernel connection.
		if r.cfg.Adm.ForgetPeer(ctx, dr.GetName(), peerID) != nil {
			r.retryLater(dr.GetName(), bestEffortRetry)
		}
	}

	return nil
}

// tearDownReidentifiedPeers drops the kernel connection to a peer that
// came back under a new node-id: the kernel still knows the node by its
// old one, and new-peer for the new one fails with "name already
// exists" for as long as the old connection is there. tearDownRemovedPeers
// misses this peer, as the node's name never left the .res, and
// drbdadm adjust does too: it matches peers by node-id, and the del-peer
// it schedules for the old one waits on the new-peer that fails.
//
// The old connection goes by node-id, as LINSTOR's satellite removes a
// deleted peer, and its slot is forgotten when the local replica has
// metadata. A peer the controller has not given a node-id yet is left
// alone, and so is a connection that is up: the replica the node-id
// belonged to is gone in the case this handles, so a Connected slot
// under the old id means the ids disagree some other way, and dropping
// it would cut a working peer. A kernel that cannot be read leaves the
// decision to the next pass.
//
// The kernel is read only when the .res last rendered does not already
// name every peer under its node-id, or when the last DRBD apply of the
// resource failed, so a steady resource costs no extra call. The second
// condition keeps the check alive once the .res has been rewritten with
// the new node-id by a pass that could not read the kernel, or by an
// older satellite before an upgrade: the adjust then keeps failing on
// the old connection while the .res already looks current.
func (r *Reconciler) tearDownReidentifiedPeers(ctx context.Context, dr *intent.DesiredResource, resPath string, devices map[int32]string) error {
	if !peerIdentitiesChanged(resPath, dr) && !r.drbdApplyFailed(dr.GetName()) {
		return nil
	}

	slots, err := r.cfg.Adm.Show(ctx, dr.GetName())
	if err != nil || len(slots) == 0 {
		return nil //nolint:nilerr // best-effort: an unreadable kernel retries next pass
	}

	for _, peer := range dr.GetPeers() {
		if peer.NodeID == nil {
			continue
		}

		for name, slot := range slots {
			if !naming.Same(name, peer.Name) || slot.NodeID == *peer.NodeID || slot.ConnectionState == "Connected" {
				continue
			}

			err := r.dropOldConnection(ctx, dr.GetName(), slot.NodeID, anyDevice(devices))
			if err != nil {
				return errors.Wrapf(err, "del-peer %s (node-id %d, now %d) from %s",
					peer.Name, slot.NodeID, *peer.NodeID, dr.GetName())
			}
		}
	}

	return nil
}

// dropOldConnection runs del-peer for nodeID and, when the local replica
// has metadata, forget-peer. As in LINSTOR's satellite, a failed
// del-peer is not an error when forget-peer then succeeds or the kernel
// no longer holds a connection under that node-id: the connection went
// on its own between the read and the call, and drbdsetup answers
// "unknown connection". A failed forget-peer alone is not fatal either;
// a stale slot costs one of the peer-slot entries until a retry.
func (r *Reconciler) dropOldConnection(ctx context.Context, resource string, nodeID int32, withMetadata bool) error {
	delErr := r.cfg.Adm.DelPeerByNodeID(ctx, resource, nodeID)

	forgotten := false

	if withMetadata {
		forgetErr := r.cfg.Adm.ForgetPeer(ctx, resource, nodeID)
		forgotten = forgetErr == nil

		if forgetErr != nil {
			log.FromContext(ctx).Info("forget-peer failed (non-fatal)", "nodeID", nodeID, "err", forgetErr.Error())
		}
	}

	if delErr == nil || forgotten {
		return nil
	}

	slots, err := r.cfg.Adm.Show(ctx, resource)
	if err != nil {
		return errors.Wrap(delErr, "kernel unreadable after the failure")
	}

	for _, slot := range slots {
		if slot.NodeID == nodeID {
			return errors.Wrap(delErr, "connection still present")
		}
	}

	return nil
}

// drbdApplyFailed reports whether the last DRBD apply of resource on
// this satellite failed.
func (r *Reconciler) drbdApplyFailed(resource string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.failedDRBDApply[resource]
}

// recordDRBDApply remembers whether the DRBD apply of resource failed.
func (r *Reconciler) recordDRBDApply(resource string, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if err != nil {
		r.failedDRBDApply[resource] = true

		return
	}

	delete(r.failedDRBDApply, resource)
}

// peerIdentitiesChanged reports a peer the .res at resPath does not
// name under the node-id the desired state gives it, or a .res that
// cannot be read.
func peerIdentitiesChanged(resPath string, dr *intent.DesiredResource) bool {
	rendered := extractResFilePeerNodeIDs(resPath)
	if rendered == nil {
		return true
	}

	for _, peer := range dr.GetPeers() {
		if peer.NodeID == nil {
			continue
		}

		id, ok := renderedNodeID(rendered, peer.Name)
		if !ok || id != *peer.NodeID {
			return true
		}
	}

	return false
}

// renderedNodeID looks a peer up in a parsed .res under any spelling of
// its name.
func renderedNodeID(rendered map[string]int32, peer string) (int32, bool) {
	for name, id := range rendered {
		if naming.Same(name, peer) {
			return id, true
		}
	}

	return 0, false
}

// anyDevice reports whether the local replica has a device for at least
// one volume, so it has metadata a forgotten peer's slot can be cleared in.
func anyDevice(devices map[int32]string) bool {
	for _, device := range devices {
		if device != "" {
			return true
		}
	}

	return false
}

// computeRemovedPeers diffs the previously-rendered .res file against
// the new desired peer set. Returns peer node names that were present
// before but are NOT in the new layout. Empty when the .res file
// doesn't exist (first apply) or when the read fails — we'd rather
// skip the del-peer pass than wedge the reconcile.
func computeRemovedPeers(resPath string, dr *intent.DesiredResource, localNode string) []string {
	body, err := os.ReadFile(resPath)
	if err != nil {
		return nil
	}

	old := extractResFilePeers(string(body))
	if len(old) == 0 {
		return nil
	}

	// The file names a peer as it was rendered then, the intent as its row
	// spells it now; a peer whose spelling changed has not left.
	want := make(map[string]struct{}, len(dr.GetPeers())+1)
	want[naming.Key(localNode)] = struct{}{}

	for _, p := range dr.GetPeerNames() {
		want[naming.Key(p)] = struct{}{}
	}

	var removed []string

	for _, p := range old {
		if _, keep := want[naming.Key(p)]; !keep {
			removed = append(removed, p)
		}
	}

	return removed
}

// extractResFilePeers parses an `on <node> {` block list out of a
// rendered .res file. We don't need a full DRBD parser — only the
// peer node-name set, which writeOnBlock emits as `  on <name> {`.
func extractResFilePeers(body string) []string {
	var peers []string

	for line := range strings.SplitSeq(body, "\n") {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, "on ") {
			continue
		}

		rest := strings.TrimPrefix(trimmed, "on ")

		head, _, ok := strings.Cut(rest, "{")
		if !ok {
			continue
		}

		name := strings.TrimSpace(head)
		if name != "" {
			peers = append(peers, name)
		}
	}

	return peers
}

// extractResFilePeerNodeIDs parses the rendered .res file at
// resPath and returns the peer-name → DRBD-node-id map encoded
// in each `on <node> { ... node-id <N>; ... }` block. Used by
// tearDownRemovedPeers to resolve the node-id for a peer that
// was just dropped from the desired set: `drbdadm del-peer`
// reads node-id from the (still-present) `on <peer>` block, but
// `drbdmeta forget-peer` needs the raw integer, and we'd rather
// pull it from the file we're about to overwrite than guess from
// the desired bag (which the dispatcher may have already pruned).
//
// Missing file / unreadable / malformed block → empty map; the
// caller skips forget-peer for that peer rather than emit a
// bogus --node-id=0 collision against the local slot. Reads via
// os.ReadFile so a transient I/O hiccup degrades to no-op
// instead of wedging the reconcile.
func extractResFilePeerNodeIDs(resPath string) map[string]int32 {
	body, err := os.ReadFile(resPath)
	if err != nil {
		return nil
	}

	out := map[string]int32{}

	var currentPeer string

	for line := range strings.SplitSeq(string(body), "\n") {
		trimmed := strings.TrimSpace(line)

		// Block opener: `on <name> {`. Stash the name; the
		// matching `node-id` line follows within the block.
		if after, ok := strings.CutPrefix(trimmed, "on "); ok {
			rest := after

			head, _, ok := strings.Cut(rest, "{")
			if !ok {
				continue
			}

			currentPeer = strings.TrimSpace(head)

			continue
		}

		// node-id line shape: `node-id <N>;` (writeOnBlock emits
		// it as the second line of every on-block). Match
		// `node-id ` prefix to dodge `<peer>.node-id` style
		// option lines that might appear at the resource top
		// level.
		if currentPeer != "" && strings.HasPrefix(trimmed, "node-id ") {
			rest := strings.TrimPrefix(trimmed, "node-id ")
			rest = strings.TrimSuffix(rest, ";")
			rest = strings.TrimSpace(rest)

			id, parseErr := strconv.ParseInt(rest, 10, 32)
			if parseErr == nil {
				out[currentPeer] = int32(id)
			}

			currentPeer = ""
		}
	}

	return out
}

// stampOwnershipMarker writes an empty `<StateDir>/<rsc>.owned` file
// to claim the kernel slot for blockstor before any drbdadm verb
// runs. The OrphanSweeper uses the marker's presence as a robust
// signal that blockstor provisioned (or attempted to provision) this
// slot — robust even after aggressive cleanup paths wipe the other
// state files (force-strip, satellite crash mid-write, e2e harness
// preflight `rm -f /etc/drbd.d/*.res /etc/drbd.d/*.md-created`).
//
// Bug 432 cascade: without this marker the sweeper would mis-classify
// a force-stripped slot as a foreign (piraeus) coexistence slot
// (Bug 299 guard) and leave the leaked slot in place forever. The
// pinned minor/port then prevented every subsequent RD from reaching
// UpToDate, surfacing as the satellite-utils-smoke + 9-test cascade
// observed in Run 52.
//
// The marker is content-empty (presence is the whole signal),
// removed in DeleteResource together with the rest of the per-
// resource state files. Idempotent: a pre-existing marker from a
// previous reconcile pass is silently re-stamped. Skipped on empty
// StateDir (unit-test fixtures that wire no on-disk state).
func (r *Reconciler) stampOwnershipMarker(name string) error {
	if r.cfg.StateDir == "" {
		return nil
	}

	ownedPath := filepath.Join(r.cfg.StateDir, name+".owned")

	// O_CREATE only — never truncate, never error if it already
	// exists. We don't care about content; presence is the signal.
	f, err := os.OpenFile(ownedPath, os.O_CREATE|os.O_WRONLY, resFilePerm)
	if err != nil {
		return errors.Wrapf(err, "stamp ownership marker %s", ownedPath)
	}

	err = f.Close()
	if err != nil {
		return errors.Wrapf(err, "close ownership marker %s", ownedPath)
	}

	return nil
}

// renderResFile builds and writes the per-node .res file content-
// idempotently. Bug 315 invariant: skips os.WriteFile when the
// rendered body matches what's already on disk so drbdadm's config-
// file-watcher does not see a spurious mtime bump. Pure file op —
// no kernel interaction, no peer probes.
//
// Extracted from applyDRBD so the FSM dispatch path (Phase 11.2.c
// Stage 2) can call the same writer the legacy chain uses without
// forking the apply flow. devices is the volNumber → DevicePath map
// applyStorage produced; buildResFile uses it as the disk path so a
// loopfile-backed volume gets `disk /dev/loopN` rather than the
// LVM-shaped guess.
func (r *Reconciler) renderResFile(ctx context.Context, dr *intent.DesiredResource, devices map[int32]string) error {
	autoDisk := r.autoDiskOptionsForResource(ctx, dr, devices)
	autoVolumeDisk := r.autoDiskOptionsForVolumes(ctx, dr, devices)

	body, dropped, err := buildResFileChecked(dr, r.cfg.NodeName, r.cfg.LocalAddress, devices, autoDisk, autoVolumeDisk, r.optionSchemas(ctx))
	if err != nil {
		return errors.Wrapf(err, "build .res for %s", dr.GetName())
	}

	for _, why := range dropped {
		log.FromContext(ctx).Info("option left out of .res: drbdadm would refuse it",
			"resource", dr.GetName(), "reason", why)
	}

	r.noteDroppedOptions(dr.GetName(), dropped)

	// Bug 432: stamp the ownership marker every time we render
	// `.res`. The marker survives aggressive cleanup paths that
	// wipe `*.res` so the OrphanSweeper can still classify the
	// kernel slot as blockstor-managed and tear it down. Stamped
	// before the content-idempotent body check so a re-stamp also
	// happens on steady-state reconciles where `.res` is unchanged
	// — closing the window between a previous-pass `.owned` wipe
	// (e.g. by harness or operator) and the next change to `.res`.
	err = r.stampOwnershipMarker(dr.GetName())
	if err != nil {
		return err
	}

	resPath := filepath.Join(r.cfg.StateDir, dr.GetName()+".res")

	current, _ := os.ReadFile(resPath)
	if bytes.Equal(current, []byte(body)) {
		return nil
	}

	return r.installResFile(ctx, resPath, body)
}

// ResFileCandidateSuffix names the file a new .res body is checked in
// before it replaces the live one. It must not end in .res: drbd.conf
// includes drbd.d/*.res, and a candidate that matched would be parsed as
// a second definition of the resource by every drbdadm call on the node.
// A candidate outlives its render only when the satellite dies between
// the write and the rename, so the resource's delete and the satellite's
// startup both remove it.
const ResFileCandidateSuffix = ".res.tmp"

// installResFile puts body at resPath only once drbdadm accepts it.
//
// drbdadm parses every .res on the node for any command, so a body it
// cannot read, such as an option this drbd-utils does not know, would
// stop adjust and dump-md for every resource here the moment it landed,
// not just for its own. The body is written beside the live file under a
// name drbdadm does not include, checked with the live file excluded,
// and renamed into place, so a refused body leaves the previous .res,
// and every other resource, as it was. The refusal is this resource's
// error to report.
func (r *Reconciler) installResFile(ctx context.Context, resPath, body string) error {
	candidate := strings.TrimSuffix(resPath, ".res") + ResFileCandidateSuffix

	err := os.WriteFile(candidate, []byte(body), resFilePerm)
	if err != nil {
		return errors.Wrapf(err, "write %s", candidate)
	}

	if r.cfg.Adm != nil {
		err = r.cfg.Adm.CheckResFile(ctx, candidate, resPath)
		if err != nil {
			_ = os.Remove(candidate)

			return errors.Wrapf(err, "new .res for %s not installed", filepath.Base(resPath))
		}
	}

	return errors.Wrapf(os.Rename(candidate, resPath), "install %s", resPath)
}

// removeStaleResFile removes a resource's .res; one that is not there is
// fine.
func removeStaleResFile(path string) error {
	err := os.Remove(path)
	if err != nil && !os.IsNotExist(err) {
		return errors.Wrapf(err, "remove %s", path)
	}

	return nil
}

// applyDRBD renders the .res file from dr's metadata and (re)applies
// it via drbdadm. create-md runs only on first activation (we detect
// "first" by absence of the .res file before this run); diskless
// replicas skip create-md entirely.
//
// devices is the volNumber → DevicePath map applyStorage produced.
// buildResFile uses it as the disk path so a loopfile-backed volume
// gets `disk /dev/loopN` rather than the LVM-shaped guess.
func (r *Reconciler) applyDRBD(ctx context.Context, dr *intent.DesiredResource, diskless bool, devices map[int32]string, resized, cloned bool) error {
	// Bug 79: when the RD has no VolumeDefinitions yet (operator created
	// the RD and Resources before adding any VD), there is no backing
	// volume to bring DRBD up on. Returning early here keeps the
	// .md-created marker absent so a later VD-add reconcile sees
	// firstActivation=true and runs create-md against the now-present
	// backing storage. Without this guard, the empty-volume pass would
	// write the marker (runFirstActivation always writes it, even when
	// CreateMD is a no-op on zero volumes), pin firstActivation=false
	// for the lifetime of the resource, and the late VD would come up
	// with no DRBD metadata — the kernel then reports disk:Diskless
	// while Spec.Flags lacks DISKLESS, surfacing as "Unintentional
	// Diskless" in `linstor r l`.
	//
	// A resource whose last volume was deleted lands here too, with the
	// .res of the volume it had. That file still names the deleted disk
	// and its minor, and `drbdadm adjust` of any resource parses every
	// .res in the directory: once the minor goes to another resource, the
	// stale file refuses that resource's adjust with "conflicting use of
	// device-minor". So it goes; the next volume renders it again.
	if len(dr.GetVolumes()) == 0 {
		return removeStaleResFile(filepath.Join(r.cfg.StateDir, dr.GetName()+".res"))
	}

	resPath := filepath.Join(r.cfg.StateDir, dr.GetName()+".res")
	mdMarkerPath := filepath.Join(r.cfg.StateDir, dr.GetName()+".md-created")

	// Refuse bring-up while the controller has not yet stamped the
	// per-replica Spec identity the satellite depends on: the DRBD
	// node-id (Bug 360) and the skip-init-sync decision (this branch).
	// Both are controller-allocated, append-only Spec fields; seeding /
	// bringing up before they land burns irrecoverable on-disk state
	// (node-id) or deadlocks a fresh deploy with no elected UpToDate
	// winner (skip-init-sync). Folded into one gate so applyDRBD stays
	// under the gocyclo budget — see gateBringUpReadiness for the full
	// rationale of each sub-gate.
	err := r.gateBringUpReadiness(ctx, dr, diskless, mdMarkerPath)
	if err != nil {
		return err
	}

	// Phase 11.2.b shadow: compute the FSM phase + expected action
	// from the current Observation and log it for divergence triage.
	// READ-ONLY: the historical apply path below is unchanged, and
	// the FSM never drives a transition until Phase 11.2.c flips
	// the switch. Probe errors fall through as zero-valued fields
	// inside observeForFsm; no retries, no failures bubble up here.
	r.logFsmShadow(ctx, dr, diskless)

	// tearDownRemovedPeers MUST run before the FSM dispatch block:
	// it reads the OLD .res to resolve node-ids for peers that have
	// departed from the spec, and then issues del-peer / forget-peer
	// for each one. The FSM dispatch's renderResFile preamble (Phase
	// 11.2.c Stage 4 step 1) overwrites .res with the new peer set,
	// so this tear-down step must observe the pre-render state to
	// avoid leaking kernel connections and on-disk GI slots.
	//
	// Bug 432: the `.owned` ownership marker is stamped by
	// renderResFile (called as the FSM dispatch preamble below) on
	// every reconcile pass, so the sweeper can recognise this kernel
	// slot as blockstor-managed even after aggressive cleanup paths
	// (force-strip, harness preflight `rm -f *.res *.md-created`,
	// satellite crash mid-write) have wiped the other state files.
	err = r.tearDownRemovedPeers(ctx, dr, resPath, devices)
	if err != nil {
		return err
	}

	err = r.tearDownReidentifiedPeers(ctx, dr, resPath, devices)
	if err != nil {
		return err
	}

	// Bug 332 (regression of Bug 79): MetadataCreated=True is a per-RD
	// hint but the actual drbdmeta create-md must run per-volume. When
	// `vd c` adds a new volume to an existing RD (operator-observed
	// repro on a 3-replica cluster after vol-0 reached UpToDate), the
	// per-RD Condition is True so the legacy firstActivation predicate
	// flips false — yet the new volume has no on-disk metadata, and
	// the subsequent `drbdadm adjust` would bring it up as kernel
	// disk:Diskless while Spec.Flags lacks DISKLESS (the verbatim
	// "Unintentional Diskless" surface from `linstor r l`). Mirror
	// upstream LINSTOR DrbdLayer.adjustResource: per-volume
	// hasMetaData probe, per-volume createMd for those that lack it.
	//
	// Scope: gate on "this RD is already past first activation"
	// (MetadataCreated Condition / .md-created marker) rather than the
	// OLD .res's `volume N {` block count.
	//
	// BUG-048 (P1, availability): the original `.res`-count gate
	// (hasLateAddedVolume) raced the FSM dispatch's renderResFile preamble.
	// On a concurrent late vd-add the FSM `adjust` of an EARLIER reconcile
	// already re-rendered `.res` to include the new volume's `volume N {`
	// block BEFORE this gate read the file, so hasLateAddedVolume(resPath)
	// flipped FALSE, ensurePerVolumeMetadata was SKIPPED, and the new volume
	// came up via the kernel adjust with NO metadata + NO winner-election GI
	// seed — Inconsistent on every replica, no SyncSource, permanently
	// wedged (~half of concurrent two-VD adds). PR #164 widened the gate to
	// the race-free `dr.GetMetadataCreated()` — but that fires the per-volume
	// pass on EVERY post-activation diskful reconcile.
	//
	// BUG-048 RESIZE DEADLOCK (this fix): even though ensurePerVolumeMetadata
	// only create-md's volumes that lack metadata, it still runs a per-volume
	// `drbdadm dump-md` probe on EVERY volume first — and dump-md is an
	// md_buffer consumer. During a `vd s` resize DRBD holds md_buffer for the
	// whole cluster-wide size change (change_cluster_wide_device_size /
	// drbd_determine_dev_size); a per-reconcile dump-md then perpetually
	// loses the cluster-wide state-change arbitration, the resize never
	// completes, md_buffer is never released, and the resource deadlocks
	// cluster-wide, reboot-proof. The unconditional `GetMetadataCreated()`
	// gate fired this on every reconcile of a converged/resizing RD.
	//
	// Narrow the gate to the race-free, deadlock-safe truth: fire the
	// per-volume metadata pass ONLY when some DESIRED volume is NOT
	// present-and-attached in the kernel (absent entirely, or present but
	// Diskless / no-metadata). A volume that IS attached already has a valid
	// DRBD-9 superblock (the kernel cannot attach a lower disk without one),
	// so dump-md on it is pointless AND is the md_buffer consumer that
	// contends with a resize. This still fires on a genuine late-add (the new
	// volume is unattached → BUG-048 #164 / the pre-rendered-.res test
	// preserved) and on a re-attach, but skips a converged steady-state and a
	// resize-in-flight (every desired volume attached) → no dump-md → no
	// md_buffer contention. Skipped on diskless replicas (no lower disk to
	// stamp) and on the diskless→diskful flip path (Bug 319 owns that
	// re-stamp).
	if r.shouldEnsurePerVolumeMetadata(ctx, dr, diskless) {
		err = r.ensurePerVolumeMetadata(ctx, dr, devices, diskless)
		if err != nil {
			return err
		}
	}

	// Phase 11.2.c Stage 3d: shadow-dispatch every FSM action. Each
	// helper is content-idempotent — the legacy chain below will
	// re-run the same logic later in this Apply pass and detect that
	// the state already matches. The fsmShadowAgreeCount metric tags
	// each FSM-dispatched action with `:fsm-dispatched` so production
	// dashboards can prove every gate is FSM-reachable end-to-end.
	// Stage 4 will retire the legacy chain once the metric shows
	// every transition has been FSM-dispatched in steady state for
	// a full burnin window.
	//
	// Phase 11.2.c Stage 4 step 1: the FSM dispatch path now owns
	// renderResFile (legacy unconditional call below has been
	// retired). dispatchFsmAction invokes renderResFile as a preamble
	// for every action that consumes .res (createMd, up, adjust,
	// adjustSkipDisk), and the ActionRenderRes arm continues to
	// handle the cold-start PhaseUnprovisioned case.
	// Bug 360 self-heal + FSM shadow-dispatch. Extracted into
	// healAndDispatchFsm so applyDRBD stays under the gocyclo budget;
	// the self-heal MUST run before the dispatch (it `down`s a slot
	// whose kernel my-id diverged from the allocated id so the
	// dispatch's renderResFile-preamble + up reloads the correct id).
	err = r.healAndDispatchFsm(ctx, dr, diskless, devices)
	if err != nil {
		return err
	}

	// firstActivation is "did create-md succeed previously?" —
	// Phase 11.3 Stage 1 derives this from the
	// `MetadataCreated=True` Status Condition on the parent
	// Resource CRD (carried into the apply chain via
	// dr.MetadataCreated). The on-disk `.md-created` marker is a
	// belt-and-braces fallback for the migration window: if the
	// Condition is absent but the marker file is present (cluster
	// upgraded from a pre-11.3 build, Condition not yet
	// backfilled), firstActivation still flips false so we don't
	// re-run create-md on a metadata block that already exists.
	//
	// We can't gate on the .res-file existence alone: a previous
	// reconcile that wrote the .res but failed `drbdadm create-md`
	// (e.g. .res had a stale conflicting node-id from a race that
	// later got fixed) would otherwise report firstActivation=false
	// on every subsequent attempt → create-md is skipped → adjust
	// reports "No valid meta data found" forever.
	_, statErr := os.Stat(mdMarkerPath)
	firstActivation := !dr.GetMetadataCreated() && os.IsNotExist(statErr)

	// Phase 11.2.c Stage 4 step 1: legacy r.renderResFile call retired.
	// Why: the FSM shadow-dispatch above now owns renderRes — it
	// observes Phase==Unprovisioned (cold start) and dispatches
	// r.renderResFile through ActionRenderRes, and for every later
	// phase (MetadataPending / MetadataReady / Running) the dispatch
	// runs renderResFile as a preamble inside dispatchFsmAction
	// before the phase-specific action. The helper's Bug-315 content-
	// idempotent write guarantees no churn on converged state.
	// Removing the duplicate call here drops the idempotent
	// stat+compare overhead one Apply pass spent twice. Other
	// transitions (createMd, up, adjust) still run their legacy path
	// below; those legacy gates retire one-by-one in step 2-4.

	// Bug 319 (root-cause fix for Bug 303): probe BEFORE any bring-up
	// verbs whether the local kernel slot is `disk:Diskless client:yes`
	// (intentional diskless) on a Spec that has flipped to diskful
	// (`linstor r td --migrate-from`, `linstor r td --diskful`). The
	// upstream LINSTOR pattern (`DrbdLayer.createMetaData` → `drbdadm
	// adjust`) initialises metadata BEFORE every adjust and lets adjust
	// cross the diskless→diskful boundary via drbd-utils' compare_volume
	// (kern->disk=="none" + conf->disk="<path>" schedules attach_cmd).
	//
	// Match that pattern here: when the kernel reports a Diskless
	// volume and Spec is now diskful, re-enter the create-md path on
	// the now-present lower disk REGARDLESS of the .md-created marker.
	// The previous Bug 303 workaround (explicit `drbdadm attach` AFTER
	// adjust) papered over the missing create-md re-entry; removing it
	// in favour of the upstream-aligned pipeline.
	diskfulFlip := r.isDisklessToDiskfulFlip(ctx, dr, diskless)

	// Auto-promote (primary --force + auto-mkfs) and GI-seed are
	// gated on firstActivation: a Spec flag flip from diskless to
	// diskful is NOT a fresh activation — peers are already UpToDate,
	// so a primary --force here would regenerate the local Current
	// UUID out from under the cluster, and a GI-seed would corrupt
	// the in-flight handshake. Suppress firstActivation on the flip
	// so `ensureMetadata` skips GI-seed and `finishDRBDApply` skips
	// the auto-promote chain.
	//
	// Bug 356: the "peers are already UpToDate" assumption breaks for
	// the solo-replica case — a single-replica RD with one DISKLESS
	// peer that gets toggled to diskful has zero peers in the
	// desired list, so there is no peer UUID to inherit and no
	// in-flight handshake to corrupt. Without the auto-promote, DRBD
	// sits in Inconsistent forever (no sync source). Re-enable
	// firstActivation when diskfulFlip happens against an empty peer
	// set so runAutoPromote runs `drbdadm primary --force` and the
	// lone diskful slot transitions Inconsistent → UpToDate. Mirrors
	// upstream LINSTOR's `DrbdLayer.adjustResource` force-primary
	// unconditional on the mkfs path (peers may not be reachable
	// yet; --force is safe under quorum=majority on a 1-node cluster).
	soloDiskfulFlip := diskfulFlip && len(dr.GetPeerNames()) == 0
	effectiveFirstActivation := firstActivation && (!diskfulFlip || soloDiskfulFlip)

	// Phase 11.2.c Stage 3a: fresh-replica first-activation routes
	// through the dedicated createMetadata helper so Stage 3b can
	// FSM-shadow-dispatch it (mirror of the renderResFile shadow
	// landed in Stage 2). The diskless→diskful flip case (Bug 319)
	// stays on the historical ensureMetadata(..., false) call —
	// re-stamping metadata WITHOUT the fresh-replica GI-seed, since
	// the kernel slot is already handshaken via the diskless path.
	// Behaviour identical to the previous single ensureMetadata
	// branch parameterised by effectiveFirstActivation.
	err = r.maybeStampMetadata(ctx, dr, devices, mdMarkerPath, diskless, firstActivation, diskfulFlip)
	if err != nil {
		return err
	}

	err = r.runApplyDRBDVerb(ctx, dr, effectiveFirstActivation, diskfulFlip)
	if err != nil {
		return err
	}

	return r.finishDRBDApply(ctx, dr, diskless, effectiveFirstActivation, resized, cloned, devices)
}

// healAndDispatchFsm runs the Bug 360 my-node-id self-heal and then
// the FSM shadow-dispatch for one Apply pass. Order matters: the
// self-heal `down`s a kernel slot whose burned-in my-id diverged from
// the controller-allocated id, and the dispatch's renderResFile
// preamble + `up` then reloads the slot with the correct id. Pulled
// out of applyDRBD so the orchestrator stays under the gocyclo budget.
func (r *Reconciler) healAndDispatchFsm(ctx context.Context, dr *intent.DesiredResource, diskless bool, devices map[int32]string) error {
	err := r.reconcileKernelMyNodeID(ctx, dr)
	if err != nil {
		return err
	}

	obs := r.observeForFsm(ctx, dr, diskless)

	phase := ObservePhase(obs)

	next := NextTransition(phase, obs)
	if next == nil {
		return nil
	}

	err = r.dispatchFsmAction(ctx, dr, devices, next.Action, obs)
	if err != nil {
		return errors.Wrapf(err, "fsm dispatch %s", next.Action)
	}

	fsmShadowAgreeCount.Add(next.Action+":fsm-dispatched", 1)

	return nil
}

// reconcileKernelMyNodeID is the Bug 360 self-heal: if the kernel
// already owns a slot for this resource whose my-node-id differs from
// the desired local node-id (the controller-allocated
// Status.DRBDNodeID rendered into dr's DrbdOptions["node-id"]), tear
// the slot down with `drbdsetup down` so the bring-up path below
// re-`up`s it with the correct my-id.
//
// Why a full down+up: DRBD burns the local node-id into kernel state
// at `new-resource`/`drbdadm up` time and provides NO way to rewrite
// a loaded resource's OWN my-id - `drbdadm adjust` only reconciles
// peers and disks, never the local id. A slot stuck at the wrong
// my-id (typically 0, leaked from a pre-allocation first-activation
// render) issues `new-peer <rd> 0 --_name=<peer-with-id-0>` on every
// adjust and dies with `peer node id cannot be my own node id`
// (exit 10) indefinitely. Down+up is the only recovery.
//
// Bounded + idempotent:
//   - desired id unparseable -> skip (defer to the allocation gate;
//     never act on a guess).
//   - kernel slot absent (KernelMyNodeID -> ok=false) -> skip; first
//     `up` will load the correct id directly.
//   - kernel my-id == desired -> no-op (steady state, every reconcile).
//   - mismatch -> single `drbdsetup down`; the FSM dispatch that runs
//     immediately after re-renders .res and `up`s with the right id.
//     A `down` failure is fatal to this Apply pass (return err) so the
//     next reconcile retries rather than proceeding to a doomed adjust.
func (r *Reconciler) reconcileKernelMyNodeID(ctx context.Context, dr *intent.DesiredResource) error {
	desiredID, err := strconv.Atoi(dr.GetDrbdOptions()["node-id"])
	if err != nil {
		// Why: no resolvable desired id (pre-allocation / malformed
		// DesiredResource). The controller-side allocation gate owns
		// blocking that case; here we just decline to act on a guess.
		return nil //nolint:nilerr // unresolved desired id ⇒ decline to act; allocation gate owns this case
	}

	kernelID, ok := r.cfg.Adm.KernelMyNodeID(ctx, dr.GetName())
	if !ok {
		// Kernel has no slot yet (or status unparseable) - the bring-up
		// path will `up` with the correct id directly; nothing to heal.
		return nil
	}

	if int(kernelID) == desiredID {
		return nil
	}

	log.FromContext(ctx).Info("kernel node-id differs from the allocated one, recreating the DRBD slot",
		"resource", dr.GetName(),
		"kernelMyNodeID", kernelID,
		"desiredNodeID", desiredID)

	err = r.cfg.Adm.Down(ctx, dr.GetName())
	if err != nil {
		return errors.Wrapf(err, "recreate DRBD slot: drbdadm down %s (kernel node-id %d, allocated %d)",
			dr.GetName(), kernelID, desiredID)
	}

	return nil
}

// finishDRBDApply runs the post-adjust steps: pickup-time resize and
// the first-activation auto-primary seed. Extracted from applyDRBD so
// the orchestrator stays under the project's gocyclo budget.
//
// Bug 319: an earlier revision called `drbdadm attach` here for the
// diskless→diskful flip (Bug 303 workaround). That step is gone —
// `ensureMetadata` now runs create-md on the new lower disk BEFORE
// adjust, and drbd-utils' compare_volume schedules attach_cmd
// automatically when kern->disk=="none" but conf->disk points at a
// real path. Matches upstream LINSTOR's DrbdLayer pipeline.
func (r *Reconciler) finishDRBDApply(ctx context.Context, dr *intent.DesiredResource, diskless, firstActivation, resized, cloned bool, devices map[int32]string) error {
	// A demote this satellite still owes the replica from an earlier
	// auto-promote goes first: every promote below owes its own.
	err := r.retryPendingDemote(ctx, dr.GetName())
	if err != nil {
		return err
	}

	if resized {
		err = r.resizeToDefinition(ctx, dr)
		if err != nil {
			return err
		}
	}

	// Every promote below makes the local disk the source. A restored
	// volume with no copy of the snapshot here must not become one.
	missing := r.volumesMissingRestoredData(ctx, dr, diskless)
	if len(missing) > 0 {
		return r.holdPromotes(ctx, dr, missing, resized)
	}

	// Force-primary trigger: only when the RD-prop `auto-primary` is
	// set (controller-initiated seed for fresh replicas).
	//
	// Do NOT auto-promote on clone. Local clone (zfs clone / lvcreate
	// -s / cp --reflink) copies the source's DRBD metadata byte-for-
	// byte, so every clone replica starts with the same Current UUID.
	// Running `drbdadm primary --force` on each replica regenerates
	// the Current UUID independently per node → peers see divergent
	// UUIDs on first handshake → split-brain (StandAlone).
	autoPrimaryReplica := !diskless &&
		dr.GetDrbdOptions()["auto-primary"] == drbdBoolPropTrue
	autoPromote := firstActivation && autoPrimaryReplica
	_ = cloned

	if autoPromote && !r.shouldForcePromote(ctx, dr) {
		// Bug 342 force-promote gate fired: the kernel probe saw a
		// connected peer-disk in UpToDate/Consistent/Outdated.
		//
		// BUG-028: that probe cannot tell an EMPTY day0 skip-initial-sync
		// sibling (both fresh diskful replicas reach Connected+UpToDate at
		// the shared day0 GI within ~2s, BEFORE the elected winner gets
		// here) from a real data-bearing peer. Blindly returning here
		// silently skipped the first-activation mkfs, latched
		// firstActivation=false, and an external promoter (drbd-reactor
		// RWX path) then bumped the current-UUID past day0 without
		// writing data → the controller false-latched RD.Spec.Initialized
		// → the dispatcher dropped auto-primary → the Bug-311 retry was
		// permanently dead → "Bad magic number in super-block" forever.
		//
		// day0EmptyMkfsBypass re-checks with day0-aware evidence: ONLY
		// when the controller-persisted SkipInitialSync says this is a
		// genuinely-fresh generation, no peer is a proven data holder,
		// every local volume still sits at the deterministic day0 GI
		// (kernel-truth: a Connected+UpToDate peer necessarily shares the
		// local current-UUID, so day0 here proves every connected peer is
		// a never-written day0 sibling too), and no volume carries a
		// filesystem signature, do we fall through to the promote+mkfs.
		if !r.day0EmptyMkfsBypass(ctx, dr, devices) {
			// Genuine data-bearing peer (or any evidence is missing —
			// conservative): SKIP `drbdadm primary --force`. The fresh
			// replica stays Inconsistent and SyncTargets from the peer
			// (full resync, data-safe). Returning here also skips the
			// mkfs-retry below — correct, since the replica adopts the
			// peer's filesystem via the resync rather than formatting
			// locally.
			return nil
		}

		log.FromContext(ctx).Info("force-promote veto bypassed — every connected peer is a day0-empty sibling, proceeding to first-activation mkfs",
			"resource", dr.GetName())
	}

	// Reaching UpToDate no longer depends on this promote. The elected
	// winner already declared itself Consistent+UpToDate via the
	// `drbdmeta set-gi` seed (seedInitialGI's case-B winner slot), so
	// the kernel comes up UpToDate from metadata alone. `primary
	// --force` is now PURELY an mkfs concern: we promote only when the
	// RD requests a filesystem (and quorum may not be satisfiable yet
	// because peers haven't connected), run mkfs, then demote
	// immediately. When no filesystem is requested we skip the promote
	// entirely — which is exactly what avoids the old bug, where
	// `primary --force` minted a fresh current-UUID that diverged from
	// the day0 bitmap-base the peers carry, flipping them to SyncTarget
	// for a full initial sync even on empty thin/ZFS volumes.
	if autoPromote && needsMkfs(dr) {
		err := r.runAutoPromote(ctx, dr)
		if err != nil {
			return err
		}
	}

	// Bug 311: the auto-mkfs path used to live ONLY inside
	// runAutoPromote (above), wedged between `drbdadm primary --force`
	// and `drbdadm secondary`. That coupling meant any transient
	// failure in the promote/demote dance — primary --force racing the
	// initial-sync handshake, secondary racing an in-flight Open —
	// left `.mkfs.done` unwritten while `.md-created` persisted, so the
	// next reconcile saw firstActivation=false, skipped the whole
	// auto-promote branch, and mkfs never ran again. piraeus' NFS-
	// ganesha multi-volume RD (RWX PVC, two VDs, `FileSystem/Type=ext4`
	// on the RD) reproduced this every time: the resource bound but
	// `/dev/drbd/by-res/<pvc>/1` had no filesystem and ganesha's
	// `mount-recovery@<pvc>.service` failed with `fsck.ext2: Bad magic
	// number in super-block`.
	//
	// The retry path runs ONLY when firstActivation has already
	// happened (so we never double-promote a healthy fresh replica)
	// AND the `.mkfs.done` marker is still missing AND the RD asks
	// for a filesystem. It re-enters runAutoPromote which is
	// idempotent: primary --force on an already-Primary slot is a
	// kernel no-op, `runAutoMkfs` blkid-probes each device and skips
	// volumes that already carry a filesystem, and `secondary`
	// matches the regular post-mkfs demote. Once every diskful
	// volume passes the blkid probe (either freshly-mkfs'd here or
	// already populated from a previous attempt), runAutoMkfs writes
	// the marker and this branch becomes a no-op for the rest of the
	// resource's life.
	//
	// BUG-028: the retry can no longer depend SOLELY on
	// autoPrimaryReplica. When the false RD.Spec.Initialized latch fires
	// (an external promoter bumped the current-UUID past day0 without
	// writing data), the dispatcher stops stamping `auto-primary` and the
	// autoPrimaryReplica-only gate left this retry permanently dead on a
	// volume that NEVER got a filesystem. latchFreeMkfsRetryAllowed
	// re-enables the retry from first principles instead: deterministic
	// lowest-diskful-node-id winner, kernel state safe for a promote (all
	// replicas Secondary + lock-step UpToDate — retried later when a
	// foreign Primary such as drbd-reactor briefly holds the device), and
	// an actual filesystem-absence probe on every local volume.
	if r.shouldRetryAutoMkfs(ctx, dr, autoPromote, autoPrimaryReplica, diskless, devices) {
		err := r.runAutoPromote(ctx, dr)
		if err != nil {
			return err
		}
	}

	// NOTE: observeExistingFilesystem helper is intentionally NOT
	// called here. The original intent (close the ~28 Hz hot loop on
	// RDs whose filesystem the satellite never formatted itself —
	// NFS-Ganesha RWX PVCs, etc.) regressed DRBD bring-up convergence
	// across multiple recovery scenarios when wired into
	// finishDRBDApply: probing the device via blkid (and even
	// gating-probes via `drbdsetup status`) on every reconcile during
	// the bring-up window stalled the apply path long enough for
	// upstream e2e timeouts to fire. The helper + StampFilesystemObserved
	// stamper remain in the package as the API surface for a follow-up
	// that wires the stamp from the observer event path (after the
	// kernel reports an established+UpToDate frame), which does not
	// race the per-RD apply lane.

	// Steady-state promote self-heals — run after the firstActivation
	// promote so a wedged replica still converges. Folded into one helper
	// so finishDRBDApply stays under the gocyclo budget. `resized` gates the
	// BUG-048 late-add self-heals OUT for this pass (resize-deadlock guard).
	return r.maybePromoteSelfHeals(ctx, dr, diskless, autoPromote, autoPrimaryReplica, resized)
}

// resizeToDefinition is the pickup-time resize: the storage layer was just
// grown, drbdadm resize tells the kernel to extend the replicated device to
// match. Adjust on its own won't do this — only resize re-reads
// the lower disk's size.
//
// U48 (P1): `drbdadm resize` is fanned out to DISKFUL replicas
// ONLY. The gate is `resized`, which applyStorageIfDiskful pins to
// false for diskless replicas (they short-circuit before the
// storage-grow probe and never set resized=true). So this block is
// structurally unreachable on a diskless / TieBreaker peer — exactly
// the upstream LINSTOR footgun where `drbdadm resize` was issued on a
// diskless node and the kernel rejected it ("requires a local disk"),
// wedging the volume mid-resize. The diskless peer's internal size
// view catches up for free via the connection handshake once a
// diskful peer resizes; it does NOT need a local `drbdadm resize`.
// Pinned by TestApplyDisklessReplicaSkipsResizeFanout.
func (r *Reconciler) resizeToDefinition(ctx context.Context, dr *intent.DesiredResource) error {
	if !r.deviceShortOfDefinition(ctx, dr) {
		return nil
	}

	// Bug 395 (P1, data integrity): gate `--assume-clean` on whether
	// the backing provider zero-fills the grown region. For thick
	// `LVM` (non-zero-fill) we MUST omit `--assume-clean` so DRBD
	// marks the grown region out-of-sync and resyncs it from the
	// UpToDate source — otherwise replicas silently disagree on
	// [old_size, new_size) (recycled VG extents differ per node).
	// This block only runs on diskful replicas (see U48 note above),
	// so resizeAssumeClean always has a real provider to interrogate.
	assumeClean := r.resizeAssumeClean(dr)

	err := r.cfg.Adm.Resize(ctx, dr.GetName(), assumeClean)
	if err != nil {
		return errors.Wrapf(err, "resize %s", dr.GetName())
	}

	return nil
}

// ErrNoRestoredCopy is returned when a volume was restored from a snapshot and
// neither this replica nor any other holds the snapshot's data.
var ErrNoRestoredCopy = errors.New("no replica holds the data of the snapshot this volume was restored from")

// volumesMissingRestoredData lists the volumes restored from a snapshot whose
// local disk is blank: this node did not clone or receive the snapshot, and
// DRBD has not copied the volume from a peer yet. resolveVolumeSeed refuses
// them a seed; `primary --force` and a minted generation would declare them
// UpToDate just the same.
func (r *Reconciler) volumesMissingRestoredData(ctx context.Context, dr *intent.DesiredResource, diskless bool) []int32 {
	if diskless || r.cfg.Adm == nil {
		return nil
	}

	var missing []int32

	for _, vol := range dr.GetVolumes() {
		num := vol.GetVolumeNumber()

		if !vol.GetRestored() || r.isRestoredFromSnapshot(dr.GetName(), num) ||
			r.cfg.Adm.LocalVolumeUpToDate(ctx, dr.GetName(), num) {
			continue
		}

		missing = append(missing, num)
	}

	return missing
}

// holdPromotes is what is left of the post-adjust steps while a restored
// volume is blank here. A peer that has the data, or may have it once it
// connects, fills the volume, and the next pass goes on as usual. If every
// peer is connected and none has it, nothing ever will, and the apply says so
// instead of leaving the volume Inconsistent with no reason given.
func (r *Reconciler) holdPromotes(ctx context.Context, dr *intent.DesiredResource, missing []int32, resizing bool) error {
	for _, num := range missing {
		if r.cfg.Adm.NoReplicaHoldsVolume(ctx, dr.GetName(), num) {
			return errors.Wrapf(ErrNoRestoredCopy, "%s/%d", dr.GetName(), num)
		}
	}

	log.FromContext(ctx).Info("restored volume is blank here, waiting for a peer that holds the data",
		"resource", dr.GetName(), "volumes", missing)

	if resizing {
		return nil
	}

	return r.maybeKickLateAddResync(ctx, dr, false)
}

// maybePromoteSelfHeals runs the steady-state force-primary / resync self-
// heals in order: the Bug 366 recovery-promote (a fresh RD whose late replica
// wedged Inconsistent with a data-bearing peer and no Primary), the BUG-048
// late-add promote + resync-kick, and the solo-promote (a lone, peerless
// diskful replica wedged below UpToDate after a diskless→diskful toggle). All
// read live kernel state and are self-limiting. Extracted from finishDRBDApply
// to keep that function under the gocyclo budget.
//
// `resizing` is true when THIS reconcile pass just issued a `drbdadm resize`
// (pickup-time `vd s`). The BUG-048 late-add self-heals are gated OUT in that
// case as a resize-deadlock guard: their kernel-truth probes only act on an
// Inconsistent volume and would already veto a normal converged resize (the
// volume stays UpToDate while only the grown region resyncs), but the
// cluster-wide size change can transiently dip a volume below UpToDate, and
// the heals' recovery actions (MintLateAddSource = disconnect +
// new-current-uuid --clear-bitmap + adjust; InvalidateVolume) are exactly the
// cluster-wide state-change / md_buffer operations that contend with DRBD's
// in-flight change_cluster_wide_device_size and reintroduce the BUG-048
// reboot-proof deadlock. A genuine late-add wedge is recovered on the very
// next non-resize reconcile.
func (r *Reconciler) maybePromoteSelfHeals(ctx context.Context, dr *intent.DesiredResource, diskless, autoPromote, autoPrimaryReplica, resizing bool) error {
	// Bug 366 recovery-promote self-heal — re-arm the auto-primary seed
	// when a fresh RD wedged with the late replica stuck Inconsistent and
	// no Primary anywhere. See maybeRecoveryPromote for the full why.
	err := r.maybeRecoveryPromote(ctx, dr, autoPromote, autoPrimaryReplica)
	if err != nil {
		return err
	}

	// BUG-048 late-add-promote self-heal — drive a late-added volume that
	// wedged Inconsistent on EVERY diskful replica (no SyncSource, no peer
	// holds data) to UpToDate. Distinct from maybeRecoveryPromote: that
	// path needs the local already-UpToDate + the dispatcher's
	// auto-primary, BOTH false for a late-add to an initialized RD. See
	// maybeLateAddPromote / Adm.NeedsLateAddPromote. Skipped during a resize
	// (see `resizing` note above).
	if !resizing {
		err = r.maybeLateAddPromote(ctx, dr, diskless)
		if err != nil {
			return err
		}

		// BUG-048 late-add resync-kick self-heal — unstick a late-added
		// volume whose resync EXISTS but wedged in a paused/bitmap-exchange
		// state that never advances (the ≥3-replica concurrent-add
		// convergence wedge: a SyncSource is elected but its resync sits
		// PausedSyncS/resync-suspended:dependency while partner peers wait in
		// WFBitMapT/resync-suspended:peer, or one peer reaches UpToDate while
		// a second stalls WFBitMapT/Outdated forever). Distinct from
		// maybeLateAddPromote: that mints a source when NONE exists; this
		// re-handshakes an EXISTING-but-stalled resync via disconnect+adjust.
		// See maybeKickLateAddResync / Adm.NeedsLateAddResyncKick. Skipped
		// during a resize (see `resizing` note above).
		err = r.maybeKickLateAddResync(ctx, dr, diskless)
		if err != nil {
			return err
		}
	}

	// Solo diskless→diskful toggle self-heal — force-promote a lone,
	// peerless diskful replica wedged below UpToDate. See maybeSoloPromote
	// for the full why (the auto-primary suppression × offline-safety
	// seed-refusal interaction that strands an initialized-RD last copy).
	return r.maybeSoloPromote(ctx, dr, diskless)
}

// maybeSoloPromote force-primaries a lone, peerless diskful replica that
// is wedged below UpToDate so it can become the authoritative copy. It is
// the self-heal for the solo diskless→diskful toggle (r-full Phase 6:
// `r td -s <pool>` on the last/only replica of an initialized RD).
//
// Why a separate path from the firstActivation auto-promote and from
// maybeRecoveryPromote:
//
//   - the firstActivation auto-promote only fires when the dispatcher
//     stamped `auto-primary`, which it suppresses on an INITIALIZED RD
//     (the respawn-StandAlone fix) and which races the diskless→diskful
//     flag-strip on a fresh RD — so the lone toggled replica frequently
//     gets no auto-primary at all;
//   - even when auto-primary IS set, the promote runs only when the RD
//     requests a filesystem (`needsMkfs`) — a plain block RD with no
//     filesystem never promotes;
//   - maybeRecoveryPromote (Bug 366) requires the local to be ALREADY
//     UpToDate and a PEER to be Inconsistent — the inverse of the solo
//     wedge (local Inconsistent, zero peers).
//
// Zero connections alone does not make a replica the only copy: a
// replica syncing from a peer loses its connections the moment that
// peer is deleted, and is then Inconsistent precisely because the data
// lives elsewhere. So the promote is held to the case where no other
// copy can exist, the closest blockstor gets to LINSTOR, which forces
// primary only on the replica it designates for a new definition's
// initial sync. All of these must hold:
//
//   - no desired peer, no diskful replica on any other node in any
//     state (deactivated, being deleted, unallocated), no peer known to
//     hold data (soloByDesire);
//   - neither the replica nor its definition is being deleted;
//   - this satellite created the replica's metadata while all of the
//     above already held, and no peer has appeared since (bornSolo);
//   - the kernel agrees: NeedsSoloPromote sees zero connections, a
//     diskful local below UpToDate and no Primary.
//
// For the toggled lone replica the operator's explicit toggle to
// diskful IS the instruction to make this the authoritative copy, and
// no other copy exists to diverge from. runAutoPromote (primary --force
// → optional mkfs → secondary) flips the lone slot Inconsistent →
// UpToDate. The predicate stops holding once that happens, so the
// self-heal is self-limiting.
//
// Throttled via recoveryPromoteDue (shared with the Bug 366 path): the
// promote churns kernel state and re-triggers this reconcile; firing on
// every pass would hot-loop. A still-genuine wedge gets a fresh nudge
// once the window elapses. Skipped for diskless replicas (no disk to
// promote) and when Adm is unwired (storage-only unit tests).
func (r *Reconciler) maybeSoloPromote(ctx context.Context, dr *intent.DesiredResource, diskless bool) error {
	if diskless || r.cfg.Adm == nil {
		return nil
	}

	// Apply has already dropped the solo-birth record of a replica that
	// is not alone by desire.
	if !soloByDesire(dr) {
		return nil
	}

	// LINSTOR forces primary only on the replica it designated for the
	// initial sync of a brand-new definition, and never on one it is
	// deleting. Losing every peer to a delete is the intended end state
	// of that delete, not a wedge to repair.
	if dr.GetDeleting() {
		return nil
	}

	// Only a replica whose metadata this satellite created while no other
	// diskful replica existed can be the only copy there ever was. One
	// that was syncing from a peer which then went (deleted, evacuated,
	// forced out) is Inconsistent because the data is elsewhere: forcing
	// it Primary would declare a partial copy UpToDate.
	if !r.bornSolo(dr.GetName()) {
		return nil
	}

	if !r.cfg.Adm.NeedsSoloPromote(ctx, dr.GetName()) {
		return nil
	}

	if !r.recoveryPromoteDue(dr.GetName()) {
		return nil
	}

	log.FromContext(ctx).Info("solo-promote: force-primary on lone peerless diskful replica wedged below UpToDate",
		"resource", dr.GetName())

	err := r.runAutoPromote(ctx, dr)
	if err != nil {
		return err
	}

	// One shot, like LINSTOR's createPrimary: the replica is UpToDate
	// now, and any later drop below UpToDate comes from a peer that
	// holds the data.
	return r.forgetSoloBirth(dr.GetName())
}

// bornSoloSuffix names the state file that records a replica whose
// metadata this satellite created while the definition had no other
// diskful replica and no peer. It is the only kind of replica
// maybeSoloPromote may force Primary: nothing else ever held its data.
// It lives next to `.md-created` and goes with it on DeleteResource.
const bornSoloSuffix = ".born-solo"

// soloByDesire reports whether the desired state leaves this replica
// the definition's only copy: no desired peer, no diskful replica on any
// other node in any state, and no peer known to hold data.
func soloByDesire(dr *intent.DesiredResource) bool {
	return len(dr.GetPeerNames()) == 0 && !dr.GetOtherDiskfulReplica() && !dr.GetPeerHasData()
}

// recordSoloBirth runs when create-md is about to write fresh metadata
// for this replica. It records the birth as solo when the desired state
// has no other copy, and clears any earlier record otherwise. Without a
// state dir nothing is recorded, and the solo-promote stays off.
func (r *Reconciler) recordSoloBirth(dr *intent.DesiredResource) error {
	if r.cfg.StateDir == "" {
		return nil
	}

	if !soloByDesire(dr) || dr.GetDeleting() {
		return r.forgetSoloBirth(dr.GetName())
	}

	path := filepath.Join(r.cfg.StateDir, dr.GetName()+bornSoloSuffix)

	err := os.WriteFile(path, nil, resFilePerm)
	if err != nil {
		return errors.Wrapf(err, "write %s", path)
	}

	return nil
}

// bornSolo reports whether recordSoloBirth left a record for name.
// Conservative: no state dir or an unreadable one reads as "not solo".
func (r *Reconciler) bornSolo(name string) bool {
	if r.cfg.StateDir == "" {
		return false
	}

	_, err := os.Stat(filepath.Join(r.cfg.StateDir, name+bornSoloSuffix))

	return err == nil
}

// forgetSoloBirthUnlessAlone drops the solo-birth record of a replica
// that has a desired peer or a diskful replica elsewhere.
func (r *Reconciler) forgetSoloBirthUnlessAlone(dr *intent.DesiredResource) error {
	if soloByDesire(dr) {
		return nil
	}

	return r.forgetSoloBirth(dr.GetName())
}

// forgetSoloBirth drops the solo-birth record of name: once a peer, or
// a diskful replica elsewhere, has appeared, that peer may hold data
// this replica lacks, and once the promote has run it has done its one
// job. A failed remove is returned, so the apply fails rather than
// carry on with a record that should be gone.
func (r *Reconciler) forgetSoloBirth(name string) error {
	if r.cfg.StateDir == "" {
		return nil
	}

	path := filepath.Join(r.cfg.StateDir, name+bornSoloSuffix)

	err := os.Remove(path)
	if err != nil && !os.IsNotExist(err) {
		return errors.Wrapf(err, "remove %s", path)
	}

	return nil
}

// resizeAssumeClean decides whether the pickup-time `drbdadm resize`
// may pass `--assume-clean` (skip resync of the grown region) for this
// resource (Bug 395, P1 data integrity).
//
// `--assume-clean` is sound ONLY when every diskful volume's backing
// provider zero-fills the grown region [old_size, new_size) — i.e. the
// grown bytes are deterministically zero on every replica. Classic
// thick `LVM` does NOT (recycled VG extents differ per node), so for it
// we return false and let DRBD mark the grown region out-of-sync and
// resync it from the UpToDate source.
//
// A provider that does not implement storage.ResizeZeroFiller is
// treated as non-zero-fill (the safe default → return false). A volume
// whose pool is unknown to this satellite (e.g. a diskless replica with
// no StoragePool, or a historical pool after a rename) is skipped: it
// has no local backing disk to mark dirty, and the diskful peers'
// reconcilers drive the cluster-wide resync decision. With no diskful
// volume on this node the helper returns true (the notify-only resize
// has nothing local to resync).
func (r *Reconciler) resizeAssumeClean(dr *intent.DesiredResource) bool {
	for _, vol := range dr.GetVolumes() {
		pool := vol.GetStoragePool()
		if pool == "" {
			continue
		}

		provider, ok := r.provider(pool)
		if !ok {
			continue
		}

		zf, ok := provider.(storage.ResizeZeroFiller)
		if !ok || !zf.ResizeZeroFills() {
			// Non-zero-fill (or capability not declared): the grown
			// region must be resynced — omit `--assume-clean`.
			return false
		}
	}

	return true
}

// maybeRecoveryPromote re-arms the auto-primary seed on a steady-state
// reconcile to unstick a fresh RD whose initial sync wedged (Bug 366).
//
// Why: a brand-new 3-diskful RD reaches all-UpToDate via two mechanisms
// BOTH gated on "a data-bearing diskful peer exists" (anyDiskfulPeerHasData
// / PeerHasData): the day0 skip-initial-sync GI seed and the lowest-node-id
// seed-primary election. When the three first-activation reconciles stagger,
// the replicas that seed first flip UpToDate; that flips the gate true for
// the LATE replica, which then (a) declines its own day0 seed → comes up
// Inconsistent, and (b) vetoes the seed-primary election → NO replica is
// ever promoted Primary. With no Primary the late replica's resync stalls
// (dual SyncSource collide into resync-suspended:peer, done:0.00) and it
// sits Inconsistent forever (~2 in 7 cold creates pre-fix).
//
// The one-shot first-activation autoPromote can never recover this —
// firstActivation has latched false by the time the wedge is observable. So
// this re-arms the SAME auto-primary action, modelled on the
// needsAutoMkfsRetry re-entry (same runAutoPromote promote→mkfs→demote
// lifecycle). NeedsRecoveryPromote reads live drbdsetup status (not latched
// flags) and fires ONLY when: the local replica is diskful+UpToDate, at
// least one diskful peer is Inconsistent, NO replica anywhere is Primary,
// and this node holds the lowest my-node-id among the UpToDate diskful
// replicas — so EXACTLY ONE deterministic node promotes (no split-brain).
// runAutoPromote then makes this node the authoritative SyncSource, driving
// the stalled Inconsistent peer to UpToDate. Data-safe: every replica shares
// the synthetic day0 Current-UUID, so primary --force mints no unrelated
// UUID. Bounded / self-limiting: once the peer reaches UpToDate the predicate
// no longer holds, so it cannot re-fire. We deliberately do NOT route through
// shouldForcePromote — its AnyConnectedPeerHasData veto is exactly what
// wedged us (a peer IS UpToDate by now); NeedsRecoveryPromote is the correct,
// narrower gate for this state.
func (r *Reconciler) maybeRecoveryPromote(ctx context.Context, dr *intent.DesiredResource, autoPromote, autoPrimaryReplica bool) error {
	if autoPromote || !autoPrimaryReplica || !r.cfg.Adm.NeedsRecoveryPromote(ctx, dr.GetName()) {
		return nil
	}

	// Throttle: runAutoPromote churns kernel state (promote → mkfs →
	// demote) which re-triggers this reconcile while the predicate
	// still holds mid-resync. Firing on every such reconcile hot-loops
	// at several Hz and starves the SyncTarget. Skip if we already
	// promoted this resource within recoveryPromoteThrottle — the
	// kernel resync the previous promote kicked off needs time to make
	// progress, and a still-genuine wedge gets a fresh nudge once the
	// window elapses.
	if !r.recoveryPromoteDue(dr.GetName()) {
		return nil
	}

	log.FromContext(ctx).Info("re-arming auto-primary to unstick a stalled initial sync",
		"resource", dr.GetName())

	return r.runAutoPromote(ctx, dr)
}

// maybeLateAddPromote is the BUG-048 self-heal for a late-added volume
// that wedged Inconsistent on EVERY diskful replica with no SyncSource.
//
// Why it cannot reuse maybeRecoveryPromote: that path is gated on the
// dispatcher's `auto-primary` (autoPrimaryReplica), which is suppressed
// on an INITIALIZED RD — and a late `vd c` ALWAYS lands on an
// initialized RD. Its kernel-truth predicate (NeedsRecoveryPromote) also
// requires the local replica to be already UpToDate; in this wedge the
// local late-added volume is itself Inconsistent. So neither the gate
// nor the predicate can ever fire for the late-add wedge.
//
// NeedsLateAddPromote is the dedicated kernel-truth gate: it fires ONLY
// when a local diskful volume is Inconsistent, NO connected peer holds
// committed data for it (so there is no real SyncSource to wait for),
// no replica is Primary, and this node is the deterministic lowest
// node-id — so exactly one node mints the source and it is data-safe
// (every replica shares the volume's day0 current-UUID and is equally
// empty, so the minted UpToDate copy loses nothing; the Inconsistent peers
// SyncTarget from it). Self-limiting: once the peers converge the predicate
// stops holding.
//
// How the source is minted: NOT `drbdadm primary --force`. The kernel
// REJECTS that with "(-16) Disk state is lower than outdated" whenever any
// volume of the resource is Inconsistent (stand-observed: the old promote
// retried every throttle window and never took — the wedge persisted on all
// replicas). Instead MintLateAddSource disconnects, runs the per-volume
// `drbdsetup new-current-uuid --clear-bitmap <minor>` (the same skip-init
// path DRBD uses to mark a fresh volume UpToDate), and reconnects — so the
// Inconsistent peers SyncTarget from the freshly-UpToDate local volumes.
//
// NOT gated on autoPromote/autoPrimaryReplica by design — those are
// exactly what is missing on the late-add path. It IS gated on the same
// recoveryPromoteThrottle so a still-converging resync isn't churned by
// repeated mints. Skipped on diskless replicas (no disk to mint) and when
// Adm is unwired (storage-only unit tests).
func (r *Reconciler) maybeLateAddPromote(ctx context.Context, dr *intent.DesiredResource, diskless bool) error {
	if diskless || r.cfg.Adm == nil {
		return nil
	}

	if !r.cfg.Adm.NeedsLateAddPromote(ctx, dr.GetName()) {
		return nil
	}

	if !r.recoveryPromoteDue(dr.GetName()) {
		return nil
	}

	log.FromContext(ctx).Info("late-add-promote: mint UpToDate source (disconnect + new-current-uuid --clear-bitmap + reconnect) for a late-added volume wedged Inconsistent on every replica",
		"resource", dr.GetName())

	minors, err := r.cfg.Adm.MintLateAddSource(ctx, dr.GetName())
	if err != nil {
		return errors.Wrapf(err, "late-add-promote mint source %s", dr.GetName())
	}

	log.FromContext(ctx).Info("late-add-promote: minted UpToDate source",
		"resource", dr.GetName(), "minors", minors)

	return nil
}

// maybeKickLateAddResync is the BUG-048 self-heal for a late-added volume
// whose resync EXISTS but wedged in a paused / bitmap-exchange state that
// never advances — the ≥3-replica concurrent late-add convergence wedge.
//
// Two stand-observed signatures it unsticks (both on the last
// concurrently-added volume of a 3-diskful RD, oos frozen at full / a
// peer stuck below UpToDate forever):
//
//   - partial stall: one peer reaches UpToDate (a real SyncSource), but
//     THIS replica stays WFBitMapT / Outdated / Inconsistent and never
//     finalises — the source fed another peer but not us.
//   - dependency deadlock (post-promote): once maybeLateAddPromote
//     force-primaries the lowest-id node to UpToDate, the remaining
//     Inconsistent replicas have an UpToDate peer but their resync stays
//     paused (resync-suspended:dependency) and never advances.
//
// Why neither promote self-heal covers it: maybeLateAddPromote fires only
// when NO peer holds data and the volume is Inconsistent on EVERY replica
// (it mints a source); here an UpToDate peer EXISTS but the local resync
// is latched. maybeRecoveryPromote needs the local already-UpToDate.
//
// Why `invalidate` and not a connection re-handshake: every replica of a
// fresh late-added volume shares the day0 current-UUID, so disconnect+
// reconnect reads "same generation ⇒ no resync needed" and abandons the
// dirty bitmap — a WORSE wedge (verified on-stand: connection went
// StandAlone / Established with out-of-sync frozen). `drbdadm invalidate
// <res>/<vol>` instead discards the empty, non-authoritative LOCAL copy of
// that one volume and forces a full SyncTarget FROM the UpToDate peer.
//
// LateAddResyncKickVolumes is the kernel-truth gate: it returns the local
// volumes below UpToDate that have a connected UpToDate peer (the
// SyncTarget source) and are not already being actively pulled — ONLY when
// no replica is Primary, the RD is past day0, and every peer is Connected.
// Each returned volume is invalidated locally. Data-safe (only a
// non-authoritative local copy is discarded, and only when an UpToDate
// peer exists to re-pull from) and self-limiting (once a volume reaches
// UpToDate it no longer qualifies). A 45s stall-dwell ensures only a
// GENUINELY frozen resync is invalidated, never the normal transient
// volume-resync serialization. Throttled via the shared
// recoveryPromoteThrottle. Skipped on diskless replicas (no local copy to
// invalidate) and when Adm is unwired (storage-only tests).
func (r *Reconciler) maybeKickLateAddResync(ctx context.Context, dr *intent.DesiredResource, diskless bool) error {
	if diskless || r.cfg.Adm == nil {
		return nil
	}

	volumes := r.cfg.Adm.LateAddResyncKickVolumes(ctx, dr.GetName())
	if len(volumes) == 0 {
		// Not stalled (or converged): clear any pending dwell so a future
		// transient stall starts its window fresh.
		r.clearLateAddStall(dr.GetName())

		return nil
	}

	// Dwell gate: only invalidate once the stall has PERSISTED beyond
	// lateAddStallDwell, so the normal transient volume-resync
	// serialization (a few seconds of PausedSync*/dependency while a
	// sibling volume finishes) is never disrupted — only a genuinely
	// frozen resync is.
	if !r.lateAddStallDwellElapsed(dr.GetName()) {
		return nil
	}

	if !r.recoveryPromoteDue(dr.GetName()) {
		return nil
	}

	// Invalidate ONE volume per kick (the lowest-numbered stalled one).
	// DRBD serialises resyncs per connection, so invalidating every stalled
	// volume at once would re-create the very dependency-serialization that
	// wedges — vol-N's invalidate would sit PausedSyncT/dependency behind
	// vol-(N-1)'s and, looking stalled, get re-invalidated and flap. One at
	// a time lets each invalidated volume's resync run (and back off the
	// kick via peerDeviceResyncInProgress) before the next reconcile picks
	// up the next straggler. volumes is built in ascending volume order by
	// the kernel device scan.
	vol := volumes[0]

	log.FromContext(ctx).Info("late-add resync-kick: invalidate locally to re-pull a stalled late-added volume from its UpToDate peer",
		"resource", dr.GetName(), "volume", vol)

	return errors.Wrapf(r.cfg.Adm.InvalidateVolume(ctx, dr.GetName(), vol),
		"late-add resync-kick invalidate %s/%d", dr.GetName(), vol)
}

// lateAddStallDwellElapsed records the first time a resource was observed
// with a stalled late-add resync and reports whether the stall has now
// persisted at least lateAddStallDwell. The first observation stamps the
// timestamp and returns false (start the window); a later observation
// returns true once the window has elapsed. Serialised by r.mu.
func (r *Reconciler) lateAddStallDwellElapsed(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := time.Now()

	first, ok := r.firstLateAddStallAt[name]
	if !ok {
		r.firstLateAddStallAt[name] = now
		r.retryLaterLocked(name, lateAddStallDwell)

		return false
	}

	if left := lateAddStallDwell - now.Sub(first); left > 0 {
		r.retryLaterLocked(name, left)

		return false
	}

	return true
}

// clearLateAddStall drops the recorded stall start for a resource, so a
// transient stall that cleared restarts its dwell window from scratch the
// next time one is observed. Serialised by r.mu.
func (r *Reconciler) clearLateAddStall(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	delete(r.firstLateAddStallAt, name)
}

// recoveryPromoteDue reports whether enough time has elapsed since this
// node last fired a recovery-promote for `name` to fire another, and
// records the fire time when it returns true. Serialised by r.mu so
// concurrent reconciles of the same resource can't both pass the gate.
func (r *Reconciler) recoveryPromoteDue(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := time.Now()
	if last, ok := r.lastRecoveryPromoteAt[name]; ok && now.Sub(last) < recoveryPromoteThrottle {
		// The recovery is still wanted; it is only too soon for it.
		r.retryLaterLocked(name, recoveryPromoteThrottle-now.Sub(last))

		return false
	}

	r.lastRecoveryPromoteAt[name] = now

	return true
}

// needsAutoMkfsRetry probes whether an auto-primary replica must
// re-enter the promote-mkfs-demote chain on a steady-state reconcile.
// Returns true only when (a) the RD asks for a filesystem
// (`FileSystem/Type` prop set), (b) the `.mkfs.done` marker is
// absent, and (c) the satellite has both an Exec wrapper and a
// StateDir wired (production always does; tests that omit them
// disable auto-mkfs entirely, matching the runAutoMkfs no-Exec branch).
//
// The marker file is the same one `runAutoMkfs` drops after every
// volume reaches a filesystem (either by mkfs or by adopting an
// existing one via blkid). Reading the marker here is a cheap
// fs.Stat — cheaper than re-running blkid on every volume just to
// decide whether we need to do anything at all.
func (r *Reconciler) needsAutoMkfsRetry(dr *intent.DesiredResource) bool {
	if !needsMkfs(dr) {
		return false
	}

	if r.cfg.Exec == nil || r.cfg.StateDir == "" {
		return false
	}

	// Phase 11.3 Stage 2: Condition first. When the dispatcher
	// observed `FilesystemFormatted=True` on the Resource CRD, the
	// auto-mkfs path has already finished for every diskful volume
	// — no retry needed even if the file marker happened to be
	// removed (host rebuild, operator `rm`). The per-volume blkid
	// probe inside runAutoMkfs stays as the double-mkfs safety net,
	// so a stale Condition cannot cause data loss; this read is a
	// hot-path stat-skip.
	if dr.GetFilesystemFormatted() {
		return false
	}

	// Belt-and-braces file fallback: pre-11.3-Stage-2 clusters
	// have populated `.mkfs.done` markers but no Condition stamped
	// until the next reconcile.
	markerPath := filepath.Join(r.cfg.StateDir, dr.GetName()+".mkfs.done")
	_, err := os.Stat(markerPath)

	return os.IsNotExist(err)
}

// shouldRetryAutoMkfs is the Bug-311 mkfs-retry predicate (see the
// finishDRBDApply call-site comment for the full history): re-enter the
// promote→mkfs→demote dance on a steady-state reconcile when the
// first-activation mkfs never finished. The replica must be diskful and
// past its first activation, the marker/Condition must be absent
// (needsAutoMkfsRetry), and the node must be authorised either by the
// dispatcher's auto-primary election or — BUG-028 — by the latch-free
// evidence chain (latchFreeMkfsRetryAllowed) when the false
// RD.Spec.Initialized latch killed that election.
func (r *Reconciler) shouldRetryAutoMkfs(ctx context.Context, dr *intent.DesiredResource, autoPromote, autoPrimaryReplica, diskless bool, devices map[int32]string) bool {
	if autoPromote || diskless || !r.needsAutoMkfsRetry(dr) {
		return false
	}

	return autoPrimaryReplica || r.latchFreeMkfsRetryAllowed(ctx, dr, devices)
}

// day0EmptyMkfsBypass is the BUG-028 narrow escape hatch from the Bug
// 342 force-promote veto. The veto's kernel probe (peer-disk UpToDate/
// Consistent/Outdated) is the right conservative default, but it cannot
// distinguish a real data-bearing peer from an EMPTY day0
// skip-initial-sync sibling: both fresh diskful replicas of a
// skip-seeded RD reach Connected+UpToDate at the SHARED deterministic
// day0 current-UUID within seconds — often before the elected
// mkfs winner reaches finishDRBDApply. Honouring the veto there
// silently dropped the one-and-only first-activation mkfs.
//
// Returns true ONLY when every signal proves "all connected peers are
// day0-empty siblings of the same never-initialized generation" (belt
// and braces, all four must hold):
//
//  1. The RD asks for a filesystem and the satellite can run mkfs at
//     all (needsMkfs + Exec wired) — otherwise the bypass is moot.
//  2. The controller-persisted Spec.SkipInitialSync is explicitly true:
//     the OFFLINE-SAFE proof this replica was born into a genuinely-
//     fresh, never-initialized RD generation (relocate / migrate /
//     extra-replica destinations are stamped false and never bypass).
//  3. Kernel coverage of the whole configured replica set
//     (Adm.Day0SiblingSetConnected): no Primary anywhere, local
//     UpToDate, every connected peer-device UpToDate/Diskless, and any
//     not-yet-handshaken peer is an intentional diskless witness. An
//     un-handshaken DISKFUL peer (potential offline data holder)
//     refuses. NOTE this deliberately supersedes the dispatcher's
//     CRD-level PeerHasData: that flag treats an UpToDate day0 sibling
//     whose CurrentGI backfill has not landed yet as data-bearing
//     (correct for the re-computed seed gates, but a FALSE positive
//     here would permanently cost the one-shot first-activation mkfs).
//     Every state PeerHasData correctly protects is still refused by
//     this kernel check plus the GI proof below.
//  4. Kernel/metadata truth per volume: the LOCAL current-UUID still
//     equals the deterministic day0 GI. DRBD only lets two replicas
//     sit Connected+UpToDate when they are in the same data
//     generation, so local==day0 proves every connected UpToDate peer
//     — exactly the ones that fired the veto — is at day0 too, i.e. a
//     never-written sibling. A real data holder mints a runtime UUID
//     that cannot collide with day0 (2^-64), so this discriminator is
//     exact. AND the volume's backing device carries no filesystem
//     signature (blkid probe; the DRBD device itself is unopenable
//     while Secondary, and with internal metadata the backing device
//     exposes the same data bytes at offset 0).
//
// Any probe failure, missing device path, or unknown GI refuses the
// bypass — the veto then stands and behaviour is exactly pre-BUG-028
// (skip promote, full-resync path). That keeps the relocate /
// respawn-StandAlone protections of Bug 342/356 intact: this function
// can only ever ADD an mkfs on a provably day0-empty generation, never
// remove a veto protecting real data.
//
// KNOWN RESIDUAL AMBIGUITY (pre-existing, inherited, not widened): a
// volume whose entire write history happened while ALL peers were
// connected never advances its current-UUID past day0 (DRBD only
// mints on promote/write with an absent/weak peer). A respawned
// replica joining such a data-bearing-but-day0 survivor is
// indistinguishable from a fresh day0 sibling by GI bookkeeping —
// this is the SAME ambiguity resolveVolumeSeed documents for the
// day0 seed path and the same shape the pre-existing Bug-311 retry
// (auto-primary + absent marker, NO kernel veto at all) already had.
// In every production auto-mkfs topology (RWX ganesha) a diskless
// tiebreaker is part of the set, so the first consumer promote mints
// a new UUID (weak_nodes != 0, observed on the stand), the RD
// latches Initialized, the respawned replica is stamped
// SkipInitialSync=false, and condition 2 above refuses the bypass.
// Only a hand-built no-witness FileSystem/Type RD whose data never
// saw a degraded write retains the ambiguity — accepted and
// documented rather than "solved" with a heuristic that would
// reintroduce the BUG-028 wedge.
func (r *Reconciler) day0EmptyMkfsBypass(ctx context.Context, dr *intent.DesiredResource, devices map[int32]string) bool {
	if !needsMkfs(dr) || r.cfg.Exec == nil {
		return false
	}

	if skip := dr.GetSkipInitialSync(); skip == nil || !*skip {
		return false
	}

	if !r.cfg.Adm.Day0SiblingSetConnected(ctx, dr.GetName(), disklessPeerSet(dr)) {
		return false
	}

	return r.allVolumesDay0Empty(ctx, dr, devices)
}

// disklessPeerSet collects the configured peers the dispatcher marked
// as intentional diskless witnesses (`peer.<name>.diskless=true` in
// the wire DrbdOptions). Consumed by the day0 bypass coverage probe to
// tolerate a witness whose connection has not handshaken yet — it
// carries no data by construction, so it cannot be a data holder the
// bypass must wait for.
func disklessPeerSet(dr *intent.DesiredResource) map[string]bool {
	opts := dr.GetDrbdOptions()

	out := make(map[string]bool)

	for _, peer := range dr.GetPeerNames() {
		if opts["peer."+peer+".diskless"] == drbdBoolPropTrue {
			out[peer] = true
		}
	}

	return out
}

// allVolumesDay0Empty reports whether EVERY desired volume of dr still
// sits at the deterministic day0 current-UUID in its on-disk DRBD
// metadata AND carries no filesystem signature on its backing device.
// Conservative: any missing device path, drbdmeta/blkid probe failure,
// or non-day0 GI returns false. See day0EmptyMkfsBypass for why this
// is the exact "all connected peers are day0-empty siblings" proof.
func (r *Reconciler) allVolumesDay0Empty(ctx context.Context, dr *intent.DesiredResource, devices map[int32]string) bool {
	for _, vol := range dr.GetVolumes() {
		device := devices[vol.GetVolumeNumber()]
		if device == "" {
			return false
		}

		gi, err := r.cfg.Adm.CurrentGI(ctx, dr.GetName(), vol.GetVolumeNumber(), device)
		if err != nil || gi == "" {
			return false
		}

		if !strings.EqualFold(gi, day0GiFor(dr.GetName(), vol.GetVolumeNumber())) {
			return false
		}

		// The backing probe, NOT deviceHasFilesystem: a plain blkid on
		// an internal-metadata backing device stops at the DRBD
		// superblock at its tail. Only a probe that saw no filesystem
		// at all lets the bypass through; Unknown refuses.
		if r.probeBackingFilesystem(ctx, device) != filesystemAbsent {
			return false
		}
	}

	return true
}

// latchFreeMkfsRetryAllowed is the BUG-028 replacement evidence for the
// Bug-311 mkfs retry when the dispatcher no longer stamps
// `auto-primary`. The dispatcher's election is gated on
// !RD.Spec.Initialized, and that latch can fire FALSELY on a volume
// that never received its filesystem: an external promoter
// (drbd-reactor's RWX promote→mount-fail→demote loop) bumps the DRBD
// current-UUID past day0 WITHOUT writing data, the controller reads
// "UpToDate diskful with CurrentGI != day0" as proven data, latches
// Initialized=true, and the auto-primary-only retry gate goes
// permanently dead. This helper re-derives the retry permission from
// first principles instead of the (unprovable-here) latch:
//
//   - This node is the DETERMINISTIC retry winner: lowest diskful
//     node-id among itself and its configured peers — the same
//     election rule the dispatcher uses — so at most ONE node ever
//     re-enters the promote→mkfs→demote dance.
//   - Kernel state is promote-safe (Adm.SafeForMkfsRetryPromote): the
//     local replica is Secondary with every volume UpToDate, no
//     replica anywhere is Primary (a foreign Primary — drbd-reactor
//     mid-cycle — simply defers the retry to a later reconcile, when
//     it has demoted again), and every connected peer-device is
//     UpToDate or an intentional Diskless witness. An UNKNOWN /
//     disconnected diskful peer vetoes: it could be an offline data
//     holder, and `primary --force` against it is the Bug 342 wedge.
//     Conversely all-UpToDate-while-Connected proves every replica is
//     in the SAME data generation as the local one, so the promote
//     mints nothing unrelated and the mkfs writes replicate to peers
//     that are by construction bit-identical to the local volume.
//   - This replica was born empty here: its persisted
//     Spec.SkipInitialSync is true, the controller's offline-safe
//     record that it was created into a never-initialized RD
//     generation, so its DRBD metadata and its bytes both started out
//     as blockstor's own blank. A replica adopted from another storage
//     controller (linstor-migrate stamps false on every replica),
//     created into an already-initialized RD (relocate, extra
//     replica), or not yet stamped (nil) refuses: its volume holds
//     data blockstor never wrote, formatted or not, and the missing
//     `.mkfs.done` marker says nothing about it (issue #265). This is
//     the signal that tells such a volume apart: DRBD metadata on the
//     backing device does not, since every blockstor volume has it.
//   - Every local volume's backing device was probed and none is
//     Unknown, and at least one has NO filesystem at all
//     (probeBackingFilesystem, a `blkid -p` without the DRBD prober,
//     which sees below the DRBD superblock). Real data in the mkfs
//     context means a filesystem (the RD requests FileSystem/Type;
//     consumers only ever write through it), so a volume missing one
//     both proves the retry is still needed and that there is nothing
//     to destroy there; volumes that DO carry a filesystem are adopted
//     untouched by runAutoMkfs's post-promote blkid probe on the
//     replicated device (the Bug 311 partial-mkfs shape). A volume the probe
//     cannot read refuses the whole retry: the promote covers every
//     volume of the resource.
//   - Throttled through recoveryPromoteDue (shared with the Bug 366
//     recovery-promote): the promote→demote dance churns kernel state
//     and may race the external promoter's own cycle; one nudge per
//     throttle window is enough and keeps the reconcile loop cold.
//
// Callers must have already checked needsAutoMkfsRetry (marker and
// Condition absent) so the probes below only ever run on a resource
// that is genuinely missing its filesystem marker — never in steady
// state.
func (r *Reconciler) latchFreeMkfsRetryAllowed(ctx context.Context, dr *intent.DesiredResource, devices map[int32]string) bool {
	if !bornEmptyReplica(dr) {
		return false
	}

	if !r.isLowestDiskfulNodeID(dr) {
		return false
	}

	if !r.cfg.Adm.SafeForMkfsRetryPromote(ctx, dr.GetName()) {
		return false
	}

	if !r.backingProvablyLacksFilesystem(ctx, dr, devices) {
		return false
	}

	// Consume the throttle slot LAST so a pass vetoed by a foreign
	// Primary / probe failure does not burn the window — the retry
	// must land in the very next clear gap of the external promoter's
	// cycle. Probe overhead while a candidate stays unconverged is
	// bounded by the controller's steady-state requeue cadence, and
	// this branch only runs at all on the rare initialized-RD-without-
	// filesystem shape (auto-primary replicas short-circuit before it).
	if !r.recoveryPromoteDue(dr.GetName()) {
		return false
	}

	log.FromContext(ctx).Info("latch-free mkfs retry — no auto-primary election but a volume provably lacks its filesystem, re-entering promote+mkfs+demote",
		"resource", dr.GetName())

	return true
}

// bornEmptyReplica reports whether the controller recorded this replica
// as created into a never-initialized RD generation
// (Spec.SkipInitialSync=true). See latchFreeMkfsRetryAllowed for why
// nothing else may be promoted for a filesystem retry.
func bornEmptyReplica(dr *intent.DesiredResource) bool {
	skip := dr.GetSkipInitialSync()

	return skip != nil && *skip
}

// backingProvablyLacksFilesystem is the per-volume half of
// latchFreeMkfsRetryAllowed: true when no volume's backing probe is
// Unknown and at least one volume has no filesystem. A volume without
// a device path has nothing to probe and nothing a promote could
// format, so it is skipped.
func (r *Reconciler) backingProvablyLacksFilesystem(ctx context.Context, dr *intent.DesiredResource, devices map[int32]string) bool {
	anyVolumeNeedsMkfs := false

	for _, vol := range dr.GetVolumes() {
		device := devices[vol.GetVolumeNumber()]
		if device == "" {
			continue
		}

		switch r.probeBackingFilesystem(ctx, device) {
		case filesystemAbsent:
			anyVolumeNeedsMkfs = true
		case filesystemPresent:
		case filesystemUnknown:
			return false
		}
	}

	return anyVolumeNeedsMkfs
}

// isLowestDiskfulNodeID replicates the dispatcher's mkfs-winner
// election on the satellite side from the wire DrbdOptions: true when
// the LOCAL node-id is resolved and is strictly the lowest among the
// local node and every configured non-diskless peer. Missing /
// unparsable local id refuses (conservative — an unresolved identity
// must never promote); a peer with a missing id is treated as diskful
// id-unknown and also refuses, since the election would be ambiguous.
func (r *Reconciler) isLowestDiskfulNodeID(dr *intent.DesiredResource) bool {
	opts := dr.GetDrbdOptions()

	selfID, err := strconv.Atoi(opts["node-id"])
	if err != nil {
		return false
	}

	for _, peer := range dr.GetPeerNames() {
		if opts["peer."+peer+".diskless"] == drbdBoolPropTrue {
			continue
		}

		peerID, peerErr := strconv.Atoi(opts["peer."+peer+".node-id"])
		if peerErr != nil || peerID < selfID {
			return false
		}
	}

	return true
}

// isDisklessToDiskfulFlip probes whether the local kernel slot is
// currently `disk:Diskless client:yes` (intentional diskless) on a
// Resource whose Spec has flipped to diskful (`linstor r td
// --migrate-from`, `linstor r td --diskful`).
//
// Bug 319: this is the trigger for re-entering the create-md path
// on a flag flip even when the satellite's .md-created marker is
// already present (the previous diskless apply may not have written
// it, but it may also have been written by a prior diskful incarnation
// of the same name — we must re-stamp metadata on the newly-carved
// lower disk either way). Upstream LINSTOR's DrbdLayer always runs
// createMetaData before adjust on every reconcile pass; drb-utils'
// compare_volume then schedules attach_cmd via the
// kern->disk=="none" + conf->disk="<path>" diff. Matching that flow
// is what makes the explicit Bug 303 `drbdadm attach` unnecessary.
//
// Probe BEFORE any bring-up verbs run because adjust / CreateMD /
// etc may shift kernel state mid-flight and we'd lose the signal.
// Errors fall through to false: a netlink hiccup shouldn't strand
// the apply chain, and the next reconcile pass (driven by Status
// updates / events2) will retry the probe.
//
// Returns false when:
//   - the spec is still diskless (no boundary crossing),
//   - the kernel slot isn't loaded (the bring-up path will Up the
//     resource with the new .res, which DOES attach the disk
//     because new-resource sees a disk path),
//   - the kernel slot is loaded with no Diskless volume (already
//     diskful — re-running create-md would be a HasMD-gated no-op
//     but we skip the probe to avoid the shell-out cost).
func (r *Reconciler) isDisklessToDiskfulFlip(ctx context.Context, dr *intent.DesiredResource, diskless bool) bool {
	if diskless {
		return false
	}

	loaded, err := r.cfg.Adm.IsLoaded(ctx, dr.GetName())
	if err != nil || !loaded {
		return false
	}

	disklessVol, err := r.cfg.Adm.HasDisklessVolume(ctx, dr.GetName())
	if err != nil {
		return false
	}

	return disklessVol
}

// hasUnattachedDesiredVolume reports whether some DESIRED volume of dr is
// NOT present-and-attached in the kernel — i.e. a volume that genuinely
// still needs DRBD-9 metadata (absent from the kernel device list entirely,
// or present but Diskless / mid-transition / no-metadata). It is the gate
// for ensurePerVolumeMetadata's per-volume `drbdadm dump-md` + create-md +
// winner-seed pass.
//
// BUG-048 resize deadlock (this fix): a volume that IS attached already has
// a valid DRBD-9 superblock (the kernel cannot attach a lower disk without
// one), so dump-md on it is pointless — and dump-md is an md_buffer consumer
// that, fired on every post-activation reconcile by PR #164's
// `GetMetadataCreated()` gate, contends with an in-flight `vd s` resize's
// cluster-wide md_buffer hold and deadlocks the cluster reboot-proof. Firing
// the pass ONLY when a desired volume is still unattached:
//   - preserves BUG-048 #164: a genuine late-add volume is unattached (or
//     comes up Diskless without metadata) → the pass fires → it gets
//     create-md + the winner-election seed → converges;
//   - skips a converged steady-state and a resize-in-flight (every desired
//     volume attached, just resyncing the grown region) → no dump-md → no
//     md_buffer contention → no deadlock.
//
// Conservative toward FIRING (fail-toward-correctness): AttachedVolumes
// returns an empty set on any probe/parse failure AND when the kernel slot
// is not loaded yet (cold start / transient down window). An empty set means
// "nothing is known-attached", so every desired volume looks unattached and
// the (idempotent, HasMD-gated) pass runs — exactly the pre-#164 behaviour.
// The deadlock-relevant skip only happens once the kernel positively reports
// every desired volume attached, which is precisely the converged/resizing
// state where dump-md must NOT run.
func (r *Reconciler) hasUnattachedDesiredVolume(ctx context.Context, dr *intent.DesiredResource) bool {
	attached := r.cfg.Adm.AttachedVolumes(ctx, dr.GetName())

	for _, vol := range dr.GetVolumes() {
		if _, ok := attached[vol.GetVolumeNumber()]; !ok {
			return true
		}
	}

	return false
}

// shouldEnsurePerVolumeMetadata gates the per-volume create-md + winner-seed
// pass (ensurePerVolumeMetadata). It fires only for a diskful replica of an
// RD that is past first activation (MetadataCreated) which still has a
// genuinely-unattached desired volume (hasUnattachedDesiredVolume — the
// BUG-048 resize-deadlock guard that keeps the md_buffer-consuming dump-md
// off a converged / resizing RD), excluding the diskless→diskful flip path
// (Bug 319 owns that re-stamp). Extracted from applyDRBD so the gate's
// reasoning lives in one place and applyDRBD stays under the gocyclo budget.
func (r *Reconciler) shouldEnsurePerVolumeMetadata(ctx context.Context, dr *intent.DesiredResource, diskless bool) bool {
	return !diskless &&
		dr.GetMetadataCreated() &&
		r.hasUnattachedDesiredVolume(ctx, dr) &&
		!r.isDisklessToDiskfulFlip(ctx, dr, diskless)
}

// createFreshMD creates one volume's metadata. Before the resource's
// first create-md (first) it settles the solo-birth record: settled
// after the last one instead, a crash in between would find the
// metadata present on restart, never record the birth, and leave a
// lone replica Inconsistent for good. The record alone promotes
// nothing.
func (r *Reconciler) createFreshMD(ctx context.Context, dr *intent.DesiredResource, target string, plan metadataPlan, first bool) error {
	if first {
		err := r.recordSoloBirth(dr)
		if err != nil {
			return err
		}
	}

	err := r.createMDWithCollisionRecovery(ctx, dr.GetName(), target, plan.geometry)
	if err != nil {
		return errors.Wrapf(err, "create-md %s", target)
	}

	return nil
}

// ensureMetadata is the upstream-aligned create-md entry point. It
// runs in three cases:
//
//  1. firstActivation: the resource has never had `.md-created`
//     stamped (fresh diskful replica). Behaves exactly like the
//     historical runFirstActivation — HasMD-gated CreateMD, marker
//     write, GI-seed.
//  2. diskless→diskful Spec flag flip with pre-existing metadata
//     (Bug 319): the resource was previously diskful on this node,
//     went diskless, and is now flipping back. The lower disk
//     still carries a valid DRBD-9 superblock from the prior
//     diskful incarnation, and the kernel slot is already
//     handshaken with peers via the diskless path. Re-enter
//     create-md as a no-op (HasMD=true), write the marker, SKIP
//     the GI-seed — re-stamping the GI would corrupt the
//     in-flight session.
//  3. tieB→diskful promotion with fresh metadata (Bug 347): the
//     resource was a tiebreaker on this node — no backing storage,
//     no DRBD-9 superblock anywhere. `linstor r c <tieB-node>
//     <rd>` drops the Diskless flag, applyStorage carves a fresh
//     zvol/LV, HasMD returns false → CreateMD writes zero-GI
//     metadata. Without the GI-seed the peer handshake sees a GI
//     mismatch and triggers a full resync. Case 2's
//     "slot-already-handshaken" reasoning does NOT apply here: the
//     tiebreaker had no superblock to inherit GI from. Gate the
//     seed on `metadataFreshlyCreated := !hasMD` (captured
//     pre-CreateMD) so the seed runs whenever a new superblock
//     just landed — fresh-first-replica AND tieB-promotion alike
//     — and skips only when the kernel already had a valid GI to
//     inherit.
//
// Idempotent on both axes: HasMD short-circuits CreateMD when the
// metadata block already exists (e.g. satellite restart between
// CreateMD and marker write), and the marker write is a one-shot
// OS truncate that doesn't churn on repeat. firstActivation is
// retained as a parameter for caller-side branching and dispatch
// gating but no longer drives the GI-seed decision — the
// pre-CreateMD HasMD probe is the more accurate signal.
func (r *Reconciler) ensureMetadata(ctx context.Context, dr *intent.DesiredResource, devices map[int32]string, mdMarkerPath string, firstActivation bool) error {
	// Bug B.4 (P0): probe + create-md per-volume rather than per-
	// resource. The legacy single-shot `drbdadm dump-md <rd>` /
	// `drbdadm create-md <rd>` walks every volume in .res and bails
	// on the FIRST one that doesn't match the requested operation —
	// for `dump-md` that means "no metadata" if ANY volume lacks it,
	// and for `create-md` it means EBUSY against vol-0 if vol-0 is
	// already attached. Mirrors upstream LINSTOR's
	// DrbdLayer.adjustResource per-volume hasMetaData + createMd
	// pattern (satellite/.../DrbdLayer.java).
	//
	// Triggered by `linstor vd c <rd> N` adding vol-1 to a 2-replica
	// RD where vol-0 has already reached UpToDate: the new kernel
	// slot brings vol-1 up as `disk:Diskless` (no metadata yet),
	// which trips `isDisklessToDiskfulFlip` (HasDisklessVolume=true)
	// and routes through here with firstActivation=false. The
	// per-resource HasMD probe then sees "vol-1 has no metadata" →
	// returns false → CreateMD against the per-resource target →
	// fails EBUSY on vol-0's attached minor → reconciler hot-loops
	// at ~10 Hz and the WHOLE resource enters `suspended:quorum`
	// because vol-1 cannot achieve quorum, blocking vol-0 I/O.
	//
	// Per-volume scoping is also the SAFETY invariant for the
	// historical (single-volume) path: an RD-scoped `create-md
	// --force` walks every volume and would wipe a sibling volume's
	// existing GI + bitmap state. Targeting `<rd>/<volNumber>` keeps
	// drbdmeta away from already-stamped lower disks.
	metadataFreshlyCreated := false
	repaired := map[int32]struct{}{}

	for _, vol := range dr.GetVolumes() {
		target := fmt.Sprintf("%s/%d", dr.GetName(), vol.GetVolumeNumber())

		plan, probeErr := r.metadataToCreate(ctx, dr, vol)
		if probeErr != nil {
			return probeErr
		}

		if plan.repaired {
			repaired[vol.GetVolumeNumber()] = struct{}{}
		}

		if !plan.create {
			continue
		}

		createErr := r.createFreshMD(ctx, dr, target, plan, !metadataFreshlyCreated)
		if createErr != nil {
			return createErr
		}

		// Why (Bug 347): capture "at least one volume's metadata was
		// freshly created" so the downstream GI-seed gate fires.
		// Mirrors the pre-CreateMD HasMD signal the previous
		// per-resource probe captured. `firstActivation` alone is too
		// narrow — it's false on tieB→diskful even though the
		// tiebreaker has no DRBD-9 superblock to inherit GI from, so
		// the seed must still run to dodge a full resync.
		metadataFreshlyCreated = true
	}

	err := os.WriteFile(mdMarkerPath, nil, resFilePerm)
	if err != nil {
		return errors.Wrapf(err, "write %s", mdMarkerPath)
	}

	// Phase 11.3 Stage 1: stamp the `MetadataCreated=True` Status
	// Condition on the parent Resource CRD. Belt-and-braces with
	// the file marker write above: future reconciles read the
	// Condition first to derive `firstActivation`, falling back to
	// the file presence only when the Condition is absent (cluster
	// upgrade window before the satellite's startup backfill
	// pass). The stamp failure does NOT fail the apply — the file
	// marker is the transitional source of truth, so a transient
	// apiserver hiccup here just defers Condition stamping to the
	// next reconcile.
	if r.cfg.MetadataCreatedStamper != nil {
		// Why (Bug 344): the stamper SSA-patches a `Resource`
		// object whose Name is the CRD object name. Real Resource
		// CRDs are named `<rd>.<node>` (per-node sharding); passing
		// the RD-only name made the apiserver return 404 on every
		// stamp attempt, polluting ERROR logs since Phase 11.3
		// Stage 1 (#489). Best-effort tolerated (file marker is the
		// source of truth) so no functional regression, just noise.
		stamp := r.cfg.MetadataCreatedStamper.StampMetadataFound
		if metadataFreshlyCreated {
			stamp = r.cfg.MetadataCreatedStamper.StampMetadataCreated
		}

		// A failed stamp is not retried here: the marker is written, so
		// the next pass does not come back through create-md. The
		// startup backfill stamps the Condition on the next satellite
		// start, and only as MetadataFound, since by then it can see
		// only that metadata is there. No consumer reads the Reason, so
		// that loses nothing but the audit trail, and the log line
		// below keeps that.
		stampErr := stamp(ctx, dr.GetName(), dr.GetNodeName())
		if stampErr != nil {
			log.FromContext(ctx).Error(stampErr,
				"stamp MetadataCreated Condition; the startup backfill stamps it on the next satellite start",
				"resource", dr.GetName(), "node", dr.GetNodeName(), "createMdRan", metadataFreshlyCreated)
		}
	}

	// GI-seed pre-stamps the per-peer bitmap slots with a peer's
	// UpToDate GI so the initial-sync handshake skips a full resync.
	// Gate combines `firstActivation` with `metadataFreshlyCreated`
	// (i.e. `!hasMD` captured pre-CreateMD):
	//
	//   - firstActivation=true → ALWAYS seed. Either fresh replica
	//     (CreateMD just ran, zero-GI superblock) OR adopted metadata
	//     (W09 disk-replace recipe — Bug 319 invariant: stamp the
	//     day0 GI tuple even when metadata adoption skipped CreateMD,
	//     because the per-peer bitmap slots still need to declare
	//     "in-sync from day0").
	//   - firstActivation=false + metadataFreshlyCreated=true →
	//     tieB→diskful promotion (Bug 347). The resource already has
	//     `.md-created` from its tiebreaker incarnation (so
	//     firstActivation is false), but the freshly-carved zvol/LV
	//     gets a zero-GI superblock from CreateMD. MUST seed,
	//     otherwise DRBD sees a GI mismatch with peers and triggers a
	//     full resync.
	//   - firstActivation=false + metadataFreshlyCreated=false →
	//     Bug 319 diskless→diskful flip with pre-existing superblock.
	//     Kernel slot already handshaken with peers via the diskless
	//     path; re-seeding would corrupt the in-flight session.
	//
	// Why (Bug 347): the previous gate (`!firstActivation`) only ran
	// seedInitialGI on firstActivation=true, which produced a full
	// resync on every `linstor r c <tieB-node> <rd>` because tieB→
	// diskful arrives with firstActivation=false + HasMD=false. The
	// HasMD probe captures the "fresh superblock" signal that
	// `firstActivation` alone cannot distinguish.
	if !firstActivation && !metadataFreshlyCreated {
		return nil
	}

	// A volume whose metadata was repaired from a dirty activity log is
	// left out: see metadataPlan.repaired.
	err = r.seedInitialGI(ctx, dr, devices, isInitialUpToDateWinner(dr, firstActivation), repaired)
	if err != nil {
		return errors.Wrapf(err, "seed initial-sync GI %s", dr.GetName())
	}

	return nil
}

// isInitialUpToDateWinner reports whether THIS node is the elected
// initial-UpToDate source for a not-yet-initialized resource — the
// "winner" of the day0 seed race. When true, seedInitialGI writes the
// case-B winner seed (random current + day0 bitmap-base + Consistent +
// UpToDate on the local slot) so the source reaches UpToDate purely
// from metadata, replacing the old `drbdadm primary --force` that
// minted a divergent current-UUID and forced a full initial sync.
//
// The three gates together are the "elected winner AND volume not yet
// initialized" condition from the spec:
//
//   - firstActivation: this is the resource's first create-md on this
//     node (metadata never created before). Once the winner is
//     UpToDate, every subsequent reconcile sees firstActivation=false,
//     closing the winner path forever — a late-added / relocated
//     replica can NEVER take case B (it falls to case A day0 or case C
//     Inconsistent), which is what keeps relocate split-brain-free.
//   - auto-primary: the dispatcher's lowest-diskful-node-id election
//     (BuildDesired) stamps this flag on exactly ONE replica per fresh
//     RD — the elected source. It is the "winner node" marker.
//   - !PeerHasData: the dispatcher already withholds auto-primary when
//     any diskful peer holds data, but we re-check here as a belt-and-
//     braces gate so a relocate target never seeds itself UpToDate.
//
// A diskless replica is never a winner (no lower disk / metadata to
// seed); the auto-primary flag is only ever stamped on diskful
// replicas, so the flag check already excludes diskless.
func isInitialUpToDateWinner(dr *intent.DesiredResource, firstActivation bool) bool {
	return firstActivation &&
		dr.GetDrbdOptions()["auto-primary"] == drbdBoolPropTrue &&
		!dr.GetPeerHasData()
}

// repairUncleanMetadata answers a metadata probe that found a dirty activity
// log. It returns whether the volume now carries usable metadata of its own
// (true: keep it), false for "initialise it", or an error when neither is
// safe.
//
// drbdmeta words two different situations the same way. A replica that went
// down while Primary and writing left its own activity log open, and
// create-md --force over it destroys its generation identifiers and dirty
// bitmap; if it is the only up-to-date copy, that is the copy. A lower disk
// just materialised can carry somebody else's superblock: a ZFS clone or a
// snapshot receive brings the source's, and an extent reused from a pool
// brings the previous tenant's. That one needs metadata of its own.
//
// A restore whose metadata this node has not created yet is the second
// kind by construction, and is initialised whatever node id its superblock
// names: the source replica may well have had this replica's.
//
// Otherwise the record that separates them is the set of GIs this
// replica's volume was seen to carry: the satellite's own history file
// (RecordObservedGI), plus the GI in the Resource status. A volume with a
// record is repaired with apply-al and then checked: some UUID now in its
// metadata, the current one, a peer slot's bitmap UUID or a history UUID,
// has to be one it was seen with, or the superblock is not this replica's
// and it is initialised after all. A repair or a check that fails is an
// error, not a re-initialisation: the record proves there was data-bearing
// metadata here.
//
// A volume with no record, an adopted LINSTOR replica on its first
// activation here or one that crashed before its GI was recorded, is told
// apart by the node id its superblock was written for (see
// repairUnrecordedUncleanMetadata).
//
// External metadata takes the same check: dump-md finds the meta disk from
// the rendered .res, wherever it lives. Its record holds only the GI in the
// status for now: the observer reads a GI with get-gi, which assumes internal
// metadata, so the history file does not fill for such a volume.
func (r *Reconciler) repairUncleanMetadata(
	ctx context.Context, dr *intent.DesiredResource, vol *intent.DesiredVolume,
) (bool, error) {
	target := fmt.Sprintf("%s/%d", dr.GetName(), vol.GetVolumeNumber())
	logger := log.FromContext(ctx).WithValues("volume", target)

	if r.restoreAwaitsMetadata(dr, vol) {
		logger.Info("dirty activity log on a volume restored from a snapshot; initialising its metadata",
			"sourceSnapshot", vol.GetSourceSnapshot())

		return false, nil
	}

	known, err := r.recordedGIs(dr.GetName(), vol.GetVolumeNumber())
	if err != nil {
		return false, err
	}

	if observed := vol.GetObservedGI(); observed != "" {
		known = append(known, observed)
	}

	if len(known) == 0 {
		return r.repairUnrecordedUncleanMetadata(ctx, dr, target)
	}

	err = r.cfg.Adm.ApplyAL(ctx, target)
	if err != nil {
		return false, errors.Wrapf(err, "apply the activity log of %s, which this replica held established metadata on", target)
	}

	onDisk, err := r.cfg.Adm.MetadataUUIDs(ctx, target)
	if err != nil {
		return false, errors.Wrapf(err, "read the metadata of %s after apply-al", target)
	}

	if !anySameGeneration(onDisk, known) {
		logger.Info("the superblock under a dirty activity log is not this replica's; initialising its metadata",
			"recordedGIs", known, "onDisk", onDisk)

		return false, nil
	}

	// Not a sign of a crash on its own: DRBD clears the activity log's
	// clean flag on every detach, a graceful `drbdsetup down` included
	// (drbd_state.c, "always require a drbdmeta apply-al run"), and
	// drbdadm attach applies it before it attaches. The probe merely
	// meets the log before attach does.
	logger.Info("applied the activity log the last detach left behind; DRBD asks for that after every detach, a clean one included")

	return true, nil
}

// repairUnrecordedUncleanMetadata keeps the metadata under a dirty activity
// log on a volume with no GI recorded for it when the superblock was written
// for this replica's node id, as LINSTOR does: it never re-creates metadata
// that is there, attaches it, and the kernel applies the log, so the replica
// comes back and resyncs only its dirty extents. That is an adopted LINSTOR
// replica that crashed before the cutover, or any replica that crashed
// before its GI was recorded.
//
// A superblock written for another node id, or one whose node id cannot be
// read, is refused with drbd.ErrUncleanMetadataUnrecorded rather than
// re-created: nothing here proves it holds no data. A new lower disk
// carries no superblock to refuse, since every provider creates a blank
// volume (zvols and thin volumes read zeros, a thick LV is wiped before it
// is named, a file is new), so what reaches the refusal held data.
func (r *Reconciler) repairUnrecordedUncleanMetadata(
	ctx context.Context, dr *intent.DesiredResource, target string,
) (bool, error) {
	local, ok := localNodeIDFromOpts(dr)
	if !ok {
		return false, uncleanMetadataRefusal(target, "this replica's node id is not known yet")
	}

	found, err := r.cfg.Adm.MetadataGeometry(ctx, target)
	if err != nil {
		return false, uncleanMetadataRefusal(target, "the node id of its superblock cannot be read: "+err.Error())
	}

	if found.NodeID != int(local) {
		return false, uncleanMetadataRefusal(target, fmt.Sprintf(
			"its superblock was written for node id %d, and this replica is node id %d", found.NodeID, local))
	}

	err = r.cfg.Adm.ApplyAL(ctx, target)
	if err != nil {
		return false, errors.Wrapf(err, "apply the activity log of %s, whose superblock carries this replica's node id", target)
	}

	log.FromContext(ctx).Info("repaired the activity log of a superblock with this replica's node id and no recorded GI",
		"volume", target, "nodeID", local)

	return true, nil
}

// uncleanMetadataRefusal is the ErrUncleanMetadataUnrecorded an operator
// reads, in the Event and the satellite log: why, the two ways out, and
// when the satellite looks again.
func uncleanMetadataRefusal(target, why string) error {
	return errors.Wrapf(drbd.ErrUncleanMetadataUnrecorded,
		"%s; it may hold the only up-to-date copy of the data: run `drbdadm apply-al %s` "+
			"to keep its metadata, or `drbdadm wipe-md %s` to have it re-created and resynced; "+
			"the satellite retries every 5 minutes, or at once on any change to the Resource "+
			"or its ResourceDefinition", why, target, target)
}

// restoreAwaitsMetadata reports whether vol is a restore whose metadata
// was never created on this node: a clone or a receive of a snapshot of
// an attached volume, which carries the source's superblock with its
// activity log open and needs metadata of its own. Once this node created
// metadata for the resource (the MetadataCreated condition, or the
// .md-created marker it falls back on), the superblock is the replica's
// own, and a dirty activity log on it is a crash like any other.
func (r *Reconciler) restoreAwaitsMetadata(dr *intent.DesiredResource, vol *intent.DesiredVolume) bool {
	if vol.GetSourceSnapshot() == "" || dr.GetMetadataCreated() {
		return false
	}

	_, err := os.Stat(filepath.Join(r.cfg.StateDir, dr.GetName()+".md-created"))

	return os.IsNotExist(err)
}

// anySameGeneration reports whether some UUID in onDisk is one of known.
func anySameGeneration(onDisk, known []string) bool {
	for _, a := range onDisk {
		for _, b := range known {
			if drbd.SameGeneration(a, b) {
				return true
			}
		}
	}

	return false
}

// createMDGeometry picks the layout of the metadata about to be created on
// vol. unclean says the probe found a superblock under an unapplied
// activity log, which the caller decided to initialise.
//
// Metadata sits at the end of the lower disk and its size follows its peer
// slots and activity log, so a disk that already holds a superblock has its
// data laid out to end where that superblock begins. That is a clone of a
// snapshot, and every replica adopted from LINSTOR, whose metadata can
// have fewer slots than the replica now has. Larger metadata takes
// room from the end of the data: drbdmeta refuses that for a filesystem it
// knows, and for anything else, a partition table, a VM disk, a bare block
// volume, --force answers its question and the end of the data is gone.
//
// So a superblock that is there is re-initialised in its own layout, with
// no more slots than the replica has, whatever made it: a restore, or a
// superblock under a recorded GI that turned out not to be this replica's.
// An adopted replica with no GI recorded here is not re-initialised at all:
// it is kept under its own node id and refused under another one
// (repairUnrecordedUncleanMetadata). LINSTOR does the same: it keeps
// the snapshot's slots and activity-log layout on the restored resource
// (RscDrbdLayerHelper.restoreRscData) and creates metadata with them
// (DrbdLayer.createMetaData). A superblock whose layout cannot be read is
// an error, so the apply is retried rather than sized blind: only drbdmeta
// saying there is no metadata at all lets a volume take the full layout.
func (r *Reconciler) createMDGeometry(
	ctx context.Context, dr *intent.DesiredResource, target string, unclean bool,
) (drbd.MetadataGeometry, error) {
	own := replicaGeometry(dr)
	if !unclean {
		return own, nil
	}

	found, err := r.cfg.Adm.MetadataGeometry(ctx, target)
	if err != nil {
		return drbd.MetadataGeometry{}, errors.Wrapf(err,
			"read the layout of the superblock on %s, which the metadata about to be created has to fit", target)
	}

	geometry := found.ClampedTo(own.MaxPeers)

	log.FromContext(ctx).Info("re-initialising metadata in the layout of the superblock it replaces",
		"volume", target, "maxPeers", geometry.MaxPeers, "superblockMaxPeers", found.MaxPeers,
		"alStripes", geometry.ALStripes, "alStripeSize4k", geometry.ALStripeSize4k)

	return geometry, nil
}

// foreignRestoredSuperblock reports whether the clean superblock on a
// restored volume was written for another node id, and if so the layout
// to re-initialise it in.
//
// A snapshot of a volume that was detached when it was taken carries a
// clean superblock, which the probe accepts as this replica's metadata.
// It carries the source's node id, and the kernel refuses to attach it
// under another one: `(119) ambiguous node id`, on every retry. LINSTOR
// avoids this by giving the restored resource the snapshot's node ids;
// blockstor allocates its own, so the superblock is re-initialised, as an
// unclean one from a restore is.
//
// Only a restored volume with no GI recorded or reported here is checked:
// metadata this replica established carries its own node id. A layout that
// cannot be read leaves the superblock as it was, which is what happened
// before: re-initialising is the step that needs the proof. That includes
// a volume the kernel holds, which dump-md cannot open.
func (r *Reconciler) foreignRestoredSuperblock(
	ctx context.Context, dr *intent.DesiredResource, vol *intent.DesiredVolume, target string,
) (drbd.MetadataGeometry, bool) {
	if vol.GetSourceSnapshot() == "" || vol.GetObservedGI() != "" {
		return drbd.MetadataGeometry{}, false
	}

	local, ok := localNodeIDFromOpts(dr)
	if !ok {
		return drbd.MetadataGeometry{}, false
	}

	known, err := r.recordedGIs(dr.GetName(), vol.GetVolumeNumber())
	if err != nil || len(known) > 0 {
		return drbd.MetadataGeometry{}, false
	}

	found, err := r.cfg.Adm.MetadataGeometry(ctx, target)
	if err != nil || found.NodeID < 0 || found.NodeID == int(local) {
		return drbd.MetadataGeometry{}, false
	}

	log.FromContext(ctx).Info("the restored superblock was written for another node id; re-initialising it in its layout",
		"volume", target, "superblockNodeID", found.NodeID, "localNodeID", local,
		"sourceSnapshot", vol.GetSourceSnapshot())

	return found.ClampedTo(replicaGeometry(dr).MaxPeers), true
}

// metadataPlan is what the metadata probe of one volume decided.
type metadataPlan struct {
	// geometry is the layout to create metadata in, when create is set.
	geometry drbd.MetadataGeometry
	create   bool
	// repaired marks metadata kept after its activity log was applied. It
	// carries the generation and dirty bitmap the replica went down with,
	// which a GI seed would overwrite: the bitmap would then be reconciled
	// against the wrong generation and its dirty blocks never resynced.
	// LINSTOR seeds GIs only on metadata it just created.
	repaired bool
}

// metadataToCreate answers the metadata probe of one volume: whether it
// needs create-md, and the layout to create it in.
func (r *Reconciler) metadataToCreate(
	ctx context.Context, dr *intent.DesiredResource, vol *intent.DesiredVolume,
) (metadataPlan, error) {
	target := fmt.Sprintf("%s/%d", dr.GetName(), vol.GetVolumeNumber())

	hasMD, probeErr := r.cfg.Adm.HasMD(ctx, target)

	// A dirty activity log means the metadata is there and cannot be
	// read until it is applied; see repairUncleanMetadata for how this
	// replica's own crash is told apart from a superblock that is not
	// its own.
	unclean := errors.Is(probeErr, drbd.ErrMetadataUnclean)
	if unclean {
		hasMD, probeErr = r.repairUncleanMetadata(ctx, dr, vol)
	}

	if probeErr != nil {
		return metadataPlan{}, errors.Wrapf(probeErr, "dump-md %s", target)
	}

	if hasMD {
		if unclean {
			return metadataPlan{repaired: true}, nil
		}

		geometry, foreign := r.foreignRestoredSuperblock(ctx, dr, vol, target)

		return metadataPlan{geometry: geometry, create: foreign}, nil
	}

	geometry, err := r.createMDGeometry(ctx, dr, target, unclean)
	if err != nil {
		return metadataPlan{}, err
	}

	return metadataPlan{geometry: geometry, create: true}, nil
}

// ensurePerVolumeMetadata stamps DRBD-9 metadata on every diskful
// volume of `dr` that lacks it. Mirrors upstream LINSTOR's
// DrbdLayer.adjustResource (satellite/.../DrbdLayer.java L702-723):
// hasMetaData per-volume, createMd per-volume for the ones missing.
//
// Bug 332 (regression of Bug 79): the per-RD `MetadataCreated=True`
// Status Condition (Phase 11.3 Stage 1) caches "this RD has had
// create-md before". But the actual `drbdmeta create-md` is
// per-volume — when `linstor vd c <rd> 1G` adds a new volume to an
// existing RD, the Condition is True yet the new volume's lower
// disk carries no metadata. Without this helper the subsequent
// `drbdadm adjust` brings the new volume up as kernel disk:Diskless
// while Spec.Flags lacks DISKLESS (the verbatim "Unintentional
// Diskless" surface from `linstor r l`).
//
// Renders .res before probing so drbdadm dump-md / create-md can
// resolve the new volume's lower disk path. renderResFile is
// content-idempotent (Bug 315) so the redundant call when the FSM
// dispatch's renderResFile preamble runs afterwards is a stat+
// compare no-op.
//
// Per-volume scoping is the SAFETY invariant: a bare
// `drbdadm create-md --force <rd>` would walk every volume and
// wipe vol-0's existing GI + bitmap state (the W09 disk-replace
// safety guard exists for exactly this reason). We pass
// `<rd>/<volNumber>` so drbdadm targets only the missing volume.
//
// Callers MUST gate this on "the legacy firstActivation predicate
// would skip create-md" (MetadataCreated=True OR `.md-created`
// marker present). On a true first activation the existing
// createMetadata path handles every volume via a single RD-scoped
// call; running this helper in that branch duplicates work and
// races the FSM dispatch's bring-up shape.
//
// Skipped on diskless replicas (no lower disk to stamp). Errors
// bubble up — a stuck per-vol create-md must surface, not silently
// degrade to Diskless.
func (r *Reconciler) ensurePerVolumeMetadata(ctx context.Context, dr *intent.DesiredResource, devices map[int32]string, diskless bool) error {
	if diskless {
		return nil
	}

	if r.cfg.Adm == nil {
		return nil
	}

	// Render .res first — drbdadm dump-md / create-md need an
	// up-to-date .res to resolve the per-volume lower disk path.
	// Content-idempotent on converged state.
	err := r.renderResFile(ctx, dr, devices)
	if err != nil {
		return err
	}

	freshlyCreated := map[int32]struct{}{}

	for _, vol := range dr.GetVolumes() {
		target := fmt.Sprintf("%s/%d", dr.GetName(), vol.GetVolumeNumber())

		// The same probe as in ensureMetadata: a volume just added to a
		// live resource has a blank lower disk and is initialised, an
		// established one that crashed is repaired.
		plan, probeErr := r.metadataToCreate(ctx, dr, vol)
		if probeErr != nil {
			return probeErr
		}

		if !plan.create {
			continue
		}

		createErr := r.createMDWithCollisionRecovery(ctx, dr.GetName(), target, plan.geometry)
		if createErr != nil {
			return errors.Wrapf(createErr, "create-md %s", target)
		}

		freshlyCreated[vol.GetVolumeNumber()] = struct{}{}
	}

	if len(freshlyCreated) == 0 {
		return nil
	}

	// Bug B.4: seed the day0 GI tuple on volumes whose metadata was
	// just freshly created so the subsequent FSM-dispatched adjust
	// brings the new volume up Consistent (case-B winner shape) or
	// at least with a clean per-peer bitmap (case-A skip-init-sync).
	// Without the seed both diskful peers handshake at zero
	// current-UUID, neither is force-promoted (the late-add path
	// runs with firstActivation=false on the parent RD), and the
	// volume latches Inconsistent forever.
	//
	// Per-volume scoping: only the freshly-created volumes get
	// touched. vol-0 (already attached, HasMD=true) is skipped
	// before the loop ever fires — drbdmeta set-gi against an
	// attached lower disk would EBUSY just like create-md would.
	// The per-volume `resolveVolumeSeed` already gates on the
	// per-volume `AnyConnectedPeerHasDataForVolume` probe so the
	// late-add can take the day0 skip-init-sync seed even when
	// sibling volumes have UpToDate peers.
	return r.seedFreshVolumes(ctx, dr, devices, freshlyCreated)
}

// seedFreshVolumes runs seedPerPeerGI for the subset of volumes
// listed in `fresh`. Mirrors the loop in seedInitialGI but limits
// touch to the volumes whose metadata was just freshly created,
// so already-stamped sibling volumes (vol-0 in the Bug B.4
// late-add scenario) are never re-seeded.
//
// Bug 384 (P0, regression of Bug 79/332): the late-add path runs with
// firstActivation=false on the parent RD, so the dispatcher's
// first-activation winner election (auto-primary, gated on
// !rdInitialized) never fires — the RD is already Initialized by the
// time `linstor vd c` lands. The previous code therefore passed
// isWinner=false unconditionally, so EVERY diskful replica took the
// case-A skip-init-sync seed (current=day0, clean bitmap, NO UpToDate
// flag). With no replica declaring itself the UpToDate source and no
// primary --force on this path, the freshly-carved volume came up
// Inconsistent on ALL replicas and never converged (verbatim operator
// repro: `vd c test 1G` → vol-1 Inconsistent on every node).
//
// Fix: re-run the SAME lowest-node-id winner election the dispatcher
// runs at first activation, but locally per fresh volume. Exactly one
// diskful replica (the lowest allocated node-id) takes the case-B
// winner seed (Consistent+UpToDate) and becomes the SyncSource; the
// rest take case-A. resolveVolumeSeed's per-volume
// AnyConnectedPeerHasDataForVolume + PeerHasData vetoes still fire
// FIRST, so a relocate / migrate-disk target (a peer already holds
// data on this volume) never wins itself UpToDate-empty — the winner
// seed is byte-identical to the first-activation winner and shares the
// day0 lineage anchor, so a staggered dual election agrees rather than
// split-brains.
func (r *Reconciler) seedFreshVolumes(ctx context.Context, dr *intent.DesiredResource, devices map[int32]string, fresh map[int32]struct{}) error {
	isWinner := isLateAddWinner(dr)

	for _, vol := range dr.GetVolumes() {
		if _, ok := fresh[vol.GetVolumeNumber()]; !ok {
			continue
		}

		device := devices[vol.GetVolumeNumber()]
		if device == "" {
			continue
		}

		seed, ok := r.resolveVolumeSeed(ctx, dr.GetName(), vol, dr.GetPeerHasData(), isWinner, dr.GetSkipInitialSync())
		if !ok {
			continue
		}

		err := r.seedPerPeerGI(ctx, dr, vol, device, seed)
		if err != nil {
			return err
		}
	}

	return nil
}

// isLateAddWinner reports whether THIS node is the elected initial-
// UpToDate source for a late-added volume — the lowest-node-id diskful
// replica, the same election the dispatcher runs at first activation
// (lowestDiskfulID). It returns true iff this node's allocated DRBD
// node-id is strictly the lowest among the local node-id and every
// peer's allocated node-id.
//
// Why local (not auto-primary): the dispatcher only stamps the
// auto-primary winner flag on a NOT-yet-Initialized RD (Bug 356 /
// respawn-StandAlone guard). A `linstor vd c` always lands AFTER the RD
// is Initialized, so no replica carries auto-primary on this path and
// isInitialUpToDateWinner can never elect one. Recomputing the election
// from the node-id set the dispatcher already rendered into the wire
// payload restores the missing winner without re-arming the unsafe
// respawn-time auto-primary.
//
// Deterministic + split-brain-safe: node-id is stable across reconciles
// so the SAME replica wins every pass, and the strict-lowest comparison
// elects EXACTLY ONE node. Peers whose node-id is not yet allocated
// (NodeID==nil) are skipped — the election waits implicitly for the
// next reconcile once every peer id is stamped, the same shape
// diskfulPeersAllocated enforces on the dispatcher side. The result is
// only ever consumed by resolveVolumeSeed AFTER its PeerHasData /
// AnyConnectedPeerHasDataForVolume vetoes, so a winner verdict on a
// volume whose peer already holds data is suppressed before it can
// seed.
func isLateAddWinner(dr *intent.DesiredResource) bool {
	localID, ok := localNodeIDFromOpts(dr)
	if !ok {
		return false
	}

	for _, peer := range dr.GetPeers() {
		if peer.NodeID == nil {
			continue
		}

		if *peer.NodeID <= localID {
			return false
		}
	}

	return true
}

// createMDWithCollisionRecovery wraps Adm.CreateMD with a one-shot
// recovery path for the "Device '<minor>' is configured!" failure
// mode. The collision fires when the kernel already owns the target
// minor for a different DRBD resource — typically a zombie slot left
// behind by a torn-down RD whose `drbdsetup down` was blocked by a
// process stuck in D-state inside the DRBD path (the
// `blockstor_drbd_stuck_state` pattern). The cluster-wide minor
// allocator only sees CRD-tracked minors and cannot observe these
// kernel-only zombies, so multi-volume RDs that need consecutive
// minors (`vol-0=base, vol-1=base+1, …`) deterministically collide on
// the satellite that hosts the orphan.
//
// Recovery is best-effort and conservative:
//  1. Parse the offending minor out of the drbdmeta error.
//  2. Resolve the kernel resource currently owning that minor.
//  3. Confirm the owner is NOT one of OUR volumes for `selfRD` —
//     refusing to tear down our own in-flight metadata work. selfRD
//     is the parent RD name; `<selfRD>/<volNum>` targets are not
//     visible in drbdsetup status (which keys by RD), so the safety
//     check compares the kernel owner to selfRD itself.
//  4. `drbdsetup down` the stale resource. Failure here is non-fatal
//     (lvs holding the device open in D-state means only a node
//     reboot can recover — see blockstor_drbd_stuck_state); we still
//     surface the original create-md error in that case.
//  5. Retry CreateMD exactly once. Any second collision indicates
//     a transient kernel state we cannot resolve from userspace and
//     bubbles up to the reconciler's normal requeue path.
//
// `target` is the drbdadm-style `<rd>[/<volNum>]` argument the caller
// would have passed to Adm.CreateMD directly. `selfRD` is the bare
// parent RD name used by the safety-check above; for a single-volume
// CreateMD call (`target=="<rd>"`) the two are equal.
func (r *Reconciler) createMDWithCollisionRecovery(ctx context.Context, selfRD, target string, geometry drbd.MetadataGeometry) error {
	err := r.cfg.Adm.CreateMDWithGeometry(ctx, target, geometry)
	if err == nil {
		r.noteMetadataSlots(target, geometry.MaxPeers)

		return nil
	}

	minor, ok := drbd.ParseConfiguredDeviceMinor(err)
	if !ok {
		return err //nolint:wrapcheck // caller wraps with create-md context
	}

	owner, lookupErr := r.cfg.Adm.ResourceOwningMinor(ctx, minor)
	if lookupErr != nil || owner == "" {
		// No kernel owner (or probe failed) → cannot identify the
		// zombie. Surface the original create-md error so the
		// reconciler's retry budget still observes the failure.
		return err //nolint:wrapcheck // caller wraps with create-md context
	}

	if owner == selfRD {
		// The colliding minor is ours. This means a previous
		// reconcile pass already brought the resource up; the
		// caller's HasMD probe race-lost to the legacy chain. Do
		// NOT tear down our own kernel slot — surface the original
		// error so the higher-level idempotent path handles it.
		return err //nolint:wrapcheck // caller wraps with create-md context
	}

	log.FromContext(ctx).Info("create-md collided with foreign kernel slot; attempting recovery",
		"resource", selfRD, "target", target, "minor", minor, "stale", owner)

	downErr := r.cfg.Adm.SetupDown(ctx, owner)
	if downErr != nil {
		// Best-effort: the zombie is genuinely stuck (D-state
		// holder, see blockstor_drbd_stuck_state). Surface the
		// original create-md error — the operator gets the
		// actionable "node X needs reboot" signal upstream.
		log.FromContext(ctx).Info("collision-recovery drbdsetup down failed",
			"stale", owner, "err", downErr.Error())

		return err //nolint:wrapcheck // caller wraps with create-md context
	}

	err = r.cfg.Adm.CreateMDWithGeometry(ctx, target, geometry)
	if err != nil {
		return err //nolint:wrapcheck // caller wraps with create-md context
	}

	r.noteMetadataSlots(target, geometry.MaxPeers)

	return nil
}

// maybeStampMetadata is the create-md decision branch lifted out of
// applyDRBD so the orchestrator stays under the gocyclo budget.
// Routes the fresh-replica first-activation path through
// createMetadata (Phase 11.2.c Stage 3a) and the diskless→diskful
// flip path through ensureMetadata(..., firstActivation=false)
// (Bug 319 invariant: re-stamp metadata WITHOUT GI-seed, since the
// kernel slot is already handshaken via the diskless path).
//
// Pure dispatch — every reachable mutation is one of the two
// helpers' existing side-effects. No-op when diskless, or when
// neither firstActivation nor diskfulFlip fires.
func (r *Reconciler) maybeStampMetadata(ctx context.Context, dr *intent.DesiredResource, devices map[int32]string, mdMarkerPath string, diskless, firstActivation, diskfulFlip bool) error {
	if diskless {
		return nil
	}

	if firstActivation && !diskfulFlip {
		return r.createMetadata(ctx, dr, devices)
	}

	if diskfulFlip {
		return r.ensureMetadata(ctx, dr, devices, mdMarkerPath, false)
	}

	return nil
}

// createMetadata runs drbdadm create-md + per-peer drbdmeta set-gi
// + writes the .md-created file marker + stamps the MetadataCreated
// Condition. Idempotent re-entry: if drbdadm dump-md already shows
// metadata, skips create-md but still seeds set-gi for any peer
// slots without a matching GI line (Bug 319 invariant).
//
// Caller must have already verified firstActivation==true. The
// helper does NOT re-check the gate — moving it inside would
// change ordering vs adjust later in applyDRBD. The
// MetadataCreated Status-Condition stamp lives INSIDE this helper
// so the caller doesn't need to know about the stamper plumbing;
// any per-call .md-created marker path math is also internal.
//
// Phase 11.2.c Stage 3a: pure extract, no behaviour change. Stage 3b
// will FSM-shadow-dispatch this helper at the top of applyDRBD,
// mirror of the renderResFile shadow landed in Stage 2.
func (r *Reconciler) createMetadata(ctx context.Context, dr *intent.DesiredResource, devices map[int32]string) error {
	mdMarkerPath := filepath.Join(r.cfg.StateDir, dr.GetName()+".md-created")

	return r.ensureMetadata(ctx, dr, devices, mdMarkerPath, true)
}

// runAutoPromote orchestrates the first-activation seed:
//
//  1. `drbdadm primary --force` — promote out of Inconsistent so the
//     kernel accepts writes.
//  2. RG-driven `mkfs.<type>` (scenario 9.W14) — runs ONLY while we
//     hold Primary; mkfs on a Secondary deadlocks on EROFS.
//  3. `drbdadm secondary` — demote so the consumer (CSI / external
//     mounter) can promote at its own discretion.
//
// Pulled out of applyDRBD so the orchestration function stays under
// the project's gocyclo budget.
// shouldForcePromote is the Bug 342 force-promote gate. It returns true
// only when `drbdadm primary --force` is data-safe on this fresh
// replica — i.e. NO other replica already holds committed data. Forcing
// primary mints a brand-new Current UUID; doing so when a peer already
// owns the real data + UUID makes the peer decline the GI handshake
// (`uuid_compare()=unrelated-data` → `Unrelated data, aborting!`) and
// wedges this replica StandAlone (the relocate / physical-`r d`-then-
// `r c` case). The safe alternative is "no force → Inconsistent →
// SyncTarget from the peer" (full resync).
//
// Two independent signals, EITHER of which vetoes the promote:
//
//  1. dr.PeerHasData — the dispatcher's view of peer CRD
//     Status.DiskState (UpToDate/Consistent/Outdated). Fast, but the
//     apiserver cache can lag a freshly-recreated peer, so it can miss.
//  2. A bounded kernel-truth probe (drbdsetup status --json): the .res
//     was adjusted+connected before this runs, but the peer-connect
//     handshake is async, so the peer's disk state may not be visible
//     the instant we probe. Poll briefly so a peer that is about to
//     connect with data is seen BEFORE we force-primary — this closes
//     the connect-timing race the dispatcher gate alone can't (the
//     dmesg evidence showed force-primary firing ~0.5s before the peer
//     handshake landed).
//
// A genuinely-fresh RD has no peer with data: PeerHasData is false and
// the kernel probe finds nothing (peers fresh/Inconsistent or just a
// diskless tiebreaker), so this returns true and the Bug 77
// first-replica seed still force-primaries. When the replica has no
// configured peers at all (true solo, e.g. Bug 356 diskless→diskful
// flip on a 1-node RD) we skip the wait entirely and promote at once.
func (r *Reconciler) shouldForcePromote(ctx context.Context, dr *intent.DesiredResource) bool {
	if dr.GetPeerHasData() {
		return false
	}

	// No peers configured → sole replica, nothing to sync from, promote
	// immediately (no wait — there is no connection to ever establish).
	if len(dr.GetPeerNames()) == 0 {
		return true
	}

	// Bounded kernel-truth wait: give the async peer handshake a chance
	// to surface a data-bearing peer-disk before we commit to forcing
	// primary. ~6s ceiling (12 × 500ms) comfortably exceeds the observed
	// adjust→handshake latency while staying well under the reconcile
	// budget. The instant ANY connected peer exposes committed data we
	// veto; if the window elapses with no data peer, the RD is genuinely
	// fresh and we proceed.
	for range 12 {
		if r.cfg.Adm.AnyConnectedPeerHasData(ctx, dr.GetName()) {
			return false
		}

		select {
		case <-ctx.Done():
			// Context cancelled — be conservative and DON'T force
			// (full resync is always safe; a missed promote retries
			// on the next reconcile).
			return false
		case <-time.After(500 * time.Millisecond):
		}
	}

	return true
}

const (
	fsTypeProp       = "FileSystem/Type"
	fsMkfsParamsProp = "FileSystem/MkfsParams"
)

// volumeFileSystemProp reads one FileSystem/* prop for a volume: from
// the volume's own resolved props when the payload carries them
// (effectiveprops.VolumeFileSystemProps, which already folds in every
// level up to the resource group), from the resource's Props otherwise.
func volumeFileSystemProp(dr *intent.DesiredResource, vol *intent.DesiredVolume, key string) string {
	if fs := vol.GetFileSystem(); fs != nil {
		return strings.TrimSpace(fs[key])
	}

	return strings.TrimSpace(dr.GetProps()[key])
}

// needsMkfs reports whether the replica requests an on-creation
// filesystem: whether any one of its volumes carries FileSystem/Type,
// as LINSTOR's MkfsUtils.needsToCreateFs reads it. It is the sole
// remaining reason to `drbdadm primary --force` a fresh replica: mkfs
// must run while Primary, and quorum may not be satisfiable yet
// because peers haven't connected. When false, the elected winner
// reaches UpToDate from its set-gi seed alone and is never promoted at
// create time.
func needsMkfs(dr *intent.DesiredResource) bool {
	if len(dr.GetVolumes()) == 0 {
		return strings.TrimSpace(dr.GetProps()[fsTypeProp]) != ""
	}

	for _, vol := range dr.GetVolumes() {
		if volumeFileSystemProp(dr, vol, fsTypeProp) != "" {
			return true
		}
	}

	return false
}

func (r *Reconciler) runAutoPromote(ctx context.Context, dr *intent.DesiredResource) error {
	// The demote is owed from the moment the promote may have happened,
	// so a demote that fails, or a satellite that dies before it, still
	// leaves the replica to be demoted by a later apply.
	owedBefore := r.demoteOwed(dr.GetName())

	err := r.owePendingDemote(dr.GetName())
	if err != nil {
		return err
	}

	err = r.cfg.Adm.PrimaryForce(ctx, dr.GetName())
	if err != nil {
		// A refused role change leaves the role as it was: nothing
		// new to demote.
		if !owedBefore {
			settleErr := r.settlePendingDemote(dr.GetName())
			if settleErr != nil {
				return settleErr
			}
		}

		return errors.Wrapf(err, "auto-primary %s", dr.GetName())
	}

	// Demote whatever mkfs did, as LINSTOR's primaryAutoClose does: a
	// refused or failed mkfs must not leave the replica Primary, where
	// it blocks every other node from using the volume. A demote that
	// does not go through stays owed (owePendingDemote above) and a
	// later apply retries it, so the mkfs error is what the apply
	// reports.
	mkfsErr := r.runAutoMkfs(ctx, dr, drbdDevicesForMkfs(dr))
	err = r.autoSecondary(ctx, dr.GetName())

	if mkfsErr != nil {
		if err != nil {
			log.FromContext(ctx).Error(err, "auto-secondary after a failed mkfs", "resource", dr.GetName())
		}

		return errors.Wrapf(mkfsErr, "auto-mkfs %s", dr.GetName())
	}

	return err
}

// drbdDevicesForMkfs builds the {volNumber → /dev/drbd<minor>} map
// runAutoMkfs feeds into mkfs for DRBD-stacked resources. mkfs on a
// DRBD volume MUST go through the kernel device (writes are mirrored
// to peers via initial-sync); writing directly to the lower disk
// would diverge from the kernel's view and corrupt the replica.
// Mirrors the per-volume minor resolution buildVolumeResults uses
// for the same fan-out.
func drbdDevicesForMkfs(dr *intent.DesiredResource) map[int32]string {
	minor, _ := strconv.Atoi(dr.GetDrbdOptions()["minor"])

	out := make(map[int32]string, len(dr.GetVolumes()))
	for _, vol := range dr.GetVolumes() {
		out[vol.GetVolumeNumber()] = fmt.Sprintf("/dev/drbd%d", volMinorOrBase(vol, minor))
	}

	return out
}

// runStorageOnlyMkfs handles the auto-mkfs path for resources whose
// layer stack omits DRBD (`layerList=storage`, the linstor-csi
// "local" SC shape). For those there is no DRBD slot to promote and
// no peer mirroring — writes land directly on the lower disk, so
// mkfs targets the raw device path applyStorage produced. Skips
// silently when (a) the resource is diskless (no lower disk to
// format), (b) DRBD is in the stack (runAutoPromote already owns
// the promote→mkfs→demote ordering), or (c) FileSystem/Type is
// unset (no FS requested — pure block-mode PVC).
//
// linstor-csi v1.10.1's NodePublishVolume runs `fsck` then plain
// `mount(2)` on the device — there is no FormatAndMount fallback
// (see pkg/client/linstor.go lines 2287-2293). The satellite is the
// only place a CSI-provisioned local PVC can get a filesystem
// before the kubelet tries to mount it.
func (r *Reconciler) runStorageOnlyMkfs(ctx context.Context, dr *intent.DesiredResource, diskless bool, devices map[int32]string) error {
	if diskless {
		return nil
	}

	if needsDRBD(dr.GetLayerStack()) {
		return nil
	}

	if !needsMkfs(dr) {
		return nil
	}

	return r.runAutoMkfs(ctx, dr, devices)
}

// runAutoMkfs handles the RG-driven auto-mkfs path of scenario
// 9.W14. `FileSystem/Type` (and the optional `FileSystem/MkfsParams`)
// arrive resolved per volume (DesiredVolume.FileSystem, falling back to
// the resource's Props); the satellite consumes them here on the
// primary replica.
//
// Idempotency has two layers:
//
//  1. A per-RD `<rd>.mkfs.done` marker under StateDir (sibling to
//     `.md-created`) records the durable "we already finished mkfs
//     for every diskful volume" state. Cheap stat-only fast path.
//  2. Per-volume `blkid -p -o export /dev/drbd<minor>` probe
//     (probeMkfsTarget, a fail-closed `MkfsUtils.hasFileSystem`).
//     When a volume already carries a filesystem we skip mkfs on that
//     volume and adopt the existing fs — exactly upstream's behaviour;
//     when the probe cannot tell, nothing is formatted. This
//     closes Bug 311: a previous reconcile that dropped `.md-created`
//     but failed to write `.mkfs.done` (e.g. `drbdadm primary
//     --force` raced the initial-sync handshake and returned a
//     transient error) would otherwise permanently skip mkfs on
//     subsequent passes, since firstActivation goes false. The new
//     retry gate in finishDRBDApply re-enters this function; the
//     blkid probe makes that retry safe even on a volume that was
//     partially mkfs'd before the failure.
//
// SAFETY: mkfs on a populated filesystem silently destroys data. A
// replica that was not born empty (bornEmptyReplica) is never
// formatted at all. On one that was, the blkid probe is what protects
// an already-formatted volume from double-mkfs when the marker file is
// absent (manual `rm`, host rebuild that wipes /etc/drbd.d).
// DeleteResource removes the marker together with `.res` /
// `.md-created` so a re-created RD with the same name correctly
// mkfs-s again — the blkid probe sees an empty (freshly-carved)
// volume and lets mkfs run.
//
// The devices parameter maps volNumber → device path mkfs should
// target. DRBD-stacked callers pass `/dev/drbd<minor>` (mkfs MUST go
// through the kernel so writes mirror to peers); storage-only
// callers pass the raw LV/zvol/loopfile path applyStorage
// produced. A volume missing from the map is silently skipped — the
// only legitimate "missing" case is a diskless replica caller,
// which has already been early-returned by runStorageOnlyMkfs.
func (r *Reconciler) runAutoMkfs(ctx context.Context, dr *intent.DesiredResource, devices map[int32]string) error {
	if !needsMkfs(dr) {
		return nil
	}

	// Only a replica blockstor created empty is ever formatted, the way
	// LINSTOR formats only at the creation of a resource. Every other
	// replica (adopted from LINSTOR, created into an initialized RD,
	// not stamped yet) holds bytes blockstor never wrote, and its
	// missing `.mkfs.done` marker says nothing about them: the solo
	// and recovery promotes and the storage-only path all reach here
	// for it, and the probe below would be the only guard left.
	if !bornEmptyReplica(dr) {
		return nil
	}

	if r.cfg.Exec == nil || r.cfg.StateDir == "" {
		// No exec wrapper or no state dir → can't run mkfs / can't
		// drop a marker. Skip rather than fail; production always
		// wires both. The unit test that pins the no-Exec branch
		// would otherwise need to mock half a Reconciler.
		return nil
	}

	markerPath := filepath.Join(r.cfg.StateDir, dr.GetName()+".mkfs.done")

	// Phase 11.3 Stage 2: Condition-first fast-path. When the
	// dispatcher already observed `FilesystemFormatted=True` on the
	// Resource CRD, every diskful volume of this RD has already
	// passed the auto-mkfs path (either freshly mkfs'd or adopted
	// via blkid) and we can skip the per-volume blkid round-trip
	// entirely. Belt-and-braces: a stale Condition still leaves the
	// blkid probe per-volume below as the authoritative safety net
	// against double-mkfs — but with the Condition set we never
	// reach that branch.
	if dr.GetFilesystemFormatted() {
		return nil
	}

	_, statErr := os.Stat(markerPath)
	if statErr == nil {
		// Marker present → mkfs already ran on a previous activation.
		// Re-running would wipe a populated filesystem. File-marker
		// fallback for the migration window: clusters upgraded from
		// pre-11.3 Stage 2 may have a populated marker but no
		// Condition stamped yet.
		return nil
	}

	err := r.mkfsVolumes(ctx, dr, devices)
	if err != nil {
		return err
	}

	err = os.WriteFile(markerPath, nil, resFilePerm)
	if err != nil {
		return errors.Wrapf(err, "write %s", markerPath)
	}

	// Phase 11.3 Stage 2: stamp the `FilesystemFormatted=True` Status
	// Condition on the parent Resource CRD. Belt-and-braces with the
	// file marker write above: future reconciles read the Condition
	// first to short-circuit the auto-mkfs path, falling back to the
	// file presence only when the Condition is absent (cluster
	// upgraded from a pre-11.3-Stage-2 build). Stamp failure does NOT
	// fail the apply — the file marker is the transitional source of
	// truth, so a transient apiserver hiccup here just defers
	// Condition stamping to the next reconcile.
	if r.cfg.FilesystemFormattedStamper != nil {
		// Bug 344 (regression of Bug 311 followup #501): the stamper
		// SSA-patches a `Resource` object whose Name is the CRD object
		// name. Real Resource CRDs are named `<rd>.<node>` (per-node
		// sharding); passing the RD-only name made the apiserver
		// return 404 on every stamp attempt, so `FilesystemFormatted`
		// never landed on the Condition list and the cli-matrix
		// `rwx-ganesha-data-vol-mkfs` cell's Condition-assertion FAIL
		// reproduced even after the unit-test-level retry path landed.
		// Mirror the Bug 344 fix in maybeStampMetadata's caller.
		// Best-effort tolerated (file marker is the source of truth)
		// so no functional regression on a transient apiserver hiccup.
		stampErr := r.cfg.FilesystemFormattedStamper.StampFilesystemFormatted(ctx, dr.GetName(), dr.GetNodeName())
		if stampErr != nil {
			r.retryLater(dr.GetName(), bestEffortRetry)
			log.FromContext(ctx).Error(stampErr, "stamp FilesystemFormatted Condition; will retry next reconcile",
				"resource", dr.GetName(), "node", dr.GetNodeName())
		}
	}

	return nil
}

// errMkfsTargetUnknown is returned by mkfsVolumes for a device whose
// probe could not prove it empty.
var errMkfsTargetUnknown = errors.New("blkid cannot tell whether the device carries data")

// mkfsVolumes is the per-volume half of runAutoMkfs: it formats every
// volume of dr whose device the probe reads as empty, adopts every one
// that already carries a filesystem, and stops at the first one it
// cannot read.
func (r *Reconciler) mkfsVolumes(ctx context.Context, dr *intent.DesiredResource, devices map[int32]string) error {
	for _, vol := range dr.GetVolumes() {
		// Each volume carries its own type and parameters, as LINSTOR's
		// makeFileSystemOnMarked reads them; one without a type is a
		// block volume and is left alone.
		fsType := volumeFileSystemProp(dr, vol, fsTypeProp)
		if fsType == "" {
			continue
		}

		device := devices[vol.GetVolumeNumber()]
		if device == "" {
			// No device path for this volume → caller is a path that
			// has nothing to mkfs (diskless replica, missing pickup).
			// Storage-only callers always populate devices via
			// applyStorage; DRBD callers always populate via
			// drbdDevicesForMkfs. Skip rather than fail so this is a
			// hot-path safety net, not a behavioural change.
			continue
		}

		switch r.probeMkfsTarget(ctx, device) {
		case filesystemPresent:
			// Volume already carries a filesystem. Two cases land here:
			// (a) a previous reconcile mkfs'd this volume but crashed
			// before writing the marker — adopt the fs and continue;
			// (b) the operator manually formatted the device — same
			// treatment. Matches upstream LINSTOR's MkfsUtils.
			// makeFileSystemOnMarked which short-circuits on a
			// non-empty hasFileSystem result.
			continue
		case filesystemUnknown:
			// No marker is written, so the next reconcile asks again.
			return errors.Wrapf(errMkfsTargetUnknown, "refusing mkfs.%s %s", fsType, device)
		case filesystemAbsent:
		}

		cmdArgs := append(strings.Fields(volumeFileSystemProp(dr, vol, fsMkfsParamsProp)), device)

		_, err := r.cfg.Exec.Run(ctx, "mkfs."+fsType, cmdArgs...)
		if err != nil {
			return errors.Wrapf(err, "mkfs.%s %s", fsType, device)
		}
	}

	return nil
}

// probeMkfsTarget is the last check before mkfs: a low-level `blkid
// -p` on the device mkfs would write (`/dev/drbdN` while Primary, or
// the raw or LUKS device of a storage-only stack), where no DRBD
// superblock is visible. `-p` reads the device rather than the blkid
// cache and reports several signatures at once as an error instead of
// silently naming none. Upstream LINSTOR's MkfsUtils.hasFileSystem
// reads any non-zero exit as "no filesystem" and formats; here only a
// read-back "nothing found" does.
func (r *Reconciler) probeMkfsTarget(ctx context.Context, device string) probedFilesystem {
	return r.probeFilesystem(ctx, device, "-p")
}

// probedFilesystem is what a blkid probe could tell about a device.
// Only filesystemAbsent licenses a promote or a mkfs; the zero value is
// the conservative answer.
type probedFilesystem int

const (
	// filesystemUnknown: the probe could not tell, or found something
	// it cannot name (a partition table only, the DRBD signature
	// itself, an ambivalent result).
	filesystemUnknown probedFilesystem = iota
	// filesystemAbsent: libblkid looked at every signature it was
	// asked about, found none, and the start of the device reads back.
	filesystemAbsent
	// filesystemPresent: a filesystem or another non-DRBD signature
	// (LUKS, an LVM PV, swap, a RAID member) is there.
	filesystemPresent
)

// blkidNothingFound is the exit status `blkid -p` returns when it found
// no signature; blkidErrorMarker prefixes its own error lines, which
// storage.Exec folds into the returned error. Exit 2 alone does not
// prove the device empty: util-linux 2.41 also exits 2 and prints
// nothing for a path that does not exist and for a device whose reads
// fail with EIO, so probeFilesystem reads the device back before it
// believes the answer.
const (
	blkidNothingFound = 2
	blkidErrorMarker  = "blkid: error:"
)

// signatureReadBackBytes is how much of the device probeFilesystem
// reads with O_DIRECT to prove that a "nothing found" came from data
// and not from failed reads. Every filesystem blockstor formats keeps
// its superblock inside it (ext4 at 1 KiB, XFS at 0, btrfs at 64 KiB).
const signatureReadBackBytes = "1M"

// probeBackingFilesystem is the BACKING-device probe behind the BUG-028
// pre-promote decisions: the DRBD device is unopenable while Secondary,
// and with internal metadata the backing device carries the same data
// bytes from offset 0.
//
// It has to leave the DRBD prober out. libblkid stops at the first
// RAID-class signature it finds, and the DRBD meta-data superblock at
// the device tail is one, so a plain `blkid` (or `blkid -p`) on an
// internal-metadata volume reports TYPE=drbd and never the ext4 below
// it. Reading that as "no filesystem" made every adopted LINSTOR volume
// a promote+mkfs candidate (issue #265). `-n nodrbd` drops only that
// prober, so LUKS, an LVM PV, swap or a RAID member a user put on the
// volume is still seen (checked against util-linux 2.41.5 with real
// drbdmeta metadata on loop devices: metadata alone exits 2, ext4,
// crypto_LUKS, LVM2_member and swap under it report their TYPE, a
// partition table under it reports PTTYPE only).
//
// DRBD keeps the backing device open, so the page cache libblkid reads
// it through survives between probes, while replication from a peer
// writes below that cache. `blockdev --flushbufs` drops the cached
// pages first so a filesystem a peer formatted since the last probe is
// seen; if it fails the answer is Unknown.
func (r *Reconciler) probeBackingFilesystem(ctx context.Context, device string) probedFilesystem {
	_, err := r.cfg.Exec.Run(ctx, "blockdev", "--flushbufs", device)
	if err != nil {
		return filesystemUnknown
	}

	return r.probeFilesystem(ctx, device, "-p", "-n", "nodrbd")
}

// probeFilesystem runs `blkid <args> -o export device` and classifies
// the answer. Only a clean "nothing found" on a device whose start
// reads back is Absent. A TYPE other than drbd is Present. Any other
// failure, a TYPE=drbd answer, or a find it cannot name is Unknown, and
// no caller promotes or formats on Unknown.
func (r *Reconciler) probeFilesystem(ctx context.Context, device string, args ...string) probedFilesystem {
	out, err := r.cfg.Exec.Run(ctx, "blkid", append(slices.Clone(args), "-o", "export", device)...)
	if err != nil {
		var coded interface{ ExitCode() int }
		if errors.As(err, &coded) && coded.ExitCode() == blkidNothingFound &&
			!strings.Contains(err.Error(), blkidErrorMarker) && r.deviceReadsBack(ctx, device) {
			return filesystemAbsent
		}

		return filesystemUnknown
	}

	for line := range strings.SplitSeq(string(out), "\n") {
		value, ok := strings.CutPrefix(strings.TrimSpace(line), "TYPE=")
		if ok && value != "" && value != "drbd" {
			return filesystemPresent
		}
	}

	return filesystemUnknown
}

// deviceReadsBack reads the start of device with O_DIRECT, past any
// page cache, and reports whether the read succeeded. It is what tells
// blkid's "nothing found" apart from its identical answer for a missing
// path or an EIO.
func (r *Reconciler) deviceReadsBack(ctx context.Context, device string) bool {
	_, err := r.cfg.Exec.Run(ctx, "dd", "if="+device, "of=/dev/null",
		"bs="+signatureReadBackBytes, "count=1", "iflag=direct", "status=none")

	return err == nil
}

// runApplyDRBDVerb is the per-reconcile dispatch for the bring-up
// chain. First activation falls through to the SkipDisk-aware
// `drbdadm adjust` (or `adjust --skip-disk`): the .res + freshly-
// created metadata are the canonical bring-up path on master and
// existing tests pin that behaviour. Bug 319 (diskless→diskful
// flip) also routes through this arm via `diskfulFlip=true` so the
// compare_volume attach_cmd schedule has a chance to fire on a
// freshly re-stamped lower disk — even though firstActivation is
// false on the flip (metadata pre-existed from the diskless slot).
//
// The historical steady-state arm (`runBringUpOrAdjust` — kernel-
// state probe + `drbdadm up` / `drbdadm adjust` dispatch) has been
// retired in Phase 11.2.c Stage 4 step 3. The FSM shadow-dispatch
// at the top of applyDRBD now owns ActionAdjust / ActionAdjust
// SkipDisk for every non-firstActivation, non-flip pass. See the
// inline Why-comment on the steady-state branch below.
//
// Split out of applyDRBD so the orchestration function stays under
// the gocyclo budget.
func (r *Reconciler) runApplyDRBDVerb(ctx context.Context, dr *intent.DesiredResource, firstActivation, diskfulFlip bool) error {
	// Bug 319 flip stays on the legacy adjustResource call until step
	// 4 (retire createMetadata legacy) lands and the FSM owns the
	// flip transition end-to-end. The flip routes here with
	// firstActivation=false (metadata pre-existed from the diskless
	// slot) but still needs `drbdadm adjust` to fire so drb-utils'
	// compare_volume schedules attach_cmd on the freshly re-stamped
	// lower disk. The diskfulFlip=true argument suppresses the Bug
	// 280 kernel-Diskless → --skip-disk coercion inside runAdjust so
	// the attach can land.
	if firstActivation || diskfulFlip {
		return r.adjustResource(ctx, dr, diskfulFlip)
	}

	// Phase 11.2.c Stage 4 step 3: legacy runBringUpOrAdjust /
	// r.adjustResource call retired on the steady-state arm.
	//
	// Why: the FSM shadow-dispatch at the top of applyDRBD owns
	// ActionAdjust / ActionAdjustSkipDisk. The renderResFile preamble
	// inside dispatchFsmAction's adjust arm (Stage 4 step 1) ensures
	// .res is current before drbdadm adjust runs, so kernel state
	// matches the declarative spec without a second pass through this
	// site.
	//
	// drbdadm adjust is the canonical "make kernel match .res" verb —
	// naturally idempotent (Bug-287 fallback inside runAdjust still
	// re-attempts via drbdadm up on `(158) Unknown resource`). We do
	// not add any additional closed-loop recovery here; DRBD-9's own
	// resync / auto-promote logic owns post-adjust convergence, and
	// the Bug 47 / scenario 5.32 operator-down recovery loop is
	// closed by the FSM's Phase==MetadataReady → ActionUp transition
	// (retired in step 2) which observes the unloaded slot ahead of
	// any adjust attempt.
	//
	// Step 4 (retire createMetadata legacy) is the final step and
	// will also collapse the firstActivation + diskfulFlip arms
	// above into FSM dispatch once the ActionCreateMd → ActionAdjust
	// transition is wired for the flip phase.
	return nil
}

// bringUpResource runs `drbdadm up <name>` to load the kernel slot
// from the rendered .res file. Caller has already ensured .res
// exists (renderResFile) and create-md has run for diskful replicas
// (createMetadata); this helper is the third bring-up verb in the
// per-reconcile sequence, distinct from `adjustResource` which
// reconciles already-loaded kernel state.
//
// Bug 319 re-entry: if the operator flipped Spec.Flags Diskless→
// diskful but the on-disk `.md-created` marker (or
// `MetadataCreated=True` Status Condition) says metadata was
// already laid down, the kernel will refuse to up because there's
// no metadata on the LV. Detection of that flip lives at the gate
// level in applyDRBD (suppress firstActivation, force re-entry to
// createMetadata) — bringUpResource itself is ONLY the
// `drbdadm up <name>` invocation + error wrapping.
//
// The Bug-287 `(158) Unknown resource` fallback to `drbdadm up`
// inside `runAdjust` is a distinct call site and intentionally
// stays inline: it's the recovery verb in the half-torn
// kernel-slot window, not the first-load path, and its error
// wrap ("drbdadm up %s (after adjust 158 fallback)") needs to
// preserve that context.
//
// Phase 11.2.c Stage 3c: pure extract, no behaviour change. Stage 3d
// (or later) will FSM-shadow-dispatch this helper for ActionUp
// transitions at the top of applyDRBD, mirror of the renderResFile
// (Stage 2), createMetadata (Stage 3a), and adjustResource (Stage
// 3b) shadows.
func (r *Reconciler) bringUpResource(ctx context.Context, dr *intent.DesiredResource) error {
	err := r.upRecorded(ctx, dr.GetName())
	if err != nil {
		return errors.Wrapf(err, "drbdadm up %s", dr.GetName())
	}

	// Talos / minimal-distro fix: no udev daemon means DRBD's bundled
	// udev rules never fire and `/dev/drbd<minor>` is never created
	// after `drbdadm up`. The CSI publish path, e2e tests, and any
	// `drbdadm primary` consumer that opens the device via plain
	// open(2) would otherwise create a regular file in tmpfs at that
	// path and silently land all I/O in tmpfs (never touching DRBD
	// or the backing zvol/loop/lvm). EnsureDeviceNode is the
	// satellite-side replacement for the missing udev rule: idempotent,
	// safe on real-udev nodes (no-op when path is already correct).
	r.ensureDeviceNodes(ctx, dr)

	return nil
}

// ensureDeviceNodes invokes drbd.EnsureDeviceNode for every kernel
// minor the resource owns, derived from the DrbdOptions["minor"] base
// + per-volume offset (mirrors buildResVolumes' minor allocation). A
// per-volume failure is logged and asks for another pass rather than
// failing the apply: a transient EPERM / I/O hiccup must not strand
// the bring-up path, and no periodic pass comes back for it. Real
// /dev/drbd<N> creation is best-effort — if the satellite can't mknod
// (e.g. the container lacks CAP_MKNOD), the consumer's open will fail
// loudly rather than silently writing to a tmpfs file.
func (r *Reconciler) ensureDeviceNodes(ctx context.Context, dr *intent.DesiredResource) {
	baseMinor, _ := strconv.Atoi(dr.GetDrbdOptions()["minor"])

	for _, vol := range dr.GetVolumes() {
		// Per-volume minor is authoritative; fall back to
		// base+volumeNumber when unset (mid-upgrade / in-flight).
		minor := int(vol.GetMinor())
		if minor == 0 {
			minor = baseMinor + int(vol.GetVolumeNumber())
		}

		if minor <= 0 {
			// Base minor unset (DesiredResource may carry no minor
			// when the controller hasn't allocated one yet — pre-first-
			// activation). Skip: the bring-up that just succeeded can't
			// have been about THIS volume, the kernel didn't get a
			// minor to bind to.
			continue
		}

		err := r.ensureDeviceNode(minor)
		if err != nil {
			r.retryLater(dr.GetName(), bestEffortRetry)

			log.FromContext(ctx).Error(err, "ensure /dev/drbd device node",
				"resource", dr.GetName(),
				"volume", vol.GetVolumeNumber(),
				"minor", minor)
		}
	}
}

// adjustResource runs `drbdadm adjust <name>` with the right
// SkipDisk coercion: bare adjust when neither the operator prop nor
// kernel state asks for skip-disk, `--skip-disk` form when either
// signal is present. The SkipDisk arm covers both Bug 280 (kernel
// Diskless without operator prop) and operator-pinned downgrade
// (scenario 5.11).
//
// Idempotent: `drbdadm adjust` is the canonical "make kernel state
// match .res" call; safe to re-run. The caller has already ensured
// .res exists (renderResFile) and create-md has run if
// firstActivation (createMetadata). The Bug-287 fallback to
// `drbdadm up` for the `(158) Unknown resource` race lives inside
// the helper so callers don't have to know about the half-torn
// kernel-slot window.
//
// Gate computation (SkipDisk prop check + kernel-Diskless probe)
// stays inside the helper — it determines which variant to run and
// the caller must not pass that decision. `diskfulFlip` is an
// input (not an internal probe) because Bug 319 needs to suppress
// the Diskless-probe-driven SkipDisk coercion on the
// diskless→diskful transition where compare_volume must see the
// kern->disk=="none" + conf->disk path diff to schedule attach_cmd.
//
// Phase 11.2.c Stage 3b: pure extract, no behaviour change. Stage 3c
// (or later) will FSM-shadow-dispatch this helper for ActionAdjust
// and ActionAdjustSkipDisk transitions at the top of applyDRBD,
// mirror of the renderResFile (Stage 2) and createMetadata (Stage
// 3a) shadows.
func (r *Reconciler) adjustResource(ctx context.Context, dr *intent.DesiredResource, diskfulFlip bool) error {
	return r.runAdjust(ctx, dr, diskfulFlip)
}

// runAdjust dispatches to the plain `drbdadm adjust` or the
// `--skip-disk` variant based on the `DrbdOptions/SkipDisk` prop
// (scenario 5.11).
//
// Bug 280 (P1): the prop-only gate races the observer's
// SkipDisk-stamp path. When an operator runs `drbdadm detach
// --force` against the satellite shell:
//
//  1. Kernel transitions UpToDate → Diskless and emits
//     `change device disk:Diskless` on events2.
//  2. The observer's UpToDate→Diskless gate writes
//     `DrbdOptions/SkipDisk=True` onto Spec.Props.
//  3. The Diskless event also causes a Status update which fires a
//     parallel reconcile.
//
// A reconcile already in flight when the operator's command landed
// loaded `res` from the watch cache BEFORE the prop write hit the
// apiserver. Its `dr.Props` view has SkipDisk absent, the
// prop-only gate dispatches plain `drbdadm adjust`, and the disk
// re-attaches in sub-second — the operator's poll never observes
// Diskless.
//
// Probe the kernel directly via `HasDisklessVolume`: the kernel is
// the authority on the disk's current state, independent of any
// apiserver cache trail. When the kernel reports a not-attached
// state (Diskless, Detaching, or Failed) on a slot that's already
// loaded (so we're past first activation), we coerce the adjust
// onto `--skip-disk` regardless of the prop's cache visibility.
// The operator's SkipDisk-stamp is a hint that will catch up via
// the apiserver; the kernel probe closes the race window in the
// meantime. The Detaching arm closes a sub-second race window
// where `drbdsetup status` lags `drbdadm detach --force`'s kernel
// transition by reporting `disk:Detaching` rather than
// `disk:Diskless`, which the old probe missed and the next
// reconcile re-attached through.
//
// Errors from the probe fall through to the prop-only gate (the
// pre-Bug-280 behaviour) so a transient netlink hiccup doesn't
// strand the reconciler. A status that did not answer stops the
// adjust instead: the disk state is unknown, and an adjust without
// --skip-disk could reattach the disk this probe exists to keep off.
//
// Bug 287 / scenario 5.32 race: even when the FSM `KernelLoaded`
// observation reads as true (or when this path runs on first
// activation), the kernel slot can be torn down between the probe
// and the `drbdadm adjust` shell-out — that's the half-torn window
// right after an operator's `drbdadm down` finishes its kernel-side
// teardown. `drbdadm adjust` in that state issues
// `drbdsetup new-minor` without `new-resource` first and bails with
// `Failure: (158) Unknown resource`. Catch that exact error string,
// fall back to `drbdadm up <rsc>` (which always issues
// new-resource + new-minor + attach + connect), and let the next
// reconcile re-converge.
func (r *Reconciler) runAdjust(ctx context.Context, dr *intent.DesiredResource, diskfulFlip bool) error {
	skipDisk := isSkipDiskEnabled(dr)

	// Bug 319: on the diskless→diskful Spec flag flip we DELIBERATELY
	// want plain `drbdadm adjust` to attach the freshly create-md'd
	// lower disk via drb-utils' compare_volume (kern->disk=="none" +
	// conf->disk path diff schedules attach_cmd). Coercing
	// `--skip-disk` here — which Bug 280's kernel probe would
	// otherwise do because the kernel still reports Diskless — would
	// suppress exactly the attach we just created the metadata for.
	if !skipDisk && !diskfulFlip {
		diskless, probeErr := r.cfg.Adm.HasDisklessVolume(ctx, dr.GetName())
		if errors.Is(probeErr, drbd.ErrStatusTimeout) {
			return errors.Wrapf(probeErr, "probe disk state of %s before adjust", dr.GetName())
		}

		if probeErr == nil && diskless {
			skipDisk = true
		}
	}

	// Bug 278: Talos kernel upgrade leaves SkipDisk pinned from the
	// pre-upgrade defensive stamp. Upstream LINSTOR's SkipDisk is
	// operator-only; we stamped it defensively (Phase 11.3 territory
	// — Failed→Diskless trigger in the observer) and now must
	// un-stamp when the kernel re-emerges healthy after the satellite
	// reattaches.
	//
	// Why this isn't "auto-recovery beyond upstream": SkipDisk on a
	// healthy slot is an artifact OF our defensive stamping (the
	// observer's writeSkipDiskProp under observerSkipDiskFieldOwner).
	// Removing our own stamp is symmetric with stamping it — not new
	// behavior. Operator-set SkipDisk (via `linstor r prop set ...
	// SkipDisk=True` on the controller's FieldOwner) survives the
	// SSA release because the observer's owner only ever claimed its
	// own apply, not the operator's. DRBD's own resync /
	// auto-promote logic owns post-adjust convergence; we do not
	// add a closed-loop recovery here — the clear is a one-shot SSA
	// release that lets the existing FSM transition
	// (PhaseSkipDisk→PhaseRunning on !obs.SkipDiskProp) fire on the
	// next reconcile.
	//
	// Gate: SkipDisk-from-prop AND kernel NOT in Diskless state
	// (HasDisklessVolume==false). The diskful-flip arm doesn't
	// reach this since `!skipDisk && !diskfulFlip` is the only path
	// that flips skipDisk via the kernel probe — and we explicitly
	// scope the clear to the "prop-set" origin so a freshly probed
	// kernel-Diskless does NOT trigger a clear. We also gate on
	// !diskfulFlip so the Bug 319 flip path (kernel still Diskless,
	// SkipDisk prop unset) never enters the clear path.
	if isSkipDiskEnabled(dr) && !diskfulFlip && r.cfg.SkipDiskClearer != nil {
		diskless, probeErr := r.cfg.Adm.HasDisklessVolume(ctx, dr.GetName())
		if probeErr == nil && !diskless {
			// Kernel reports the local volume as non-Diskless (UpToDate
			// / Inconsistent / Outdated — all are "backing storage
			// attached"). SkipDisk on the prop is an artifact of the
			// pre-upgrade defensive stamp; release the observer's SSA
			// claim so the next dispatcher cycle re-resolves Spec.Props
			// without SkipDisk and the next reconcile dispatches plain
			// `drbdadm adjust`.
			//
			// Best-effort: a clearer error doesn't strand the reconciler
			// (the worst case is the same as not having the clearer at
			// all — the prop stays pinned and the next pass re-tries).
			if r.cfg.SkipDiskClearer.ClearSkipDisk(ctx, dr.GetName()) != nil {
				r.retryLater(dr.GetName(), bestEffortRetry)
			}
		}
	}

	skipNet, stale := r.shouldSkipNetOnAdjust(ctx, dr)
	skipNet = skipNet && !r.adjustFailedBefore(dr.GetName())

	err := r.adjustAndRecover(ctx, dr, skipDisk, skipNet)
	r.recordAdjustOutcome(ctx, dr.GetName(), skipNet, err)

	if err == nil && len(stale) > 0 {
		reportReconnectedPeers(ctx, dr.GetName(), stale)
	}

	return err
}

// adjustAndRecover runs the adjust runAdjust chose, and the recoveries
// from the two kernel races it knows (Bug 287, the tiebreaker-relocate
// bitmap wedge).
func (r *Reconciler) adjustAndRecover(ctx context.Context, dr *intent.DesiredResource, skipDisk, skipNet bool) error {
	err := r.dispatchAdjust(ctx, dr.GetName(), skipDisk, skipNet)
	if err == nil {
		// Talos / minimal-distro fix: same rationale as bringUpResource.
		// Adjust may have added a new volume (multi-volume scenario 6.5)
		// or flipped a diskless replica diskful (Bug 319) — both create
		// a new kernel minor on this node. Without udev the matching
		// /dev/drbd<minor> never appears; consumers then open the path
		// via open(2) and the kernel creates a regular file in tmpfs.
		// EnsureDeviceNode is idempotent on already-correct nodes so
		// covering the steady-state-adjust path here costs nothing.
		r.ensureDeviceNodes(ctx, dr)

		return nil
	}

	// Recover from the Bug-287 race: the kernel slot the probe just
	// saw vanished before adjust ran. `drbdadm up` is the only verb
	// that bootstraps a missing slot from a valid .res + on-disk
	// metadata; surface its error directly so the reconciler retry
	// loop can re-converge if up also fails.
	if isUnknownResourceErr(err) {
		upErr := r.upRecorded(ctx, dr.GetName())
		if upErr != nil {
			return errors.Wrapf(upErr, "drbdadm up %s (after adjust 158 fallback)", dr.GetName())
		}

		r.ensureDeviceNodes(ctx, dr)

		return nil
	}

	// Recover from the tiebreaker-relocate StandAlone wedge: a
	// diskless peer came up under a node-id whose metadata slot
	// still reads its diskful predecessor as `peer-disk:Outdated`,
	// and the kernel refuses `peer-device-options --bitmap=no` with
	// `(162) Can not drop the bitmap when both sides have a disk`
	// — see tests/e2e/tiebreaker-r-d-r-c-other-node.sh.
	if drbd.IsBitmapDropBothDisksErr(err) {
		return r.recoverFromBitmapBothDisks(ctx, dr, skipDisk, err)
	}

	return errors.Wrapf(err, "adjust %s", dr.GetName())
}

// recoverFromBitmapBothDisks answers the kernel's refusal to drop the
// bitmap of a peer the .res names diskless. The refusal comes from the
// peer's metadata slot, which still describes the diskful replica that
// held its node-id before: nothing forgot that slot when the replica
// went. LINSTOR's satellite forgets a deleted peer's slot (del-peer,
// then forget-peer); this does the same for the node-ids adjustErr
// names, then adjusts again.
//
// Only a connection that is not Connected is dropped. Nothing flows
// over it, so dropping it touches neither the local disk nor its role:
// a Primary keeps its device open, and the local replica stays up even
// when it holds the only UpToDate copy. A Connected peer's disk state is
// live rather than read from the slot, so the refusal is real (the peer
// has not detached yet) and the error goes back to the retry loop, as
// LINSTOR leaves a failed adjust. The resource is never taken down here:
// a `drbdadm down` would demote a Primary, or detach the last good
// copy, and the refusal of a device held open is the only thing that
// kept it from doing so.
//
// A single pass: if the second adjust still fails, the error goes to
// the reconciler retry loop instead of looping in place.
func (r *Reconciler) recoverFromBitmapBothDisks(ctx context.Context, dr *intent.DesiredResource, skipDisk bool, adjustErr error) error {
	dropped, err := r.forgetStalePeerSlots(ctx, dr.GetName(), drbd.BitmapDropPeerNodeIDs(adjustErr))
	if err != nil {
		return errors.Wrapf(err, "adjust %s: %s", dr.GetName(), adjustErr.Error())
	}

	if len(dropped) == 0 {
		return errors.Wrapf(adjustErr, "adjust %s", dr.GetName())
	}

	log.FromContext(ctx).Info("adjust failed with bitmap-bothdisks; forgot the peer slots and adjusting again",
		"resource", dr.GetName(), "nodeIDs", dropped)

	// The dropped slots no longer count toward --skip-net, so the
	// adjust re-adds their peers unless another peer is held
	// StandAlone on purpose.
	skipNet, _ := r.shouldSkipNetOnAdjust(ctx, dr)

	err = r.dispatchAdjust(ctx, dr.GetName(), skipDisk, skipNet)
	if err != nil {
		return errors.Wrapf(err, "adjust %s (after forgetting peer slots %v)", dr.GetName(), dropped)
	}

	r.ensureDeviceNodes(ctx, dr)

	return nil
}

// forgetStalePeerSlots drops and forgets the kernel connection of each
// node-id in nodeIDs that is not Connected, and returns the node-ids it
// dropped. A node-id the kernel holds no connection for is skipped.
func (r *Reconciler) forgetStalePeerSlots(ctx context.Context, resource string, nodeIDs []int32) ([]int32, error) {
	if len(nodeIDs) == 0 {
		return nil, nil
	}

	slots, err := r.cfg.Adm.Show(ctx, resource)
	if err != nil {
		return nil, errors.Wrap(err, "read the kernel connections")
	}

	var dropped []int32

	for _, slot := range slots {
		if !slices.Contains(nodeIDs, slot.NodeID) ||
			slot.ConnectionState == string(drbd.ConnectionStateConnected) {
			continue
		}

		// The refusal means the local replica has a disk, so its
		// metadata holds the slot.
		err := r.dropOldConnection(ctx, resource, slot.NodeID, true)
		if err != nil {
			return dropped, errors.Wrapf(err, "drop the connection to node-id %d", slot.NodeID)
		}

		dropped = append(dropped, slot.NodeID)
	}

	slices.Sort(dropped)

	return dropped, nil
}

// dispatchAdjust picks the right `drbdadm adjust` variant for the
// observed (skipDisk, skipNet) signal combination and shells out.
// Pulled out of runAdjust so the orchestration stays under gocyclo.
func (r *Reconciler) dispatchAdjust(ctx context.Context, resource string, skipDisk, skipNet bool) error {
	switch {
	case skipDisk && skipNet:
		return r.cfg.Adm.AdjustSkipNetSkipDisk(ctx, resource) //nolint:wrapcheck // caller wraps
	case skipDisk:
		return r.cfg.Adm.AdjustSkipDisk(ctx, resource) //nolint:wrapcheck // caller wraps
	case skipNet:
		return r.cfg.Adm.AdjustSkipNet(ctx, resource) //nolint:wrapcheck // caller wraps
	default:
		return r.cfg.Adm.Adjust(ctx, resource) //nolint:wrapcheck // caller wraps
	}
}

// shouldSkipNetOnAdjust probes the kernel for operator-initiated
// `StandAlone` peer connection slots. When any peer is in
// `StandAlone` AND the kernel has peer-device entries registered
// for it, the caller dispatches `drbdadm adjust --skip-net` rather
// than plain adjust — preserving the operator's manual disconnect
// across the reconcile.
//
// W12 + network-partition guard: when the operator runs
// `drbdadm disconnect <rd>` or `drbdsetup disconnect --force=yes <rd>
// <peerID>` (the documented split-brain recovery recipe + the
// iptables-partition test pre-amble), the affected peer's kernel
// connection state becomes `StandAlone` — a state the kernel will
// NOT recover from on its own (it requires operator action:
// `drbdadm connect` or one of the --discard-my-data variants).
//
// blockstor's observer-trigger channel wakes the reconciler on the
// connection-state change, the reconciler runs `drbdadm adjust`,
// and adjust's net-attach pass re-issues `drbdsetup connect` —
// undoing the operator's disconnect within ~1 s. That kills both
// the W12 recipe (the subsequent `drbdadm -- --discard-my-data
// connect` fails with `(125) Device has a net-config`) and any
// split-brain provocation a test wants to set up.
//
// Upstream LINSTOR sidesteps this by only invoking adjust when
// `drbdadm list-adjustable` reports a config difference (DrbdLayer
// .java L181-185 + L1207-1209). DRBD 9.22 ships without
// list-adjustable, so we use the equivalent kernel-state probe:
// if any peer's connection slot is currently in StandAlone, treat
// this reconcile as operator-controlled and append `--skip-net` to
// adjust. Disk-level drift convergence (volume resize, SkipDisk
// prop changes) still runs; net-attach is left for the operator to
// restore via `drbdadm connect`.
//
// Scenario 5.32 / recovery-down-reverses guard: the same `StandAlone`
// connection-state token shows up in a SECOND, semantically distinct
// case — the post-`drbdadm down` recovery window. When an operator
// runs `drbdadm down <rd>` and the reconciler revives the kernel
// slot via the Bug-287 `drbdadm up` fallback (ActionUp via FSM), a
// transient or failed handshake can leave fresh peer connection
// slots stuck in StandAlone WITHOUT peer-device entries — the
// kernel allocated the slot but the connect handshake never
// registered the per-volume peer-device table. The operator-
// disconnect case ALWAYS retains peer-device entries (kernel keeps
// the configured volumes around after `drbdadm disconnect`, only
// the connection-state flips), so the presence of at least one
// peer-device entry is the disambiguator: it is the kernel's
// "this slot was successfully negotiated at some point" marker.
//
// We therefore require BOTH StandAlone connection-state AND at
// least one peer-device entry for any volume in the desired set
// before coercing `--skip-net`. A fresh-revive StandAlone (no
// peer-devices) falls through to the bare adjust path — which
// re-issues `drbdsetup connect` and unwedges scenario 5.32
// (`tests/e2e/recovery-down-reverses.sh`).
//
// A StandAlone slot the bitmap refusal left behind is not counted
// either; see isStaleDisklessPeerSlot.
//
// Best-effort: a probe error returns false so adjust falls through
// to the existing full-adjust path (failing closed would freeze
// adjust on any transient drbdsetup hiccup). The probe is
// per-resource, so a healthy peer on a multi-peer RD still gets
// reconnected when its own slot is in Connecting/Timeout/etc.
//
// A StandAlone connection with peer devices is also what the kernel
// leaves when it drops a connection whose handshake its own
// configuration refused: a peer set up as diskless ("The peer is
// configured to be diskless but presents Inconsistent") that has
// turned diskful since, the witness a placement took over. Nobody
// disconnected that one, and --skip-net leaves both the stale peer
// options and the connection as they are, for good: the drift check
// lists the resource every interval and every pass skips the very
// change it lists. Such a connection is told apart by the plan of a
// full adjust: for a peer the operator disconnected it is the connect
// and nothing else, for this one it resets the peer's options first.
// Those connections come back as stale, and the adjust is a full one.
func (r *Reconciler) shouldSkipNetOnAdjust(ctx context.Context, dr *intent.DesiredResource) (bool, []string) {
	resource := dr.GetName()

	slots, probeErr := r.cfg.Adm.Show(ctx, resource)
	if probeErr != nil {
		return false, nil
	}

	var standAlone []drbd.KernelSlot

	for _, slot := range slots {
		if slot.ConnectionState != string(drbd.ConnectionStateStandAlone) {
			continue
		}

		if isStaleDisklessPeerSlot(dr, slot) {
			continue
		}
		// Recovery-down-reverses disambiguator: a StandAlone slot with
		// NO peer-device entry is a fresh slot that has not completed a
		// connect handshake (post-`drbdadm up` revive window). Treat
		// that as "needs full adjust" so the next `drbdadm adjust`
		// re-issues `drbdsetup connect`. Only StandAlone slots that
		// retain peer-device entries (the operator-disconnect signal)
		// trigger `--skip-net`.
		if len(slot.PeerDevicesByVolNum) == 0 {
			continue
		}

		standAlone = append(standAlone, slot)
	}

	if len(standAlone) == 0 {
		return false, nil
	}

	stale := r.standAloneWithStaleConfig(ctx, resource, standAlone)
	if len(stale) > 0 {
		return false, stale
	}

	return true, nil
}

// standAloneWithStaleConfig names the StandAlone connections of
// resource whose peer configuration a full adjust would change, sorted.
// A plan that cannot be read names none, which keeps the --skip-net an
// operator's disconnect has always had.
func (r *Reconciler) standAloneWithStaleConfig(ctx context.Context, resource string, standAlone []drbd.KernelSlot) []string {
	plan, err := r.cfg.Adm.AdjustPlan(ctx, resource)
	if err != nil {
		log.FromContext(ctx).Info("cannot read the adjust plan; keeping StandAlone connections as they are",
			"resource", resource, "error", err.Error())

		return nil
	}

	var stale []string

	for _, slot := range standAlone {
		if drbd.PlanReconfiguresPeer(plan, resource, slot.NodeID) {
			stale = append(stale, slot.Name)
		}
	}

	slices.Sort(stale)

	return stale
}

// isStaleDisklessPeerSlot reports whether slot is the StandAlone
// connection a refused `peer-device-options --bitmap=no` leaves: the
// .res names the peer diskless, yet the kernel reads a disk for it,
// because new-peer took Outdated from the metadata slot of the diskful
// replica that held the node-id before. Adjust stops at the refusal
// before it connects, so the slot stays StandAlone with its peer
// devices registered, which is also what an operator's disconnect
// looks like. Counted toward --skip-net, it kept every later adjust
// from re-issuing the options, so the refusal, and with it the
// recovery, never fired again once a recovery had failed or the
// satellite had restarted in between: the peer stayed cut off for good.
//
// An operator's disconnect of a diskless peer never looks like this: a
// connection that is not established drops a Diskless peer disk to
// DUnknown (drbd_state.c sanitize_state), so only the stale slot reads
// Inconsistent or Outdated for a peer the .res names diskless.
func isStaleDisklessPeerSlot(dr *intent.DesiredResource, slot drbd.KernelSlot) bool {
	if dr.GetDrbdOptions()["peer."+slot.Name+".diskless"] != drbdBoolPropTrue {
		return false
	}

	withDisk := []drbd.DiskState{
		drbd.DiskStateInconsistent, drbd.DiskStateOutdated,
		drbd.DiskStateConsistent, drbd.DiskStateUpToDate,
	}

	for _, state := range slot.PeerDiskStates {
		if slices.Contains(withDisk, drbd.DiskState(state)) {
			return true
		}
	}

	return false
}

// isUnknownResourceErr reports whether a drbdadm error is the
// `(158) Unknown resource` failure mode — adjust saw the kernel
// slot vanish between the satellite's probe and adjust's own
// `drbdsetup new-minor` shell-out (Bug 287 / scenario 5.32 race).
// We grep the wrapped error text rather than introducing a typed
// errno because drbdadm surfaces 158 via a textual message; the
// caller's wrap chain already preserves the verbatim stderr from
// `pkg/storage/exec.go`.
//
// Bug 291 (P1): the original predicate also accepted the bare
// substring `"unknown resource"` (case-sensitive but unanchored)
// as a fallback. That substring appears verbatim in DRBD's
// `additional info from kernel: unknown resource` diagnostic — but
// also in unrelated drbdsetup errors (`drbdsetup new-path …
// unknown resource`, `drbdsetup detach … unknown resource`, even
// LINSTOR's `ApiCallRc: unknown resource <name>` when the rest
// adapter surfaces a not-found through the same wrap chain). Any
// of those false-positive matches triggers an unconditional
// `drbdadm up`, which races a partial teardown and leaves kernel
// state half-up; the next reconcile pass loops on the same
// failure mode while peers stay Connecting/StandAlone. Tightened
// to a single canonical regex anchored on the `(158)` errno + the
// `Unknown resource` verb drbdadm-9 emits (verified verbatim
// against `drbdadm adjust` on a slot-less resource).
//
// Phase 11.4.b P1: delegates to the package-level numeric exit-code
// parser (`pkg/drbd.IsErrCode`) so future call sites can switch on
// stable drbdsetup err numbers instead of duplicating ad-hoc string
// regexes. Behaviour is preserved — the previous regex anchored on
// `(158) Unknown resource` and the numeric predicate anchors on the
// `(158)` errno; existing test fixtures cover both.
func isUnknownResourceErr(err error) bool {
	return drbd.IsUnknownResourceErr(err)
}

// seedInitialGI pre-stamps each diskful volume's freshly-created
// DRBD metadata block with the GI the controller picked from an
// UpToDate peer (Phase 8.1). When SeedFromGI is empty (fresh
// cluster, no peer to seed from) the volume is skipped — DRBD will
// fall through to the full initial-sync on first connect, which is
// the acceptable cost for the first replica in a new RD.
//
// Must be called between create-md (which writes the metadata
// block this then mutates) and drbdadm adjust (which reads the
// metadata into kernel state).
//
// Volumes in skip are left alone: their metadata was kept, not
// created, and carries a generation of its own.

func (r *Reconciler) seedInitialGI(
	ctx context.Context, dr *intent.DesiredResource, devices map[int32]string, isWinner bool, skip map[int32]struct{},
) error {
	for _, vol := range dr.GetVolumes() {
		device := devices[vol.GetVolumeNumber()]
		if device == "" {
			continue
		}

		if _, ok := skip[vol.GetVolumeNumber()]; ok {
			continue
		}

		seed, ok := r.resolveVolumeSeed(ctx, dr.GetName(), vol, dr.GetPeerHasData(), isWinner, dr.GetSkipInitialSync())
		if !ok {
			continue
		}

		err := r.seedPerPeerGI(ctx, dr, vol, device, seed)
		if err != nil {
			return err
		}
	}

	return nil
}

// seedPerPeerGI stamps the day0 GI tuple into EVERY DRBD-9 v09
// metadata node-id slot (0..drbd.NodeIDMax) for one (resource,
// volume) pair — the local node's own current_uuid slot AND every
// possible peer slot, occupied or not. DRBD 9.2+ stores current/
// bitmap UUIDs per-peer (one slot per node-id) plus the local
// `self` slot; the GI handshake on first connect compares the
// initiating node's local-slot current_uuid against the responder's
// matching peer-slot bitmap_uuid. Any slot we leave un-stamped keeps
// whatever bitmap_uuid was last written there — for a relocated /
// deleted / not-yet-visible peer that is a STALE value from a prior
// incarnation, which the handshake reads as "owe a resync toward
// that slot" → the replica enters SyncTarget for an often-0-byte
// resync that then latches behind the diskless tiebreaker's
// connection dependency and NEVER finishes (the relocate / cold-
// start "0 bits set, SyncTarget forever" stall, Bug 342 family /
// DRBD #40 Mode B).
//
// The fix mirrors upstream LINSTOR's DrbdLayer.createMetaData, which
// after `create-md --max-peers <N>` seeds GI by looping over EVERY
// node-id slot (nodeId = 0..NODE_ID_MAX) and stamps the day0 tuple
// into each — local builder for the local id, "other" builder for
// the rest — regardless of whether a peer currently occupies that
// slot. Blanketing all slots guarantees no slot is ever left with a
// stale per-peer bitmap-UUID, so the handshake can never invent a
// phantom resync.
//
// Upper bound = drbd.NodeIDMax (31), verified empirically on
// drbd-utils 9.22: `drbdmeta ... set-gi --node-id N` succeeds for
// N in 0..31 on a v09 block created with `create-md 15`
// (--max-peers=15) and hard-errors `node-id out of range (0...31)`
// for N>=32. So 0..31 covers every slot create-md sized AND every
// id the allocator (0..NodeIDMax) could ever hand out, while never
// tripping the out-of-range failure. Stamping a slot no replica uses
// is a harmless overwrite of an unused zero-GI slot; the safety it
// buys is that a late-allocated node-id
// (Bug 87) or a peer whose Status.DRBDNodeID is not yet visible at
// apply time can NEVER find its slot left stale.
//
// Bug 284 (local slot): the previous shape looped only over the
// currently-VISIBLE peers (dr.GetPeerNames()) and `continue`d on any
// peer whose node-id wasn't allocated yet — leaving the local
// current_uuid (and every unseen / late peer slot) at the random
// value `drbdadm create-md` generated. When such a peer later joined
// and connected, the handshake compared its day0 current_uuid
// against our random one → `uuid_compare()=unrelated-data` →
// `Unrelated data, aborting!` → permanent StandAlone. The blanket
// loop subsumes the explicit local-slot stamp that fix added and
// extends the guarantee to every slot.
//
// Returns the first non-nil error from drbdmeta. Every call carries
// `--node-id <X>`, so the legacy "set-gi requires --node-id" failure
// mode is structurally unreachable.
//
// One uniform seed per (resource, volume): the SAME GI string is
// stamped into every node-id slot 0..NodeIDMax. This is correct AND
// necessary because of how v09 metadata is laid out (drbd-utils
// m_set_v9_uuid / md_cpu_to_disk_09):
//
//   - the current-UUID and the consistent/up-to-date FLAGS are
//     DEVICE-LEVEL (md->current_uuid, md->flags) — shared, not
//     per-peer. Every `set-gi --node-id N` call rewrites them, so the
//     LAST call wins. Stamping the same current+flags on every slot
//     makes the loop order irrelevant and leaves the device with the
//     intended current+flags (a winner seed with a per-slot-varying
//     current would be silently clobbered by the highest node-id).
//   - only the bitmap-base UUID is PER-PEER (md->peers[N].bitmap_uuid).
//     The day0 seed paths leave it EMPTY, so the uniform stamp writes
//     bitmap-uuid 0x0 into every slot — matching upstream LINSTOR's
//     working-skip metadata (captured via `drbdmeta dump-md`: every
//     per-peer slot bitmap-uuid 0x0, resource skips the resync).
//
// So the winner seed (`current=day0, bitmap-base EMPTY, Consistent,
// UpToDate`) applied uniformly yields: shared current=day0 +
// Consistent+UpToDate flags, and every peer slot's bitmap-uuid 0x0.
// The skip-init-sync seed (`current=day0, bitmap-base EMPTY`, no flags)
// is likewise uniform. A NON-zero bitmap-base (a previous iteration
// stamped day0 there) is read by DRBD as a live out-of-sync anchor and
// triggers a full SyncTarget — the bug this seeding now avoids.
//
// Blanketing all slots (not just dr.GetPeerNames()) is the Bug 284 /
// Bug 342 invariant: it wipes stale per-peer bitmap-UUIDs out of slots
// no currently-visible peer occupies (relocated/deleted prior
// incarnation, not-yet-visible peer, late-allocated node-id) so the
// handshake can never invent a phantom resync. Upper bound NodeIDMax
// (31) is the drbdmeta hard ceiling.
func (r *Reconciler) seedPerPeerGI(ctx context.Context, dr *intent.DesiredResource, vol *intent.DesiredVolume, device string, seed drbd.GISeed) error {
	// Validate once before touching metadata so a malformed seed (e.g.
	// up-to-date with empty current) fails fast rather than mid-loop
	// with half the slots written.
	validateErr := seed.Validate()
	if validateErr != nil {
		return errors.Wrapf(validateErr, "validate GI seed vol %d", vol.GetVolumeNumber())
	}

	gi := seed.String()

	for nodeID := int32(0); nodeID <= drbd.NodeIDMax; nodeID++ {
		err := r.cfg.Adm.SetGIString(ctx, dr.GetName(), vol.GetVolumeNumber(), device, nodeID, gi)
		if err != nil {
			return errors.Wrapf(err, "set-gi vol %d node-id %d",
				vol.GetVolumeNumber(), nodeID)
		}
	}

	return nil
}

// localNodeIDFromOpts extracts this satellite's own DRBD node-id
// from the DesiredResource's flat DrbdOptions bag. The dispatcher
// writes `node-id` (no peer prefix) for the target replica from
// `Resource.Status.DRBDNodeID`. Returns ok=false when the entry is
// missing / malformed — callers then skip the local-slot stamp;
// DRBD falls through to a real initial-sync, slow but correct.
func localNodeIDFromOpts(dr *intent.DesiredResource) (int32, bool) {
	raw, ok := dr.GetDrbdOptions()["node-id"]
	if !ok || raw == "" {
		return 0, false
	}

	id, err := strconv.ParseInt(raw, 10, 32)
	if err != nil {
		return 0, false
	}

	return int32(id), true
}

// errUnresolvedLocalNodeID is the sentinel returned by
// refuseUnresolvedLocalNodeID when the controller has not yet
// allocated this node's DRBD node-id. It is wrapped into the
// per-resource Apply result so runApply requeues (applyFailureRequeue)
// rather than treating it as a hard, non-retryable failure — the id
// always arrives on a subsequent reconcile once the controller's
// allocator stamps Status.DRBDNodeID.
var errUnresolvedLocalNodeID = errors.Mark(
	errors.New("local DRBD node-id not yet allocated by controller"), ErrWaitingForController)

// refuseUnresolvedLocalNodeID is the Bug 360 prevention gate: it
// returns errUnresolvedLocalNodeID when the DesiredResource carries no
// resolvable local `node-id` in DrbdOptions. The dispatcher OMITS that
// key (rather than rendering an ambiguous `node-id 0`) whenever the
// controller has not yet stamped this node's Status.DRBDNodeID, so an
// absent/malformed key is the unambiguous "unresolved" signal.
//
// Callers MUST invoke this before ANY verb that renders the .res or
// loads it into the kernel (create-md, drbdadm up, adjust). Letting
// create-md run with a zero-defaulted id permanently burns `node-id 0`
// into the on-disk v09 metadata; once the kernel my-id is later fixed,
// `drbdsetup attach` fails `(119) ambiguous node id` forever. Refusing
// up-front — and requeuing — is the only no-data-loss prevention.
//
// A present `node-id 0` is honoured: 0 is a legitimate allocation
// (LowestFreeNodeID hands out the lowest free id, which is 0 for the
// first/freed slot), and localNodeIDFromOpts distinguishes a present
// "0" (ok=true) from an absent/empty key (ok=false).
func refuseUnresolvedLocalNodeID(dr *intent.DesiredResource) error {
	if _, ok := localNodeIDFromOpts(dr); !ok {
		return errors.WithStack(errUnresolvedLocalNodeID)
	}

	return nil
}

// errUnresolvedSkipInitialSync is the sentinel returned by
// refuseUnresolvedSkipInitialSync when the controller has not yet
// stamped Resource.Spec.SkipInitialSync. Wrapped into the per-resource
// Apply result so runApply requeues (applyFailureRequeue) — the stamp
// always arrives on a subsequent reconcile once the controller's
// allocateResourceSpecFields / ensureSkipInitSyncDecision pass commits
// it. Mirrors errUnresolvedLocalNodeID.
var errUnresolvedSkipInitialSync = errors.Mark(
	errors.New("Resource.Spec.SkipInitialSync not yet stamped by controller"), ErrWaitingForController)

// refuseUnresolvedSkipInitialSync is the skip-init-sync prevention
// gate: it returns errUnresolvedSkipInitialSync when this satellite is
// about to seed a fresh diskful replica's metadata (freshActivation)
// but the controller has not yet stamped Resource.Spec.SkipInitialSync
// (GetSkipInitialSync() == nil).
//
// SkipInitialSync is a controller-allocated, append-only Spec field
// (set to !RD.Spec.Initialized once at creation), exactly like the DRBD
// node-id / port / minor the satellite already waits for before
// bring-up. The seed decision in resolveVolumeSeed is undefined until
// it lands: a nil read forces the conservative "refuse every day0 skip"
// branch, which on a genuinely-fresh deployment elects NO UpToDate
// winner and deadlocks both diskful replicas Inconsistent. Gating the
// seed until the flag is non-nil removes the nil read entirely.
//
// Caller MUST gate this only on the fresh-diskful-first-activation case
// (freshActivation && !diskless): a diskless replica carries no
// metadata to seed, and a replica whose metadata already exists has
// already committed its seed decision — neither must be stalled.
//
// A present false (controller decided "must SyncTarget") is honoured:
// GetSkipInitialSync() returns a non-nil *bool for both true and false,
// so the gate distinguishes "stamped false" (proceed → SyncTarget) from
// "not stamped yet" (requeue).
func refuseUnresolvedSkipInitialSync(dr *intent.DesiredResource, freshActivation bool) error {
	if freshActivation && dr.GetSkipInitialSync() == nil {
		return errors.WithStack(errUnresolvedSkipInitialSync)
	}

	return nil
}

// errUnresolvedStoragePool is what applyStorage returns for a diskful
// replica whose volumes name no storage pool yet, while it is still
// within unresolvedPoolDwell. The satellite can see a fresh replica
// before the write that gives it its pool, and the pool then lands as
// an update of the Resource that runs the apply again. A pool that is
// named but has no provider on this node stays a failure: that is a
// pool this node cannot serve, not one on its way.
var errUnresolvedStoragePool = errors.Mark(
	errors.New("storage pool not yet set on the diskful replica"), ErrWaitingForController)

// checkStoragePoolsResolved holds the apply of a diskful replica any of
// whose volumes names no storage pool, before any volume is touched, so
// a replica with some pools resolved does not half-materialise. The
// hold is a wait (errUnresolvedStoragePool) for unresolvedPoolDwell and
// a failed apply after it: an empty pool is either the beat before the
// pool's write lands or a replica created or promoted without one,
// which only the operator can fix.
func (r *Reconciler) checkStoragePoolsResolved(dr *intent.DesiredResource) error {
	name := dr.GetName()

	unresolved := slices.ContainsFunc(dr.GetVolumes(), func(vol *intent.DesiredVolume) bool {
		return vol.GetStoragePool() == ""
	})
	if !unresolved {
		r.clearUnresolvedPool(name)

		return nil
	}

	dwell := r.cfg.UnresolvedPoolDwell
	if dwell <= 0 {
		dwell = unresolvedPoolDwellDefault
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	now := time.Now()

	first, ok := r.firstUnresolvedPoolAt[name]
	if !ok {
		r.firstUnresolvedPoolAt[name] = now

		return errors.WithStack(errUnresolvedStoragePool)
	}

	waited := now.Sub(first)
	if waited < dwell {
		return errors.WithStack(errUnresolvedStoragePool)
	}

	return errors.Errorf("no storage pool resolved for the diskful replica after %s: "+
		"name one with `linstor r td <node> <rd> --storage-pool <pool>`, "+
		"or set StorPoolName on the resource definition", waited.Round(time.Second))
}

// clearUnresolvedPool ends the wait for the storage pool of name: the
// pool arrived, the replica went diskless, or it is gone.
func (r *Reconciler) clearUnresolvedPool(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	delete(r.firstUnresolvedPoolAt, name)
}

// ErrWaitingForController marks the errors of the gates above that
// hold the apply until the controller stamps the replica: its DRBD
// node-id, the SkipInitialSync decision, or, for a bounded time, a
// diskful replica's storage pool. A fresh replica routinely meets them,
// since the satellite sees the Resource before the controller's pass
// that stamps it is through, and the stamp is an update of the Resource
// that runs the apply again. The apply result carries it as WaitingForController,
// and the caller treats such a result as a wait, not as a failed apply.
var ErrWaitingForController = errors.New("waiting for the controller to stamp the replica")

// WaitsForController reports whether err is one of the gates holding
// the apply until the controller stamps the replica. It goes by the
// error's identity, not its text, so a reworded gate stays a wait.
func WaitsForController(err error) bool {
	return errors.Is(err, ErrWaitingForController)
}

// gateBringUpReadiness refuses (requeues) the DRBD apply while a
// controller-allocated per-replica Spec field the satellite depends on
// is still unstamped. Extracted out of applyDRBD so the orchestrator
// stays under the gocyclo budget; runs the two prevention gates in
// order, each surfacing its own sentinel + log line.
//
// Gate 1 (Bug 360, node-id): refuse the entire first-activation — and
// every other .res-consuming verb (createMd, up, adjust) — while the
// controller has NOT yet allocated this node's DRBD node-id. The
// dispatcher omits the `node-id` key from DrbdOptions when the local
// Status.DRBDNodeID is still nil, so an absent key is the unambiguous
// "unresolved" signal (a present "0" is a legitimate allocation from
// LowestFreeNodeID and must be honoured). This gate exists even though
// waitForControllerAllocation already gates runApply: that
// controller-side gate has been observed to let a premature Apply
// through during the auto-place initial-create burst (stale informer
// cache / sibling-Watches-driven reconcile before the local Status
// patch lands). If create-md runs with my-node-id 0 it burns the kernel
// slot my-id (self-healed by reconcileKernelMyNodeID) AND —
// irrecoverably without data loss — the on-disk v09 metadata, which
// records `node-id 0`; `drbdsetup attach` then fails `(119) ambiguous
// node id` forever. The only safe cure is to never let create-md/up run
// before the allocated id is known.
//
// Gate 2 (skip-init-sync): refuse a fresh diskful replica's
// first-activation metadata seed while the controller has NOT yet
// stamped Resource.Spec.SkipInitialSync. The satellite reconciles on
// its own controller-runtime Watch, independently of the controller's
// allocate→stamp pass, so on a fresh deployment it can observe a
// Resource whose node-id/port are already stamped (Gate 1 passes) but
// whose SkipInitialSync is still nil — the allocateResourceSpecFields
// stamp lags when the parent RD's `initialized` latch isn't observable
// yet, and ensureSkipInitSyncDecision lands it only on a later
// controller pass. If the seed runs in that window, resolveVolumeSeed
// reads nil → REFUSES every day0 skip (case A AND the case-B winner
// UpToDate seed) → NO replica is seeded as the UpToDate winner → both
// diskful replicas come up Inconsistent, each PausedSyncT waiting on the
// other with no sync source → permanent deadlock. Requeuing here until
// the flag is non-nil removes the nil read entirely: resolveVolumeSeed
// is only ever reached once the controller has committed a real
// true/false decision, so the PR #20 winner-election path fires under
// SkipInitialSync==true and the offline-safe SyncTarget path fires under
// false.
//
// Gate 2 scope is minimal — never stalls a converged or non-seeding
// replica: diskless replicas carry no metadata to seed (never gated),
// and a replica whose metadata already exists (firstActivation=false:
// MetadataCreated Condition stamped or `.md-created` marker present) has
// already taken its seed decision (never gated), so steady-state
// reconciles and the diskless→diskful flip path are untouched. Only the
// fresh-diskful-first-activation case — the exact case whose seed
// decision resolveVolumeSeed makes — waits for the stamp.
func (r *Reconciler) gateBringUpReadiness(ctx context.Context, dr *intent.DesiredResource, diskless bool, mdMarkerPath string) error {
	err := refuseUnresolvedLocalNodeID(dr)
	if err != nil {
		log.FromContext(ctx).Info("deferring DRBD bring-up until the controller allocates this node's node-id",
			"resource", dr.GetName())

		return err
	}

	if diskless {
		return nil
	}

	_, mdStatErr := os.Stat(mdMarkerPath)
	freshActivation := !dr.GetMetadataCreated() && os.IsNotExist(mdStatErr)

	err = refuseUnresolvedSkipInitialSync(dr, freshActivation)
	if err != nil {
		log.FromContext(ctx).Info("skip-init-sync: deferring fresh-replica DRBD seed until controller stamps Spec.SkipInitialSync",
			"resource", dr.GetName())

		return err
	}

	return nil
}

// resolveVolumeSeed decides the single GI seed to stamp uniformly into
// every per-node-id metadata slot of a fresh replica so the resource
// reaches its initial state WITHOUT a runtime `drbdadm primary
// --force` (which mints a divergent current-UUID and forces a full
// initial sync). The seed's device-level current/flags and per-peer
// bitmap-base are applied to all slots (see seedPerPeerGI for why
// uniform is both correct and required). It maps onto the spec cases:
//
//   - peerHasData → no seed (ok=false). Bug 342 data-integrity gate:
//     a fresh replica joining an RD where a diskful peer already holds
//     committed data MUST come up Inconsistent and SyncTarget from that
//     peer. Seeding any GI here lets DRBD's handshake skip the resync
//     against a peer whose current-UUID is unrelated → `uuid_compare()=
//     unrelated-data` → permanent StandAlone (the relocate / physical
//     `r d` then `r c` case). Checked FIRST; wins over every branch,
//     including the winner branch.
//
//   - Controller-supplied SeedFromGI (Phase 8.1: copied from an
//     existing UpToDate peer) → `current = bitmap = seed`, no flags.
//     DRBD's handshake sees a true match and skips the sync. Preferred
//     over the winner branch because a real peer GI is a stronger
//     lineage anchor than the synthetic day0.
//
//   - isWinner (case B: this node is the elected initial-UpToDate
//     source and the volume is not yet initialized) → `current =
//     bitmap = day0`, Consistent + UpToDate. The flags make the
//     kernel read the replica as UpToDate after adjust — UpToDate
//     purely from metadata, no promote (that promote is the bug; it
//     minted a divergent current-UUID).
//
//     The current-UUID is day0 (NOT a fresh random GID): the winner
//     stays on the shared day0 lineage so (a) a staggered late replica
//     observing this winner's CurrentGI == day0 is recognised by the
//     seed-safety gate as a fresh day0 sibling (dispatcher
//     isDay0SeededVolume) and may take its OWN day0 skip instead of a
//     needless SyncTarget; and (b) a dual-winner election race produces
//     two identical day0 generations that agree at handshake rather
//     than two divergent random siblings that split-brain. Relocate
//     stays safe because any real write advances the source's current
//     past day0 (normal DRBD behaviour), after which the gate counts it
//     as data-bearing and a new replica correctly SyncTargets.
//
//   - Else skip-init-sync (case A: thin-backed or all-ZFS, force-
//     initial-sync not requested) → `current = bitmap = day0`, no
//     flags. Both peers present equal current-UUIDs with clean bitmaps
//     → DRBD reads "no data difference" → no sync; both reach UpToDate
//     at the kernel handshake. (Preserves blockstor's existing,
//     stand-validated skip-init-sync shape.) GATED on the kernel-truth
//     AnyConnectedPeerHasData probe: a migrate/relocate destination
//     flips diskless→diskful on a slot that is ALREADY connected to an
//     UpToDate peer, and since PR #20 that peer sits at day0 so the
//     CRD-status PeerHasData gate can't see it as data-bearing — the
//     probe catches it from kernel state and refuses the skip (→ case C
//     SyncTarget). On a fresh replica the slot is not connected yet at
//     seed time, so the probe finds nothing and the skip proceeds.
//
//   - Else (case C: thick LVM, opaque file, unknown provider, non-
//     winner, OR a flip dst with a connected data peer) → ok=false. The
//     freshly-created Inconsistent metadata is left untouched so this
//     replica resyncs from the source.
//
// Race-free: peerHasData is recomputed by the dispatcher every
// reconcile from live peer status, not a controller stamp that must
// land in Spec in time; the case-A AnyConnectedPeerHasData gate reads
// live kernel state, immune to the day0 CRD-classification ambiguity.
func (r *Reconciler) resolveVolumeSeed(ctx context.Context, resourceName string, vol *intent.DesiredVolume, peerHasData, isWinner bool, skipInitialSync *bool) (drbd.GISeed, bool) {
	if peerHasData {
		return drbd.GISeed{}, false
	}

	if seed, ok := r.restoredCloneSeed(ctx, resourceName, vol, skipInitialSync); ok {
		return seed, true
	}

	// Skip-init-sync hardening — the AUTHORITATIVE, controller-decided,
	// persisted, OFFLINE-SAFE gate (replaces the live-kernel probe that
	// follows as authority). The controller stamps Resource.Spec.
	// SkipInitialSync = !RD.Spec.Initialized ONCE at creation:
	//
	//   - nil  → not yet stamped (or a pre-upgrade CRD). Conservative
	//     default: REFUSE every day0 skip (case A AND the case-B winner
	//     UpToDate seed). The replica comes up Inconsistent and either
	//     SyncTargets a peer or waits — never falsely UpToDate-empty. A
	//     genuinely-fresh replica re-reconciles within ~1s once the
	//     controller stamps true, then takes the skip. Invariant 5.
	//   - false → controller decided this replica MUST sync (relocate /
	//     migrate-disk / extra replica joining an already-initialized
	//     RD). REFUSE the skip → SyncTarget. This holds EVEN IF the sole
	//     data-holder is offline at seed time, because the decision was
	//     read from the persisted RD.Spec.Initialized latch, not from
	//     live kernel/peer state — the core offline-safety fix.
	//   - true  → controller decided this replica may skip (fresh initial
	//     set). Fall through to the winner / day0 skip seeds below.
	//
	// The SeedFromGI case (an explicit GID the controller copied from a
	// real UpToDate peer) is NOT gated here: it anchors against a live
	// peer's real generation and is only ever stamped when no data-
	// bearing peer exists, so it remains the legitimate Phase 8.1
	// relocate-skip path.
	skipAllowed := skipInitialSync != nil && *skipInitialSync

	// Bug 397 (P0, DATA INTEGRITY): restore-aware skip gate. A
	// snapshot-restore-backed volume may take the day0 skip only when this
	// process has positive proof that it materialised the snapshot here. A
	// blank fallback, or a restart that lost the in-memory clone record,
	// holds none of the snapshot's data and must come up Inconsistent and
	// SyncTarget the real restored peer instead of latching UpToDate empty.
	// This gate is the guard itself: the controller still stamps
	// !RD.Initialized and does not decide remote-source placement here.
	// The legitimate all-clone fast path is preserved while the positive
	// clone record stands.
	//
	// It does not depend on the restore marker (SourceSnapshot): the marker
	// is taken off once one replica is UpToDate, and a replica that was
	// behind creates the volume blank after that. A generation copied from a
	// peer (SeedFromGI) is refused too. The fresh metadata is left as it is,
	// and DRBD copies the whole volume from a peer.
	if vol.GetRestored() && !r.isRestoredFromSnapshot(resourceName, vol.GetVolumeNumber()) {
		return drbd.GISeed{}, false
	}

	day0 := day0GiFor(resourceName, vol.GetVolumeNumber())

	if seed := vol.GetSeedFromGI(); seed != "" {
		// Phase 8.1 relocate-skip: the controller copied this GID from a
		// real UpToDate peer. current == bitmap-base == peer's GID means
		// "I am at the peer's generation and have no dirty bits relative
		// to it" — the long-standing, separately-validated seed-from-
		// real-peer shape (Adm.SetGI). This is NOT the fresh day0 skip
		// path; it anchors against a live peer's real generation, so the
		// bitmap-base carries that generation rather than being empty.
		return drbd.GISeed{Current: seed, BitmapBase: seed}, true
	}

	if isWinner && skipAllowed {
		// Winner seed, matched byte-for-byte to upstream LINSTOR's
		// working-skip metadata captured live via `drbdmeta dump-md` on
		// a piraeus thin resource that reaches UpToDate with ZERO
		// resync:
		//
		// Gated on skipAllowed: the case-B winner is the elected
		// initial-UpToDate source, but it must only mint the day0
		// Consistent+UpToDate metadata when the controller has confirmed
		// this is a genuinely-fresh RD (Spec.SkipInitialSync==true). If
		// the controller said "must sync" (false) or hasn't stamped yet
		// (nil), the winner falls through to case C (Inconsistent) and
		// reaches UpToDate only via a real handshake/resync — so an
		// election that races an offline data-holder can never declare
		// the empty winner authoritatively UpToDate.
		//
		//   current-uuid <day0>; flags Consistent+UpToDate;
		//   EVERY peer slot bitmap-uuid 0x0  (clean — NOT day0).
		//
		// The decisive field is the per-peer BITMAP-BASE, left EMPTY
		// (→ drbdmeta writes bitmap-uuid 0x0). DRBD's connection
		// handshake reads a zero bitmap-uuid as "no out-of-sync bits
		// relative to this peer", so with both replicas sharing the
		// same current-uuid and a clean (zero) bitmap, it concludes
		// "nothing to copy" and both go straight to UpToDate.
		//
		// The earlier shape stamped bitmap-base = day0 (a NON-zero
		// value equal to current) into every slot. DRBD then read a
		// non-zero bitmap-base as a live out-of-sync bitmap anchor and
		// flipped the peer to SyncTarget for a full ~1 GiB resync of an
		// empty thin volume — the exact bug. (Captured: ours had
		// bitmap-uuid=day0 in every slot and SyncTargeted; upstream had
		// bitmap-uuid=0x0 in every slot and skipped, same kernel.)
		//
		// current-uuid stays day0 (the shared deterministic lineage
		// anchor) — NOT a fresh random GID — so the dispatcher's
		// isDay0SeededVolume discriminator still recognises this winner
		// as a fresh day0 sibling (staggered late replica may take its
		// own skip; a dual-winner race agrees rather than split-brains).
		// Upstream uses a shared random current; day0 is the
		// blockstor-equivalent shared value and works identically at the
		// handshake (both replicas present the same current-uuid).
		return drbd.GISeed{
			Current:    day0,
			Consistent: true,
			UpToDate:   true,
		}, true
	}

	provider, ok := r.provider(vol.GetStoragePool())
	if !ok || provider == nil {
		return drbd.GISeed{}, false
	}

	if !IsThinOrZFS(provider.Kind()) {
		return drbd.GISeed{}, false
	}

	// Skip-init-sync hardening — AUTHORITATIVE gate (case A). The
	// controller-decided, persisted, offline-safe Spec.SkipInitialSync
	// is the source of truth: skip ONLY when it explicitly says true.
	// nil (unstamped / pre-upgrade) and false (relocate / migrate-disk /
	// extra replica joining an already-initialized RD) both REFUSE the
	// skip → the replica stays Inconsistent and SyncTargets the real
	// data, even when the sole data-holder is offline at seed time
	// (because the decision came from the persisted RD latch, not live
	// peer/kernel state). This closes the unsafe-probe hole the
	// kernel-truth backstop below could not: the probe only sees
	// CONNECTED peers, so an offline data-holder made it return false →
	// a fresh replica wrongly skipped → falsely UpToDate while empty.
	if !skipAllowed {
		return drbd.GISeed{}, false
	}

	// Migrate / relocate destination gate (kernel-truth backstop;
	// DEFENSE-IN-DEPTH, no longer the authoritative skip decision —
	// Spec.SkipInitialSync above owns that). Retained as a secondary
	// veto: if a peer connection already exposes committed data the
	// instant we seed, refuse the skip regardless of the Spec flag.
	//
	// The day0 skip-init-sync seed below is ONLY data-safe when this
	// replica is part of a genuinely-fresh resource — no peer is an
	// established UpToDate authority that holds the real (even if empty)
	// copy this replica must derive from. A diskless→diskful flip (the
	// `linstor r td --migrate-from` / relocate destination: a replica
	// that was a connected diskless client and is now attaching a fresh
	// lower disk) joins a resource whose Primary peer is ALREADY UpToDate.
	//
	// Since PR #20 the elected winner reaches UpToDate via `set-gi` at
	// current-uuid == day0 and STAYS there (no runtime write advances it
	// on an empty thin/ZFS volume, and `primary --force` mints no new UUID
	// on an already-UpToDate node — verified on DRBD 9.3.2 via get-gi:
	// the Primary source sits at `<day0>:0:0:0:1:1`). So the CRD-status
	// gate (dispatcher.anyDiskfulPeerHasData → PeerHasData) can no longer
	// tell that data-bearing day0 Primary apart from a never-written day0
	// sibling: isDay0SeededVolume sees CurrentGI == day0 on BOTH and
	// classifies the real authority as a fresh sibling → PeerHasData is
	// false → control reaches here. Stamping the day0 skip seed then gives
	// the destination a clean (zero) bitmap + no UpToDate flag, so DRBD
	// has neither out-of-sync bits to drive a SyncTarget nor a metadata
	// flag to declare it UpToDate → it latches Inconsistent forever (the
	// lifecycle-toggle-migrate regression).
	//
	// Use kernel truth, immune to the day0 ambiguity: if a peer connection
	// already exposes committed data (peer-disk UpToDate/Consistent/
	// Outdated), REFUSE the skip and leave the freshly-created metadata
	// Inconsistent so DRBD runs a real SyncTarget from that peer (case C).
	// On a genuinely-fresh replica the kernel slot is NOT connected yet at
	// seed time (the connection establishes during the later `drbdadm
	// adjust`), so the probe finds nothing and the skip proceeds — the
	// fresh 2-/3-replica skip-init-sync is preserved. Mirrors the
	// shouldForcePromote AnyConnectedPeerHasData backstop.
	// Bug B.4: per-volume probe. The RD-scoped variant returns
	// true if ANY peer-device on the resource is UpToDate; for a
	// `vd c` adding vol-1 to an RD whose vol-0 is already
	// UpToDate on both peers, the RD-scoped check would refuse
	// the seed for vol-1 even though vol-1's peer-devices are
	// Inconsistent. Per-volume scoping surfaces the truth about
	// the NEW volume's peer state in isolation from any
	// already-UpToDate sibling volumes.
	if r.cfg.Adm.AnyConnectedPeerHasDataForVolume(ctx, resourceName, vol.GetVolumeNumber()) {
		return drbd.GISeed{}, false
	}

	// Skip-init-sync (case A): current = day0 (shared lineage anchor),
	// bitmap-base EMPTY (zero) — same clean-bitmap shape as the winner,
	// minus the Consistent/UpToDate authority flags. Both peers present
	// the same current-uuid with a zero bitmap → DRBD reads "no data
	// difference" → no sync; both reach UpToDate at the kernel
	// handshake. (Stamping day0 into bitmap-base here was the same
	// SyncTarget-triggering bug the winner branch documents.)
	//
	// WasUpToDate (WITHOUT Consistent — the replica still attaches
	// Inconsistent and cannot be promoted): routes the attach through
	// the kernel's "was UpToDate, new region assumed zeroed" path so
	// the brand-new device (metadata la_size 0 → full size) keeps a
	// CLEAN bitmap. Without it the kernel's only other clean path
	// ("day0 volume") is gated on a non-zero rs-discard-granularity —
	// deliberately NOT rendered on loop-backed FILE_THIN (the mkfs
	// wedge) — so a flagless seed attached with the FULL device marked
	// out-of-sync and the "skip" became a full byte-copy initial sync
	// (the r-full P1 512M regression; LVM_THIN masked it because its
	// granularity is rendered).
	return drbd.GISeed{Current: day0, WasUpToDate: true}, true
}

// provider returns the provider registered for pool. The StoragePool
// controller registers pools while the Resource workers apply, and an
// unguarded map read racing that write is a fatal runtime error, not a
// recoverable one.
func (r *Reconciler) provider(pool string) (storage.Provider, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	provider, ok := r.cfg.Providers[pool]

	return provider, ok
}

// restoredCloneSeed is the seed of a replica of the restore set that was
// cloned or received here from the snapshot: it holds the snapshot's data,
// so it comes up UpToDate on its own, the way LINSTOR keeps the snapshot's
// up-to-date metadata on every replica snapshot-restore-resource creates.
// Waiting for the elected winner instead leaves the clones Inconsistent for
// good when the winner never comes up (a blank fallback, or a replica that
// cannot be created), and an Inconsistent peer is no source to sync from.
//
// The restore set is the replicas created before the restored definition
// was first used: the controller latches RD.Spec.Initialized the first time
// a replica of a restored definition is Primary, so every replica created
// after that is stamped SkipInitialSync=false and syncs from a peer, as a
// replica LINSTOR autoplaces next to a restored one does. A replica cloned
// from the old snapshot after the volume was written would otherwise come
// up UpToDate on stale data, and with the writer still at day0 (a Primary
// connected to all its peers does not rotate its current UUID) DRBD finds
// nothing to sync when they meet.
//
// The vetoes of resolveVolumeSeed come first: a peer the dispatcher knows
// holds data (checked by the caller), or one whose connection already shows
// committed data in the kernel, refuses the seed. So does anything that is
// not a fresh member of the restore set: SkipInitialSync not true, a GI the
// controller copied from a real peer, a blank fallback, or a volume this
// process did not itself clone or receive.
func (r *Reconciler) restoredCloneSeed(ctx context.Context, resourceName string, vol *intent.DesiredVolume, skipInitialSync *bool) (drbd.GISeed, bool) {
	restoredHere := skipInitialSync != nil && *skipInitialSync &&
		vol.GetSourceSnapshot() != "" && vol.GetSeedFromGI() == "" &&
		r.isRestoredFromSnapshot(resourceName, vol.GetVolumeNumber())
	if !restoredHere {
		return drbd.GISeed{}, false
	}

	if r.cfg.Adm.AnyConnectedPeerHasDataForVolume(ctx, resourceName, vol.GetVolumeNumber()) {
		return drbd.GISeed{}, false
	}

	return drbd.GISeed{
		Current:    day0GiFor(resourceName, vol.GetVolumeNumber()),
		Consistent: true,
		UpToDate:   true,
	}, true
}

// providerForResource resolves the provider that owns the named
// resource using the in-memory pool map. Returns an error when the
// resource isn't known or its pool isn't registered.
func (r *Reconciler) providerForResource(name string) (storage.Provider, error) {
	_, provider, err := r.poolForResource(name)

	return provider, err
}

// poolForResource is providerForResource that also names the pool.
func (r *Reconciler) poolForResource(name string) (string, storage.Provider, error) {
	pool, ok := r.poolOf(name)

	if !ok {
		return "", nil, errors.Errorf("resource %q not known on this satellite", name)
	}

	provider, ok := r.provider(pool)
	if !ok {
		return "", nil, errors.Errorf("storage pool %q not registered", pool)
	}

	return pool, provider, nil
}

// poolOf is the pool an applied replica of the resource was recorded in.
func (r *Reconciler) poolOf(name string) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	pool, ok := r.resourceToPool[name]

	return pool, ok
}

// rememberPool records the pool that backs a resource, so subsequent
// snapshot RPCs can route to the right provider. Multi-pool resources
// are not yet a thing — we record the first volume's pool only.
func (r *Reconciler) rememberPool(resourceName, pool string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.resourceToPool[resourceName] = pool
}

// buildResFile assembles a drbd.Resource from dr's flat option map.
// The proto carries DRBD config as a string→string map for now (the
// schema solidifies once the controller-side autoplacer feeds it); we
// honour the documented keys: `port`, `node-id`, `address`, `minor` for
// the local node, and `peer.<name>.{port,node-id,address}` per peer.
//
// localAddr is the satellite's own IP — when the controller-supplied
// `address` is the placeholder "0.0.0.0" we substitute localAddr so
// drbd-9 has a real interface to bind to.
//
// devices is volNumber → DevicePath; when present we use it as the
// disk path. Empty / missing → fall back to the LVM/ZFS-shaped
// `/dev/<pool>/<rd>_<vol>` guess, which is what works for those
// providers.
//
// autoDisk is the satellite-derived resource-scope disk options,
// autoVolumeDisk the per-volume ones (see autoDiskOptionsForVolumes);
// either may be nil.
func buildResFile(dr *intent.DesiredResource, localNode, localAddr string, devices map[int32]string, autoDisk map[string]string, autoVolumeDisk map[int32]map[string]string) (string, error) {
	body, _, err := buildResFileChecked(dr, localNode, localAddr, devices, autoDisk, autoVolumeDisk, resOptionSchemas{})

	return body, err
}

// resOptionSchemas is what this node's drbd-utils accepts in each `.res`
// section that carries operator options. A nil schema checks nothing; the
// disk one also judges the peer-device options, which drbdadm reads in a
// disk section.
type resOptionSchemas struct {
	Net     *drbd.OptionSchema
	Options *drbd.OptionSchema
	Disk    *drbd.OptionSchema
}

// buildResFileChecked is buildResFile with the options held against
// schemas, what this node's drbd-utils accepts (see dropRejectedOptions).
// It also returns why each option it left out was left out. A key no
// `.res` section takes is always left out (see splitDRBDOptions); a nil
// schema keeps every option of its section.
func buildResFileChecked(dr *intent.DesiredResource, localNode, localAddr string, devices map[int32]string, autoDisk map[string]string, autoVolumeDisk map[int32]map[string]string, schemas resOptionSchemas) (string, []string, error) {
	opts := dr.GetDrbdOptions()
	port, _ := strconv.Atoi(opts["port"])
	nodeID, _ := strconv.Atoi(opts["node-id"])
	minor, _ := strconv.Atoi(opts["minor"])

	hosts := make([]drbd.Host, 0, 1+len(dr.GetPeers()))
	hosts = append(hosts, drbd.Host{
		NodeName: localNode,
		Address:  resolveAddr(opts["address"], localAddr),
		Port:     port,
		NodeID:   nodeID,
		IsLocal:  true,
		Diskless: isDiskless(dr.GetFlags()),
	})

	for _, peer := range dr.GetPeerNames() {
		peerPort, _ := strconv.Atoi(opts["peer."+peer+".port"])
		peerNodeID, _ := strconv.Atoi(opts["peer."+peer+".node-id"])

		hosts = append(hosts, drbd.Host{
			NodeName: peer,
			Address:  resolveAddr(opts["peer."+peer+".address"], ""),
			Port:     peerPort,
			NodeID:   peerNodeID,
			Diskless: opts["peer."+peer+".diskless"] == drbdBoolPropTrue,
		})
	}

	vols := buildResVolumes(dr, devices, minor)

	sections := splitDRBDOptions(opts)
	mergeAutoDiskOptions(sections.Disk, autoDisk)
	mergeAutoVolumeDiskOptions(vols, sections.Disk, autoVolumeDisk)
	dropped := slices.Concat(sections.Dropped, dropRejectedOptions(schemas, &sections, vols))

	out, err := drbd.Build(drbd.Resource{
		Name:        dr.GetName(),
		Net:         drbd.Net{ProtocolC: true, Options: sections.Net},
		Hosts:       hosts,
		Volumes:     vols,
		Options:     sections.Resource,
		Disk:        sections.Disk,
		Handlers:    sections.Handlers,
		PeerDevice:  sections.PeerDevice,
		Connections: buildResConnections(dr, hosts),
	})
	if err != nil {
		return "", nil, errors.Wrap(err, "drbd.Build")
	}

	return out, dropped, nil
}

// optionSchemas is what this node's drbd-utils accepts in each section,
// a nil schema where drbdsetup could not say. nil accepts everything, so
// a satellite that cannot ask renders what it rendered before.
func (r *Reconciler) optionSchemas(ctx context.Context) resOptionSchemas {
	if r.cfg.Adm == nil {
		return resOptionSchemas{}
	}

	read := func(section string) *drbd.OptionSchema {
		schema, err := r.cfg.Adm.OptionSchema(ctx, section)
		if err != nil {
			log.FromContext(ctx).Info("options rendered unchecked: drbdsetup did not describe them",
				"section", section, "err", err.Error())

			return nil
		}

		return schema
	}

	return resOptionSchemas{
		Net:     read(drbd.SectionNet),
		Options: read(drbd.SectionOptions),
		Disk:    read(drbd.SectionDisk),
	}
}

// dropRejectedOptions holds every operator section against what this
// node's drbd-utils accepts and returns why each option it left out went:
// the disk sections against the disk schema (dropRejectedDiskOptions), the
// peer-device options against it too, net and the resource options block
// against their own, and the handlers against the names drbdadm runs.
func dropRejectedOptions(schemas resOptionSchemas, sections *drbdOptionSections, vols []drbd.Volume) []string {
	dropped := dropRejectedDiskOptions(schemas.Disk, sections.Disk, vols)
	dropped = append(dropped, dropRejectedSectionOptions(schemas.Disk, "peer-device", sections.PeerDevice)...)
	dropped = append(dropped, dropRejectedSectionOptions(schemas.Net, drbd.SectionNet, sections.Net)...)
	dropped = append(dropped, dropRejectedSectionOptions(schemas.Options, drbd.SectionOptions, sections.Resource)...)

	for _, name := range slices.Sorted(maps.Keys(sections.Handlers)) {
		if !slices.Contains(drbd.HandlerNames(), name) {
			delete(sections.Handlers, name)

			dropped = append(dropped, "handlers: "+name+" is not a handler drbdadm runs")
		}
	}

	return dropped
}

// dropRejectedSectionOptions removes from one section's options every one
// schema says this node's drbd-utils rejects, and returns why each went,
// named by section. A nil schema keeps them all.
func dropRejectedSectionOptions(schema *drbd.OptionSchema, section string, options map[string]string) []string {
	if schema == nil {
		return nil
	}

	var dropped []string

	for _, name := range slices.Sorted(maps.Keys(options)) {
		err := schema.Check(name, options[name])
		if err != nil {
			delete(options, name)

			dropped = append(dropped, section+": "+err.Error())
		}
	}

	return dropped
}

// dropRejectedDiskOptions removes from the resource-scope disk section
// and from each volume's own one every option schema says this node's
// drbd-utils rejects, by name or by value, and returns why each went.
//
// drbdadm reads every .res on the node for any command, so one option it
// cannot parse fails the whole file, and CheckResFile then keeps the
// resource from ever getting a .res. That is the case for an option a
// LINSTOR cluster stamped from a newer drbd-utils, or a value outside
// this one's range, on an adopted definition. LINSTOR's satellite drops
// such an option with a warning and writes the rest
// (ConfFileBuilder.checkValidDrbdOption); this does the same. A volume's
// options map is replaced, not edited, since it is the intent's.
func dropRejectedDiskOptions(schema *drbd.OptionSchema, resourceDisk map[string]string, vols []drbd.Volume) []string {
	if schema == nil {
		return nil
	}

	var dropped []string

	for _, k := range slices.Sorted(maps.Keys(resourceDisk)) {
		err := schema.Check(k, resourceDisk[k])
		if err != nil {
			delete(resourceDisk, k)

			dropped = append(dropped, err.Error())
		}
	}

	for i := range vols {
		var kept map[string]string

		for _, key := range slices.Sorted(maps.Keys(vols[i].Options)) {
			err := schema.Check(key, vols[i].Options[key])
			if err == nil {
				continue
			}

			if kept == nil {
				kept = maps.Clone(vols[i].Options)
			}

			delete(kept, key)

			dropped = append(dropped, fmt.Sprintf("volume %d: %s", vols[i].Number, err.Error()))
		}

		if kept != nil {
			vols[i].Options = kept
		}
	}

	return dropped
}

// BuildResFile renders the resource file the satellite on localNode
// writes for dr, with the storage paths guessed rather than read off the
// local devices. It lets a test check what a definition change renders
// on a node without a satellite running there.
func BuildResFile(dr *intent.DesiredResource, localNode, localAddr string) (string, error) {
	return buildResFile(dr, localNode, localAddr, nil, nil, nil)
}

// buildResConnections translates the DesiredResource's logical
// connection overrides (scenario 3.7 multi-path) into the .res
// renderer's drbd.ResourceConnection shape. Empty input returns nil
// — the renderer then falls back to the default single-host-pair
// connection block.
//
// A connection names its nodes as the request spelled them, Node-1 say,
// while the hosts carry the replicas' spec, which stores the node's CR
// name, node-1. Each node is written in the spelling of the host it names,
// so the renderer pairs the paths with their hosts.
func buildResConnections(dr *intent.DesiredResource, hosts []drbd.Host) []drbd.ResourceConnection {
	src := dr.GetConnections()
	if len(src) == 0 {
		return nil
	}

	out := make([]drbd.ResourceConnection, 0, len(src))

	for _, conn := range src {
		paths := make([]drbd.ResourcePath, 0, len(conn.Paths))

		for _, p := range conn.Paths {
			paths = append(paths, drbd.ResourcePath{
				Name:     p.Name,
				AddressA: p.AddressA,
				AddressB: p.AddressB,
			})
		}

		out = append(out, drbd.ResourceConnection{
			NodeA: hostSpelling(hosts, conn.NodeA),
			NodeB: hostSpelling(hosts, conn.NodeB),
			Paths: paths,
			// Only the net options are per connection in the .res;
			// the connection's other DRBD props stay resource-wide.
			Net: nilIfEmpty(splitDRBDOptions(conn.DrbdOptions).Net),
		})
	}

	return out
}

// nilIfEmpty answers nil for an empty map, so a connection without
// options compares equal to one that never had any.
func nilIfEmpty(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}

	return m
}

// hostSpelling answers the name of the host that node names, or node as it
// is when no host is that node.
func hostSpelling(hosts []drbd.Host, node string) string {
	for i := range hosts {
		if naming.Same(hosts[i].NodeName, node) {
			return hosts[i].NodeName
		}
	}

	return node
}

// buildResVolumes turns the per-RD DesiredVolumes into the
// drbd.Volume slice the .res renderer consumes. Pulled out of
// buildResFile to keep that function under the funlen budget.
//
// `minor` is the base /dev/drbd<N> minor for the resource; each
// volume offsets from it (volumeNumber 0 → minor, vol 1 → minor+1,
// …). The disk path follows applyStorage's devices map when set
// (the kernel actually opens that path); empty falls through to
// the LVM/ZFS-shaped `/dev/<pool>/<rd>_<vol5digits>` guess so
// providers that don't surface a devicePath still get a working
// .res. The meta-disk path is the scenario 6.18
// `StorPoolNameDrbdMeta` carve — see Volume.MetaPool godoc.
// volMinorOrBase returns the volume's authoritative per-volume minor
// (DesiredVolume.Minor, sourced from RD.Spec.VolumeDefinitions), or
// the legacy base+volumeNumber derivation when the controller hasn't
// stamped a per-volume minor yet (mid-upgrade / in-flight reconcile).
func volMinorOrBase(vol *intent.DesiredVolume, base int) int {
	if m := int(vol.GetMinor()); m != 0 {
		return m
	}

	return base + int(vol.GetVolumeNumber())
}

func buildResVolumes(dr *intent.DesiredResource, devices map[int32]string, minor int) []drbd.Volume {
	vols := make([]drbd.Volume, 0, len(dr.GetVolumes()))

	for _, vol := range dr.GetVolumes() {
		disk := devices[vol.GetVolumeNumber()]
		if disk == "" {
			disk = fmt.Sprintf("/dev/%s/%s_%05d", vol.GetStoragePool(), dr.GetName(), vol.GetVolumeNumber())
		}

		// External-metadata path (scenario 6.18). When MetaPool is set
		// we emit `meta-disk <path>;` against a sibling LV named
		// `<rd>_<vol5digits>_meta` on that pool. Path shape matches
		// the data volume's LVM/ZFS guess — `/dev/<pool>/<lv>` — so
		// the renderer doesn't need a second devices-map round trip.
		// applyStorage carves the LV (or its provider equivalent)
		// before this renders, so the file is always rendered with a
		// path that resolves on disk; create-md fails fast otherwise.
		metaDisk := ""
		if mp := vol.GetMetaPool(); mp != "" {
			metaDisk = fmt.Sprintf("/dev/%s/%s_%05d_meta", mp, dr.GetName(), vol.GetVolumeNumber())
		}

		// Per-volume minor is authoritative (RD.Spec.VolumeDefinitions
		// → DesiredVolume.Minor). Fall back to base+volumeNumber only
		// when the controller hasn't stamped a per-volume minor yet
		// (mid-upgrade / in-flight reconcile).
		volMinor := int(vol.GetMinor())
		if volMinor == 0 {
			volMinor = minor + int(vol.GetVolumeNumber())
		}

		vols = append(vols, drbd.Volume{
			Number:   int(vol.GetVolumeNumber()),
			Device:   fmt.Sprintf("/dev/drbd%d", volMinor),
			Disk:     disk,
			MetaDisk: metaDisk,
			Minor:    volMinor,
			Options:  vol.GetDiskOptions(),
		})
	}

	return vols
}

// drbdOptionSections holds the per-section maps splitDRBDOptions
// produces. Each map corresponds to one `.res` block; the renderer
// consumes them in writeNet / writeOptions / writeNamedBlock /
// per-connection disk{}. See SectionFor for the routing decision.
type drbdOptionSections struct {
	Net        map[string]string
	Resource   map[string]string
	Disk       map[string]string
	PeerDevice map[string]string
	Handlers   map[string]string

	// Dropped says why each DrbdOptions key no section takes was left
	// out of the .res.
	Dropped []string
}

// splitDRBDOptions partitions the satellite-received drbd_options bag
// into per-section maps. Per-replica wiring (port/node-id/peer.*.…)
// is dropped — those are not user-tunable knobs.
//
// Routing uses `drbd.SectionFor`, which maps each
// `DrbdOptions/<Section>/<Key>` to the right `.res` block:
//
//   - `DrbdOptions/Net/*`     → `net { }`         (Net)
//   - `DrbdOptions/Disk/*`    → `disk { }`        at resource scope
//   - `DrbdOptions/Handlers/*` → `handlers { }`   at resource scope
//   - `DrbdOptions/PeerDevice/*` → `disk { }`     inside each connection
//   - `DrbdOptions/Resource/*` → `options { }`
//
// A key under any other section (`DrbdOptions/AutoSnapshot/Keep`, a typo
// of `AutoSnapshot/Keep`), or with a further `/` in its option name, is
// left out and reported in Dropped. It used to land in options{}, where
// drbdadm refused the whole file, so every replica of the definition
// failed each apply until the key was deleted. LINSTOR's satellite renders
// only those five namespaces and drops what its whitelist does not list
// (ConfFileBuilder.checkValidDrbdOption).
//
// The renderer writes the keys verbatim with the
// `DrbdOptions/<Section>/` prefix stripped — that's the form drbdadm
// expects.
//
// Section-less keys (`DrbdOptions/<Key>` with nothing after the
// prefix beyond a single segment) are LINSTOR-controller-only props
// — e.g. `DrbdOptions/AutoEvictAllowEviction` is consumed by the
// LINSTOR controller's auto-eviction logic, NOT by DRBD. Writing
// those into the .res file makes drbdadm fail with "expected:
// cpu-mask | on-no-data-accessible | ... but got: <name>". Drop
// them on the satellite side; the convention upstream is the same.
// The exception is DrbdOptions/auto-verify-alg, which upstream renders
// as `verify-alg` when none is set explicitly (drbd.FillAutoVerifyAlg).
//
// Bug 258: prior to this routing rewrite, `Disk`, `Handlers` and
// `PeerDevice` keys all collapsed onto the resource-level options{}
// map, where drbd-9 rejected them at parse time ("expected: …
// got: on-io-error") — wedging the reconciler on any
// `linstor rd sp <rd> DrbdOptions/Disk/on-io-error detach` (a common
// operator action).
func splitDRBDOptions(opts map[string]string) drbdOptionSections {
	out := drbdOptionSections{
		Net:        map[string]string{},
		Resource:   map[string]string{},
		Disk:       map[string]string{},
		PeerDevice: map[string]string{},
		Handlers:   map[string]string{},
	}

	for key, value := range opts {
		rest, ok := strings.CutPrefix(key, drbd.PropPrefix)
		if !ok {
			continue
		}

		section, rawKey, hasSection := strings.Cut(rest, "/")
		if !hasSection {
			// LINSTOR-only key (no DRBD section subpath); these
			// don't belong in the rendered .res. See doc comment.
			continue
		}

		target := out.sectionMap(section)
		if target == nil || strings.Contains(rawKey, "/") {
			out.Dropped = append(out.Dropped, key+": no .res section takes it")

			continue
		}

		target[rawKey] = value
	}

	// The one section-less key that does reach the .res: LINSTOR's
	// automatic verify algorithm stands in for an unset verify-alg.
	drbd.FillAutoVerifyAlg(out.Net, opts)

	slices.Sort(out.Dropped)

	return out
}

// sectionMap is the map a `DrbdOptions/<section>/` key renders into, nil
// for a section the .res has no block for. The section is matched without
// regard to case, as drbd.SectionFor matches it.
func (s *drbdOptionSections) sectionMap(section string) map[string]string {
	switch strings.ToLower(section) {
	case "net":
		return s.Net
	case "disk":
		return s.Disk
	case "peerdevice", "peer-device":
		return s.PeerDevice
	case "handlers":
		return s.Handlers
	case "resource":
		return s.Resource
	default:
		return nil
	}
}

// mergeAutoDiskOptions folds the satellite-derived thin-aware-resync
// disk options (autoDiskOptions: rs-discard-granularity /
// discard-zeroes-if-aligned) into the operator-supplied `disk { }`
// section. An OPERATOR-set value ALWAYS wins — if the operator pinned
// `DrbdOptions/Disk/rs-discard-granularity` (already present in dst
// after splitDRBDOptions), we leave it untouched. The auto value only
// fills keys the operator left unset. Nil/empty auto map is a no-op.
//
// Operator-override precedence mirrors upstream LINSTOR, where the
// auto-* managers (CtrlRscDfnApiCallHelper) skip a volume whose
// rs-discard-granularity was set by hand.
func mergeAutoDiskOptions(dst, auto map[string]string) {
	for k, v := range auto {
		if _, set := dst[k]; set {
			continue
		}

		dst[k] = v
	}
}

// mergeAutoVolumeDiskOptions folds the per-volume derived disk options
// into each volume's own disk section. A value the operator set at
// resource scope wins over the derived one, the same rule
// mergeAutoDiskOptions keeps; one set for the volume itself cannot
// collide, since a volume whose definition sets a discard option has
// nothing derived (definitionDecidesDiscard). The volume's options map
// is replaced, not edited, since it is the intent's.
func mergeAutoVolumeDiskOptions(vols []drbd.Volume, resourceDisk map[string]string, auto map[int32]map[string]string) {
	for i := range vols {
		derived := auto[int32(vols[i].Number)] //nolint:gosec // a DRBD volume number fits int32
		if len(derived) == 0 {
			continue
		}

		opts := maps.Clone(vols[i].Options)
		if opts == nil {
			opts = map[string]string{}
		}

		for k, v := range derived {
			if _, set := resourceDisk[k]; set {
				continue
			}

			opts[k] = v
		}

		vols[i].Options = opts
	}
}

// drbdAddrPlaceholder is what the controller stamps on a Resource
// before it learns each satellite's pod IP — `resolveAddr`
// substitutes the satellite's own IP whenever it sees this value.
const drbdAddrPlaceholder = "0.0.0.0"

// drbdBoolPropTrue mirrors dispatcher.boolPropTrue — the literal
// `true` the dispatcher stamps on flag-like drbd_options keys. We
// inline rather than re-export to keep `pkg/satellite` from
// importing `pkg/dispatcher` just for one constant.
const drbdBoolPropTrue = "true"

// skipDiskPropKey and skipDiskPropValue mirror upstream linstor's
// `ApiConsts.NAMESPC_DRBD_OPTIONS + "/" + ApiConsts.KEY_DRBD_SKIP_DISK`
// and `ApiConsts.VAL_TRUE` constants. Scenario 5.11: the
// satellite-side observer stamps `DrbdOptions/SkipDisk=True` onto
// Resource.Spec.Props when the kernel reports `disk:Failed`; this
// reconciler reads the prop and gates `drbdadm adjust --skip-disk`
// onto its presence. Constants kept here (rather than re-exported
// from `pkg/satellite/controllers`) so the reconciler's gate
// doesn't pick up a controllers-package import cycle.
const (
	skipDiskPropKey   = "DrbdOptions/SkipDisk"
	skipDiskPropValue = "True"
)

// isSkipDiskEnabled reports whether the observer (or an operator
// via `linstor r sp <n> <r> DrbdOptions/SkipDisk True`) has marked
// this replica's lower disk as failed. The check covers both
// landing spots:
//
//   - `dr.DrbdOptions`: the dispatcher pulls every `DrbdOptions/...`
//     key out of `Spec.Props` and folds it into the per-replica
//     DrbdOptions bag before calling Apply. The production path
//     therefore reads the prop from here.
//   - `dr.Props`: the satellite reconciler unit tests build
//     DesiredResource directly without running through the
//     dispatcher's split; tests that pin the SkipDisk gate need
//     a shape that doesn't require re-implementing dispatcher
//     internals.
//
// Case-insensitive compare to mirror upstream's
// `VAL_TRUE.equalsIgnoreCase` so operators who set the prop
// manually with lower-case "true" get the same behaviour the
// observer's canonical "True" produces.
func isSkipDiskEnabled(dr *intent.DesiredResource) bool {
	if strings.EqualFold(dr.GetDrbdOptions()[skipDiskPropKey], skipDiskPropValue) {
		return true
	}

	return strings.EqualFold(dr.GetProps()[skipDiskPropKey], skipDiskPropValue)
}

// resolveAddr substitutes the satellite's own IP whenever the
// controller-supplied address is the placeholder (which it is until
// the controller starts learning each satellite's pod IP and passing
// it down). Empty fallback returns the placeholder unchanged so unit
// tests don't blow up the way a missing override would.
func resolveAddr(supplied, fallback string) string {
	if supplied == "" || supplied == drbdAddrPlaceholder {
		if fallback != "" {
			return fallback
		}
	}

	return supplied
}

// isInactive returns true when the operator has called
// `linstor r deactivate` on this replica. The reconciler keeps
// storage and the .res file intact and just drops the kernel
// resource via `drbdadm down`. Activation reverses it without
// losing port/node-id allocations.
func isInactive(flags []string) bool {
	return slices.Contains(flags, "INACTIVE")
}

// isDiskless returns true when the DRBD-layer "DISKLESS" flag is set.
// Diskless replicas live entirely in DRBD memory and have no backing
// storage, so the reconciler must skip the storage path for them.
func isDiskless(flags []string) bool {
	return slices.Contains(flags, "DISKLESS")
}

// buildVolumeResults assembles per-volume devicePath entries for
// the ResourceApplyResult, choosing the path the consumer should
// see:
//
//   - When DRBD is in the layer stack, the consumer-facing device
//     is `/dev/drbd<minor>` regardless of the lower-disk path
//     (loop/LV/zvol/dm-crypt). drbdMinor + volumeNumber follow
//     the dispatcher's per-replica allocation.
//   - When DRBD is not in the stack (LayerStack=["STORAGE"] or
//     ["LUKS","STORAGE"]), the consumer sees the raw storage /
//     dm-crypt device — that's exactly what `devices` already
//     holds after applyStorage + maybeLUKS.
//   - A DISKLESS replica with DRBD gets the same `/dev/drbd<minor>`:
//     the DRBD device is the consumer-facing one whether the data is
//     local or reached over the network, and LINSTOR reports it for a
//     diskless volume too. linstor-csi's ControllerPublishVolume of a
//     remote (diskless) attach reads exactly that path and fails the
//     attach without one. A DISKLESS replica without DRBD has no
//     device at all, so it gets no Volumes entries.
//
// Each entry carries the size applied (appliedSizeKib); the bool reports
// a volume whose grow has not reached its device yet.
func (r *Reconciler) buildVolumeResults(
	ctx context.Context, dr *intent.DesiredResource, devices map[int32]string, diskless, withDRBD bool,
) ([]*intent.ResourceApplyVolumeResult, bool) {
	if diskless && !withDRBD {
		return nil, false
	}

	out := make([]*intent.ResourceApplyVolumeResult, 0, len(dr.GetVolumes()))
	growPending := false

	for _, vol := range dr.GetVolumes() {
		dev, ok := devices[vol.GetVolumeNumber()]

		if withDRBD {
			dev, ok = drbdDevicePath(dr, vol), true
		}

		if !ok {
			continue
		}

		applied, pending := r.appliedSizeKib(ctx, dr, vol, dev, r.growStepOf(dr.GetName(), vol.GetVolumeNumber()))
		growPending = growPending || pending

		out = append(out, &intent.ResourceApplyVolumeResult{
			VolumeNumber:   vol.GetVolumeNumber(),
			DevicePath:     dev,
			AppliedSizeKib: applied,
		})
	}

	return out, growPending
}

// recordGrowStep stores the grow step this pass took for the volume (see
// growSteps).
func (r *Reconciler) recordGrowStep(rdName string, vn int32, step growStep) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if step.pending {
		r.growSteps[growKey(rdName, vn)] = step
	} else {
		delete(r.growSteps, growKey(rdName, vn))
	}
}

// growStepOf returns what recordGrowStep stored this pass.
func (r *Reconciler) growStepOf(rdName string, vn int32) growStep {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.growSteps[growKey(rdName, vn)]
}

// resFilePerm is the on-disk mode for /etc/drbd.d/<name>.res. drbd is
// happy with 0o644; the file does not contain secrets the way auth-keys
// would (shared-secret is in /etc/drbd.d/global_common.conf, written
// once at install time).
const resFilePerm = 0o644
