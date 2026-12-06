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

package controllers

import (
	"context"
	"time"

	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/cozystack/blockstor/pkg/qsd/server"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/satellite"
	"github.com/cozystack/blockstor/pkg/satellite/stream"
	"github.com/cozystack/blockstor/pkg/sharedlun/attacher"
	"github.com/cozystack/blockstor/pkg/sharedlun/member"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
	"github.com/cozystack/blockstor/pkg/storage"
)

// Config carries the bits the four reconcilers need beyond what
// the controller-runtime manager wires for them automatically.
// Mirrors the existing `pkg/satellite.ReconcilerConfig` shape:
// the apply-chain on a Resource event ultimately invokes the
// pre-existing `pkg/satellite.Reconciler.applyOne` body via the
// `Apply` shim, so we hold one and reuse it.
type Config struct {
	// NodeName is the satellite's own name. The Resource +
	// StoragePool reconcilers filter `Spec.NodeName == NodeName`
	// at the predicate layer; the Snapshot reconciler checks
	// `Spec.Nodes ∋ NodeName` inside its reconcile body.
	NodeName string

	// Apply is the existing satellite reconciler — the one that
	// today serves the gRPC `ApplyResources` handler and owns
	// the storage + DRBD + LUKS chain. Phase 10.1 reuses it so
	// the controller-runtime path doesn't duplicate logic.
	Apply *satellite.Reconciler

	// Exec is the shell-out interface the StoragePool reconciler
	// hands to `satellite.NewProviderFromKind` when materialising
	// a Provider instance from a StoragePool CRD. Production
	// wires `storage.RealExec{}`; tests inject `storage.FakeExec`.
	Exec storage.Exec

	// APIReader is a direct apiserver reader that bypasses the
	// informer cache. Bug 65: handleDelete must re-read the
	// Resource's finalizer slice right before stripping ours so
	// concurrent finalizer edits (controller force-strip, external
	// actors) are preserved rather than clobbered by an Update
	// built off a cache-trailed snapshot. Production is wired from
	// `mgr.GetAPIReader()` in NewManager; unit tests can leave it
	// nil and the reconciler falls back to the cached client.
	APIReader client.Reader

	// Recorder emits the apply's Events on the Resource: a Warning for
	// every failed apply, including one the satellite refused to carry
	// out over data, a Normal one for an apply that went through after
	// failures, a Warning for an apply that has waited more than a
	// minute for the controller's stamp, and a Warning for a StandAlone
	// connection the apply set up again because the kernel held it with
	// a stale peer configuration, so they reach `kubectl describe`
	// rather than only the satellite log. Production is wired
	// from the manager in NewManager; nil skips the Events.
	Recorder events.EventRecorder

	// Namespace is where the controller-side Secrets live — in
	// particular the cluster master passphrase Secret stamped by
	// `linstor encryption create-passphrase` (Bug 023: the
	// ResourceReconciler reads it so the LUKS layer receives the
	// key the upstream-standard flow set, not just the legacy
	// plaintext controller prop). Production wires it from
	// cmd/satellite/main.go ($POD_NAMESPACE, then the kustomize
	// default `blockstor-system`); unit tests can leave it empty,
	// which disables the Secret lookup entirely.
	Namespace string

	// HealthProbeBindAddress is the address the manager's healthz /
	// readyz HTTP endpoints bind to. Empty disables the probe
	// server (controller-runtime default). Production wires
	// `:8081` from cmd/satellite/main.go; tests typically leave it
	// empty so the probe server doesn't race port bindings between
	// parallel runs.
	HealthProbeBindAddress string

	// ReconcileTrigger is the channel the ObserverRunnable emits
	// `event.GenericEvent` onto whenever a kernel-state change for
	// a local Resource lands (resource lifecycle, role, disk, conn,
	// repl). The ResourceReconciler attaches it as an additional
	// WatchesRawSource input so satellite-side recovery decisions
	// (Phase 11.7) wake on observed state even when no apiserver
	// write fires a Generation bump.
	//
	// Production wires it from `NewManager.ensureWiredDefaults`
	// with a buffered channel of `reconcileTriggerBuffer` slots
	// shared between the observer (producer) and the reconciler
	// (consumer). Unit tests can leave it nil and the wiring
	// short-circuits — neither Watches consumer nor producer fires.
	ReconcileTrigger chan event.GenericEvent

	// ApplyLocks keeps the startup MetadataCreated backfill off a
	// resource while its apply pass runs; see ResourceLocks.
	// NewManager wires one shared by both. Left nil, nothing is
	// locked.
	ApplyLocks *ResourceLocks

	// Incarnation names this satellite process. The heartbeat stamps it
	// on the Node and the observer on every Resource status it writes,
	// so a read can tell the running satellite's reports from those an
	// earlier process left behind before a crash or reboot.
	//
	// Production wires a fresh random value from
	// `NewManager.ensureWiredDefaults`. Left empty, nothing is stamped
	// and reads treat every stored report as current.
	Incarnation string

	// UeventListener is the optional source of kernel block-device
	// uevents the PhysicalDeviceDiscoveryRunnable reacts to. The
	// satellite's cmd/satellite/main.go opens
	// `NETLINK_KOBJECT_UEVENT` and passes the listener here; if
	// the syscall fails (CAP_NET_ADMIN missing, container
	// restriction, non-Linux dev build), the field stays nil and
	// the discovery loop runs in pure-polling mode. Unit tests can
	// inject a fake notifier with a buffered channel so they can
	// pin the burst-debounce / reacts-within-deadline behaviour
	// without opening a real netlink socket.
	UeventListener UeventNotifier

	// StreamTLS is the mutual TLS the cross-node snapshot fetcher dials
	// peer satellites with. Not configured, nothing is fetched and a
	// restore on this node falls back to a DRBD resync.
	StreamTLS stream.TLSFiles

	// ResourceWorkers is how many local Resources the satellite applies
	// at once. Zero takes DefaultResourceWorkers.
	ResourceWorkers int

	// DriftCheckInterval is how often the satellite asks drbdadm which
	// resources the kernel no longer runs as configured; zero means
	// driftCheckInterval.
	DriftCheckInterval time.Duration

	// Workarounds turns the satellite's DRBD workarounds on and off
	// (drbd_workarounds.go). The zero value turns them all off;
	// cmd/satellite wires DefaultWorkaroundsConfig adjusted by its flags.
	Workarounds WorkaroundsConfig

	// SharedLVM runs the LVM commands on shared volume groups
	// (docs/shared-lun.md). Production wires vg.Commands over Exec.
	SharedLVM vg.LVM

	// SharedDevices finds a shared space's PVs on this node. Production
	// wires vg.SysfsDevices over Exec.
	SharedDevices member.Devices

	// SharedGuards order the shared orphan sweep of a space against the
	// syncs of that space's replicas (attacher.Attacher.Guards).
	// NewManager makes them; nil orders nothing.
	SharedGuards *attacher.Guards

	// ProbeHost lists what a probe of a pool's backing reads of the host
	// (docs/storage-pool-lost.md 4.4); nil means dmsetup, losetup and
	// /dev/zvol over Exec. Tests set it.
	ProbeHost satellite.HostView

	// KernelStatus reads the DRBD disk states a probe checks; nil means
	// drbdsetup over Exec. Tests set it.
	KernelStatus KernelStatusReader

	// QSDStateDir is the state directory of the node's blockstor-qsd
	// pod: its socket and the permit files (docs/shared-lun-qcow2.md
	// 5.3). Empty means qcow2 volumes are neither created nor served on
	// this node.
	QSDStateDir string

	// QSDVisibility reads whether the qsd pod can serve qcow2 volumes,
	// sees QEMU's locks and counts flushes; nil means the pod at
	// QSDStateDir. Tests set it.
	QSDVisibility QSDVisibility

	// SharedCheckWait bounds the pool pass's check of a shared pool
	// (member.PoolChecks); zero means member.CheckPoolWait. Tests set it.
	SharedCheckWait time.Duration

	// ProbeWait bounds the probe of a pool's backing for `sp lost`;
	// zero means the package's ProbeWait. Tests set it.
	ProbeWait time.Duration
}

// QSDVisibility is the qsd pod's GET /v1/health and GET /v1/visibility.
type QSDVisibility interface {
	Health(ctx context.Context) (server.Health, error)
	Visibility(ctx context.Context) (supervisor.Visibility, error)
}

// DefaultResourceWorkers is how many local Resources the satellite applies
// at once unless told otherwise. A pass is mostly drbdadm and drbdmeta
// waiting on the disks and the network, and after a reboot every replica of
// the node needs one, so one pass at a time makes the node rejoin in the sum
// of its passes. The DRBD kernel serialises administration per resource, not
// across resources, and the controller never hands one Resource to two
// workers, so different resources go in parallel; the bound keeps the burst
// of attaches and apiserver reads at a cold start to a few at a time.
const DefaultResourceWorkers = 8

// resourceWorkers is ResourceWorkers with the default applied.
func (c *Config) resourceWorkers() int {
	if c.ResourceWorkers > 0 {
		return c.ResourceWorkers
	}

	return DefaultResourceWorkers
}
