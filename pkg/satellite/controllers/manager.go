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
	"time"

	"github.com/cockroachdb/errors"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/uuid"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/drbd"
	"github.com/cozystack/blockstor/pkg/passphrase"
	"github.com/cozystack/blockstor/pkg/satellite/stream"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

// reconcileTriggerBuffer bounds the observer → reconciler trigger
// channel. The producer is the ObserverRunnable's per-events2 frame
// loop (resource / device / connection / peer-device kinds); the
// consumer is the ResourceReconciler's WatchesRawSource input. A
// reconnect-storm on a multi-peer RD can burst dozens of frames per
// second; 64 leaves comfortable headroom for c-r's per-resource
// debouncer to coalesce them before the channel backs up. Drops on
// full are non-fatal — the observer's 5-second resync ticker is the
// belt-and-braces re-emit, and c-r's RequeueAfter already covers any
// dropped wake-up against the next Status frame.
const reconcileTriggerBuffer = 64

// scheme carries the runtime types this manager understands —
// blockstor CRDs + the core Kubernetes types (Secrets for
// passphrases / shared-secret references the satellite reads
// directly). Package-level state matches controller-runtime's
// own convention (`cmd/controller/main.go` does the same on
// the controller side).
//
//nolint:gochecknoglobals // package-init scheme registry, controller-runtime convention
var scheme = runtime.NewScheme()

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(blockstoriov1alpha1.AddToScheme(scheme))
}

// NewManager constructs a controller-runtime manager wired
// with all four satellite-side reconcilers. The caller is
// expected to call `mgr.Start(ctx)` to begin reconciling.
//
// `restCfg` is typically the in-cluster config the satellite's
// DaemonSet pod gets from its ServiceAccount; for local dev /
// envtest the caller passes the test environment's REST config.
//
// `cfg.Apply` is the existing `pkg/satellite.Reconciler` (the
// one the gRPC `ApplyResources` consumer drives today). The
// satellite-side reconcilers translate the CRD events into
// `Apply.Apply([...DesiredResource])` calls so the storage +
// DRBD + LUKS chain stays a single code path during the
// migration.
//
// Phase 10.1. The reconcilers in this package are scaffolded
// but not yet wired into `agent.Run`; this `NewManager` exists
// so tests can validate the registration + filter-predicate
// plumbing independently of the agent's gRPC-server-still-
// running mainline.
func NewManager(restCfg *rest.Config, cfg *Config) (manager.Manager, error) {
	err := validateConfig(cfg)
	if err != nil {
		return nil, err
	}

	// Bug 285: bound the manager's stop sequence so a wedged
	// reconciler / Runnable can't keep the satellite container
	// alive past the DaemonSet rolling-update grace window.
	// terminationGracePeriodSeconds is 30 s; pre-Stop has already
	// consumed up to 25 s of that running `drbdadm down`, so the
	// manager only has ~5 s of headroom before kubelet escalates
	// to SIGKILL. 10 s is generous for the in-flight Reconciles
	// + informer cache shutdown and still fires well before
	// kubelet would have to SIGKILL the container — a SIGKILL
	// during DaemonSet rollout leaves the next satellite
	// incarnation observing the rolling-upgrade scenario's
	// stuck-state pattern from `memory/blockstor_drbd_stuck_state.md`.
	gracefulShutdownTimeout := 10 * time.Second

	mgr, err := ctrl.NewManager(restCfg, managerOptions(cfg, &gracefulShutdownTimeout))
	if err != nil {
		return nil, errors.Wrap(err, "create manager")
	}

	// Every pass looks up which spellings of its definition the cached
	// replicas carry (storek8s.ReplicasOf). Without the index that is a
	// copy of every Resource in the cache, per pass.
	err = storek8s.RegisterReplicaKeyIndex(mgr.GetFieldIndexer())
	if err != nil {
		return nil, errors.Wrap(err, "index cached replicas by definition")
	}

	// Inject the manager's APIReader so reconcilers can bypass
	// the informer cache for late-stage finalizer re-reads (Bug
	// 65). Falls back gracefully in tests where the field is
	// left nil — see Config.APIReader.
	if cfg.APIReader == nil {
		cfg.APIReader = mgr.GetAPIReader()
	}

	if cfg.Recorder == nil {
		cfg.Recorder = mgr.GetEventRecorder("blockstor-satellite")
	}

	// Phase 11.7: thread the observer-trigger channel through
	// Config so the ObserverRunnable (producer) and the
	// ResourceReconciler (consumer via WatchesRawSource) share
	// the same buffered channel. Production wires it here when
	// the caller left the field nil; unit tests that construct
	// reconcilers directly can supply their own channel or leave
	// the field nil to short-circuit both ends.
	ensureWiredDefaults(cfg)

	err = setupReconcilers(mgr, cfg)
	if err != nil {
		return nil, err
	}

	err = addBackgroundRunnables(mgr, cfg)
	if err != nil {
		return nil, err
	}

	wireCrossNodeFetcher(mgr, cfg)
	wireLUKSKeys(mgr, cfg)
	wireConditionStampers(mgr, cfg)

	return mgr, nil
}

// setupReconcilers registers the satellite's reconcilers on mgr, each
// with its own copy of cfg. Kept out of NewManager for its funlen budget.
func setupReconcilers(mgr manager.Manager, cfg *Config) error {
	err := (&ResourceReconciler{Config: *cfg, Client: mgr.GetClient()}).SetupWithManager(mgr)
	if err != nil {
		return errors.Wrap(err, "setup ResourceReconciler")
	}

	err = (&ResourceDefinitionReconciler{Config: *cfg, Client: mgr.GetClient()}).SetupWithManager(mgr)
	if err != nil {
		return errors.Wrap(err, "setup ResourceDefinitionReconciler")
	}

	err = (&SnapshotReconciler{Config: *cfg, Client: mgr.GetClient()}).SetupWithManager(mgr)
	if err != nil {
		return errors.Wrap(err, "setup SnapshotReconciler")
	}

	err = (&StoragePoolReconciler{Config: *cfg, Client: mgr.GetClient()}).SetupWithManager(mgr)
	if err != nil {
		return errors.Wrap(err, "setup StoragePoolReconciler")
	}

	err = (&PhysicalDeviceReconciler{Config: *cfg, Client: mgr.GetClient()}).SetupWithManager(mgr)
	if err != nil {
		return errors.Wrap(err, "setup PhysicalDeviceReconciler")
	}

	err = (&CloneTransformReconciler{
		Client: mgr.GetClient(), Reader: cfg.APIReader, NodeName: cfg.NodeName, Runner: cfg.Apply,
	}).SetupWithManager(mgr)
	if err != nil {
		return errors.Wrap(err, "setup CloneTransformReconciler")
	}

	return nil
}

// validateConfig sanity-checks the NewManager input — keeps the
// constructor itself under the funlen budget by hoisting the
// three-required-field gate out of band.
func validateConfig(cfg *Config) error {
	switch {
	case cfg == nil:
		return errors.New("controllers: Config is required")
	case cfg.NodeName == "":
		return errors.New("controllers: NodeName is required")
	case cfg.Apply == nil:
		return errors.New("controllers: Apply is required")
	}

	return nil
}

// wireConditionStampers injects the satellite-side Status-Condition
// stampers (Phase 11.3) onto the Apply chain. Each stamper owns a
// distinct Condition `type` so SSA's listMap merge keeps the writers
// orthogonal; bundling them in one helper keeps NewManager under
// funlen budget.
//
// Also wires the SkipDiskClearer (Bug 278). Lives here rather than in
// its own helper so NewManager stays under the funlen budget — the
// clearer is the same shape as the Stampers (one apiserver writer
// per satellite-side reconciler hook).
func wireConditionStampers(mgr manager.Manager, cfg *Config) {
	wireMetadataCreatedStamper(mgr, cfg)
	wireFilesystemFormattedStamper(mgr, cfg)
	wireSkipDiskClearer(mgr, cfg)
}

// ensureWiredDefaults populates the Config fields the satellite-side
// reconcilers need at runtime when the caller of NewManager left them
// unset. Today that's just the Phase 11.7 ReconcileTrigger channel — a
// buffered `event.GenericEvent` channel the ObserverRunnable
// produces onto and the ResourceReconciler consumes via
// `WatchesRawSource(source.Channel(...))`. The channel is shared so
// observer-driven kernel-state wake-ups land on the same reconcile
// queue as the primary For watch. Unit tests that supply their own
// channel keep it; tests that leave it nil opt both producer and
// consumer out (the observer no-ops on a nil channel and
// SetupWithManager skips the raw-source registration). It also gives
// the reconciler and the startup backfill one shared ApplyLocks.
func ensureWiredDefaults(cfg *Config) {
	if cfg.ReconcileTrigger == nil {
		cfg.ReconcileTrigger = make(chan event.GenericEvent, reconcileTriggerBuffer)
	}

	if cfg.ApplyLocks == nil {
		cfg.ApplyLocks = &ResourceLocks{}
	}

	if cfg.Incarnation == "" {
		cfg.Incarnation = string(uuid.NewUUID())
	}
}

// addBackgroundRunnables wires the per-pod background loops
// (events2 observer, heartbeat, orphan sweeper) into the manager.
// Pulled out of NewManager to keep that function under the funlen
// budget — Scenario 5.34 added the third runnable and the
// inline chain tipped over the limit.
func addBackgroundRunnables(mgr manager.Manager, cfg *Config) error {
	observer := newObserverRunnableFromConfig(mgr.GetClient(), cfg)

	err := mgr.Add(observer)
	if err != nil {
		return errors.Wrap(err, "add ObserverRunnable")
	}

	err = newDRBDWorkaroundsRunnable(mgr.GetClient(), cfg, observer).RegisterWithManager(mgr)
	if err != nil {
		return err
	}

	hbClient, resetHB, err := NewHeartbeatClient(mgr.GetConfig(), mgr.GetScheme(), mgr.GetRESTMapper())
	if err != nil {
		return err
	}

	hb := newHeartbeatRunnableFromConfig(hbClient, cfg)
	hb.ResetConnections = resetHB

	err = hb.RegisterWithManager(mgr)
	if err != nil {
		return errors.Wrap(err, "register HeartbeatRunnable")
	}

	err = (&OrphanSweeperRunnable{
		Client:   mgr.GetClient(),
		Adm:      drbd.NewAdm(cfg.Exec),
		NodeName: cfg.NodeName,
		StateDir: cfg.Apply.StateDir(),
	}).RegisterWithManager(mgr)
	if err != nil {
		return errors.Wrap(err, "register OrphanSweeperRunnable")
	}

	// Bug 341: route construction through the canonical constructor
	// so the cfg.UeventListener → runnable.Uevent assignment lives in
	// a single place a unit test can drive. The original udev commit
	// declared the field on the runnable but the previous inline
	// literal here silently dropped the assignment — the udev
	// fast-path was a no-op in production despite a healthy netlink
	// listener. The constructor is colocated with the runnable so a
	// future refactor sees both sides at once.
	err = NewPhysicalDeviceDiscoveryRunnableFromConfig(mgr.GetClient(), cfg).RegisterWithManager(mgr)
	if err != nil {
		return errors.Wrap(err, "register PhysicalDeviceDiscoveryRunnable")
	}

	// Bug 135 follow-up: publish the host's enumerated VGs / zpools
	// onto the Node CRD's Spec.Props so the apiserver's
	// `refuseUnknownBackingStorage` pre-flight has a real list to
	// check against. Without this runnable the apiserver's
	// permissive fall-through admits `sp c` against any garbage
	// backing-storage name. See pkg/rest/storage_pools.go
	// checkAdvertised + the discovered_storage.go doc block.
	err = (&DiscoveredStorageRunnable{
		Client:   mgr.GetClient(),
		Exec:     cfg.Exec,
		NodeName: cfg.NodeName,
	}).RegisterWithManager(mgr)
	if err != nil {
		return errors.Wrap(err, "register DiscoveredStorageRunnable")
	}

	return registerMetadataCreatedBackfill(mgr, cfg)
}

// registerMetadataCreatedBackfill wires the Phase 11.3 Stage 1
// startup backfill runnable. Pulled out of addBackgroundRunnables
// to keep that function under the funlen budget — the bookkeeping
// for one more runnable nudges it over the limit.
func registerMetadataCreatedBackfill(mgr manager.Manager, cfg *Config) error {
	err := newMetadataCreatedBackfillFromConfig(mgr.GetClient(), cfg).RegisterWithManager(mgr)
	if err != nil {
		return errors.Wrap(err, "register MetadataCreatedBackfillRunnable")
	}

	return nil
}

// newMetadataCreatedBackfillFromConfig builds the backfill on the
// ApplyLocks the ResourceReconciler holds, so a test can check the
// two share them: without that the lock guards nothing.
func newMetadataCreatedBackfillFromConfig(cli client.Client, cfg *Config) *MetadataCreatedBackfillRunnable {
	return &MetadataCreatedBackfillRunnable{
		Client:   cli,
		Adm:      drbd.NewAdm(cfg.Exec),
		Stamper:  &MetadataCreatedStamper{Client: cli},
		NodeName: cfg.NodeName,
		Locks:    cfg.ApplyLocks,
	}
}

// wireCrossNodeFetcher injects the SnapshotFetcher into the Apply
// chain so materializeVolume's no-local-snapshot branch streams from
// a peer satellite instead of falling through to a blank create. The
// fetcher needs the manager's cached client, which is why it ships
// here rather than at NewReconciler time. Pulled out of NewManager
// to keep that function under the funlen budget.
func wireCrossNodeFetcher(mgr manager.Manager, cfg *Config) {
	cfg.Apply.SetCrossNodeFetcher(&SnapshotFetcher{
		Client:   mgr.GetClient(),
		NodeName: cfg.NodeName,
		Stream:   stream.NewClient(cfg.StreamTLS),
	})
}

// wireLUKSKeys injects the LUKS key provider into the Apply chain. It reads
// the replica, the snapshot and the two Secrets past the cache: Secret
// RBAC is a namespaced get, and a password stored a moment ago must be
// the one read back.
func wireLUKSKeys(mgr manager.Manager, cfg *Config) {
	reader := cfg.APIReader

	cfg.Apply.SetLUKSKeys(&LUKSKeys{
		Client: mgr.GetClient(),
		Reader: reader,
		Unlocker: &passphrase.Unlocker{
			Secrets: passphrase.Secrets{Reader: reader, Namespace: cfg.Namespace},
		},
	})
}

// wireMetadataCreatedStamper injects the MetadataCreatedStamper into
// the Apply chain so `ensureMetadata` can SSA-patch the
// `MetadataCreated=True` Status Condition after `drbdmeta create-md`
// succeeds. Mirrors `wireCrossNodeFetcher` — the stamper needs the
// manager's cached client, which is why it lands here rather than at
// NewReconciler time. Phase 11.3 Stage 1.
func wireMetadataCreatedStamper(mgr manager.Manager, cfg *Config) {
	cfg.Apply.SetMetadataCreatedStamper(&MetadataCreatedStamper{
		Client: mgr.GetClient(),
	})
}

// wireFilesystemFormattedStamper injects the FilesystemFormattedStamper
// into the Apply chain so `runAutoMkfs` can SSA-patch the
// `FilesystemFormatted=True` Status Condition after every diskful
// volume reports a filesystem (freshly mkfs'd or adopted via blkid).
// Mirrors `wireMetadataCreatedStamper`. Phase 11.3 Stage 2.
func wireFilesystemFormattedStamper(mgr manager.Manager, cfg *Config) {
	cfg.Apply.SetFilesystemFormattedStamper(&FilesystemFormattedStamper{
		Client: mgr.GetClient(),
	})
}

// wireSkipDiskClearer injects the SkipDiskClearer into the Apply chain
// so `runAdjust` can release the observer's SSA claim on
// Spec.Props[DrbdOptions/SkipDisk] when the kernel re-emerges healthy
// after a defensive stamp (Bug 278: Talos kernel upgrade reattach).
// Mirrors `wireMetadataCreatedStamper` — the clearer needs the
// manager's cached client which doesn't exist at NewReconciler time.
func wireSkipDiskClearer(mgr manager.Manager, cfg *Config) {
	cfg.Apply.SetSkipDiskClearer(&SkipDiskClearer{
		Client:   mgr.GetClient(),
		NodeName: cfg.NodeName,
	})
}

// managerOptions is the satellite manager's configuration.
func managerOptions(cfg *Config, gracefulShutdownTimeout *time.Duration) ctrl.Options {
	return ctrl.Options{
		Scheme: scheme,
		// Satellite is per-node; leader election would require
		// a cluster-wide Lease the satellite has no business
		// holding. Skip it; the DaemonSet enforces
		// one-pod-per-node already.
		LeaderElection: false,
		// HealthProbeBindAddress wires the manager's /healthz +
		// /readyz HTTP endpoints. cmd/satellite/main.go sets this
		// from --health-probe-bind-address so the DaemonSet's
		// kubelet probes have something to talk to; an empty
		// string disables the probe server entirely (the
		// controller-runtime default), which is what tests rely on
		// to avoid port-binding races between parallel runs.
		HealthProbeBindAddress:  cfg.HealthProbeBindAddress,
		GracefulShutdownTimeout: gracefulShutdownTimeout,
		// No metrics listener: nothing scrapes the satellite, and on host
		// networking controller-runtime's default, every address on
		// :8080, is a port of the node itself, unauthenticated and free to
		// collide with anything else the node runs there.
		Metrics: metricsserver.Options{BindAddress: "0"},
	}
}
