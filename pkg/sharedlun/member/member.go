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

// Package member is a satellite's part in the shared spaces its node has
// pools in (docs/shared-lun.md 4.3, 5.1): it checks that the node sees the
// space's volume group, adopts a volume group made by hand when the space
// names it to, and stands as a candidate for the space's coordinator.
package member

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coordinationv1client "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// Reasons a node's pool of a space is not usable.
const (
	ReasonNoSharedSpace         = "NoSharedSpace"
	ReasonNotInitialized        = "NotInitialized"
	ReasonDevicesNotFound       = "DevicesNotFound"
	ReasonVGNotFound            = "VGNotFound"
	ReasonVGMismatch            = "VGMismatch"
	ReasonAutoactivationEnabled = "AutoactivationEnabled"
)

// errAutoactivation refuses to adopt a volume group whose LVs every host
// would activate at boot (D7).
var errAutoactivation = errors.New("the volume group has autoactivation enabled; run vgchange --setautoactivation n first")

// Devices is the device resolution of D8, with the scan adoption needs.
type Devices interface {
	coordinator.DeviceResolver
	Scan(ctx context.Context) (map[string][]string, error)
}

// Client is what a member reads and writes the shared objects with.
type Client = client.Client

// Member is one satellite's view of the shared spaces.
type Member struct {
	Node    string
	Client  Client
	LVM     vg.LVM
	Devices Devices
	Log     logr.Logger
}

// PoolState is what a node's pool of a space reports.
type PoolState struct {
	// Reason is empty when the node sees the space's volume group.
	Reason   string
	Message  string
	TotalKib int64
	FreeKib  int64
}

// CheckPool reports whether this node sees the volume group of space id
// with the recorded UUID (4.3), adopting a hand-made volume group first
// when the space names this node to adopt from.
func (m *Member) CheckPool(ctx context.Context, spaceID string) PoolState {
	var space crdv1alpha1.SharedSpace

	err := m.Client.Get(ctx, client.ObjectKey{Name: spaceID}, &space)
	if err != nil {
		return PoolState{Reason: ReasonNoSharedSpace, Message: err.Error()}
	}

	if space.Status.VGUUID == "" {
		if !naming.Same(space.Annotations[crdv1alpha1.SharedSpaceAdoptNodeAnnotation], m.Node) {
			return PoolState{Reason: ReasonNotInitialized, Message: "shared space " + spaceID + " has no volume group yet"}
		}

		state := m.adopt(ctx, &space)
		if state.Reason != "" {
			return state
		}
	}

	devs, err := m.Devices.Resolve(ctx, space.Status.PVUUIDs)
	if err != nil {
		return PoolState{Reason: ReasonDevicesNotFound, Message: err.Error()}
	}

	info, err := m.LVM.ReadVG(ctx, space.Spec.VGName, devs)
	if err != nil {
		return PoolState{Reason: ReasonVGNotFound, Message: err.Error()}
	}

	if info.UUID != space.Status.VGUUID {
		return PoolState{Reason: ReasonVGMismatch, Message: fmt.Sprintf(
			"volume group %s on %v has UUID %s, shared space %s records %s",
			space.Spec.VGName, devs, info.UUID, spaceID, space.Status.VGUUID)}
	}

	return PoolState{TotalKib: info.SizeKib, FreeKib: info.FreeKib}
}

// adopt fills an uninitialised space from the volume group this node sees
// under its name (4.3), refusing one with autoactivation on. It writes
// nothing to the LUN.
func (m *Member) adopt(ctx context.Context, space *crdv1alpha1.SharedSpace) PoolState {
	devs, uuids, state := m.pvsOf(ctx, space.Spec.VGName)
	if state.Reason != "" {
		return state
	}

	info, err := m.LVM.ReadVG(ctx, space.Spec.VGName, devs)
	if err != nil {
		return PoolState{Reason: ReasonVGNotFound, Message: err.Error()}
	}

	if info.AutoActivation {
		m.setInitialized(ctx, space.Name, metav1.ConditionFalse, ReasonAutoactivationEnabled, errAutoactivation.Error())

		return PoolState{Reason: ReasonAutoactivationEnabled, Message: errAutoactivation.Error()}
	}

	err = m.updateSpace(ctx, space.Name, func(status *crdv1alpha1.SharedSpaceStatus) {
		if status.VGUUID != "" {
			return
		}

		status.VGUUID = info.UUID
		status.PVUUIDs = uuids
		status.ExtentSizeKib = info.ExtentSizeKib
		status.TotalCapacity = info.SizeKib
		status.FreeCapacity = info.FreeKib
		meta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type: crdv1alpha1.SharedSpaceConditionInitialized, Status: metav1.ConditionTrue,
			Reason: "Adopted", Message: "adopted from what " + m.Node + " sees",
		})
	})
	if err != nil {
		return PoolState{Reason: ReasonNotInitialized, Message: err.Error()}
	}

	space.Status.VGUUID = info.UUID
	space.Status.PVUUIDs = uuids

	return PoolState{}
}

// pvsOf finds the devices and PV UUIDs of the volume group vgName among
// the PVs this node sees.
func (m *Member) pvsOf(ctx context.Context, vgName string) ([]string, []string, PoolState) {
	found, err := m.Devices.Scan(ctx)
	if err != nil {
		return nil, nil, PoolState{Reason: ReasonDevicesNotFound, Message: err.Error()}
	}

	var all []string
	for _, devs := range found {
		all = append(all, devs...)
	}

	if len(all) == 0 {
		return nil, nil, PoolState{Reason: ReasonVGNotFound, Message: "no PV on this node"}
	}

	pvs, err := m.LVM.PVs(ctx, all)
	if err != nil {
		return nil, nil, PoolState{Reason: ReasonVGNotFound, Message: err.Error()}
	}

	var devs, uuids []string

	for _, pv := range pvs {
		if pv.VGName == vgName {
			devs = append(devs, pv.Device)
			uuids = append(uuids, pv.UUID)
		}
	}

	if len(devs) == 0 {
		return nil, nil, PoolState{Reason: ReasonVGNotFound, Message: "no PV of volume group " + vgName + " on this node"}
	}

	return devs, uuids, PoolState{}
}

func (m *Member) setInitialized(ctx context.Context, spaceID string, status metav1.ConditionStatus, reason, message string) {
	err := m.updateSpace(ctx, spaceID, func(s *crdv1alpha1.SharedSpaceStatus) {
		meta.SetStatusCondition(&s.Conditions, metav1.Condition{
			Type: crdv1alpha1.SharedSpaceConditionInitialized, Status: status, Reason: reason, Message: message,
		})
	})
	if err != nil {
		m.Log.Info("set Initialized", "space", spaceID, "err", err)
	}
}

func (m *Member) updateSpace(ctx context.Context, spaceID string, mutate func(*crdv1alpha1.SharedSpaceStatus)) error {
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var space crdv1alpha1.SharedSpace

		err := m.Client.Get(ctx, client.ObjectKey{Name: spaceID}, &space)
		if err != nil {
			return err //nolint:wrapcheck // wrapped below
		}

		mutate(&space.Status)

		return m.Client.Status().Update(ctx, &space)
	})
	if err != nil {
		return fmt.Errorf("update shared space %s: %w", spaceID, err)
	}

	return nil
}

// Runner stands this node as a candidate for the coordinator of every
// space it has a pool of and sees (5.1), or that it is named to
// initialise. Before it stands, it clears a coordinator.node or
// creatingNode an earlier run of this node left, once no LVM command of
// the space is alive on the host (D30); while one is, it does not stand.
type Runner struct {
	Member

	Namespace string
	Leases    coordinationv1client.LeasesGetter
	Processes coordinator.Processes
	Timings   coordinator.Timings
	BackupDir string
	// Images formats the qcow2 image of a new thin volume; with nil, the
	// coordinator of this node parks such volumes as NotServed.
	Images coordinator.Images
	// Thin kills the qcow2 data path of a volume on this node before its
	// LV is killed (8.4 of the qcow2 design); nil: no qsd pod runs here,
	// so no daemon has an image open.
	Thin ThinKiller
	// ThinState clears what the node's qsd pod keeps of a space being
	// removed (D61); nil: no qsd pod runs here.
	ThinState ThinSpace
	// Interval is how often the pools are looked at.
	Interval time.Duration
	// Reservations opens the LUN for the persistent reservation of
	// section 9; nil leaves reservations alone.
	Reservations reservation.Opener
	// Reader reads the space directly from the API server before the
	// node registers its key; nil reads through Client.
	Reader client.Reader
	// Events records the coordinator's preempts; nil records none.
	Events events.EventRecorder
	// Swept tells whether the orphan sweep of a space finished since
	// start; nil counts every space as swept.
	Swept *Swept
	// Wake runs a pass at once, outside the interval: the kernel logged
	// a reservation conflict on a shared device (ConflictWatcher).
	Wake chan struct{}
	// SysBlock is /sys/class/block; tests point it elsewhere.
	SysBlock string
	// StepWait is how long a round waits for the passes of its spaces
	// before the next round may start; zero is Interval. A pass still
	// running then goes on alone, and its space gets no other pass
	// until it returned.
	StepWait time.Duration
	// NextEpochWait bounds how long a pass that found its key lost waits
	// for the controller's next epoch to register under it; zero is
	// member.NextEpochWait.
	NextEpochWait time.Duration
	// KillWait bounds the kill of the node's mappings of a space before
	// it registers; zero is KillMappingsWait.
	KillWait time.Duration
	// kills runs those kills, one per space at a time.
	kills bounded[error]

	// keyHash replaces reservation.NodeHash in tests, which cannot find
	// a real collision of the hash in reasonable time.
	keyHash func(string) uint32

	mu      sync.Mutex
	running map[string]context.CancelFunc
	// terms are closed when the candidate of a space returned: its term
	// stepped down and its Lease was released (D61 waits for it).
	terms map[string]chan struct{}
	// janitorRan is when the janitor last looked for the metadata copies
	// of removed spaces.
	janitorRan time.Time
	// janitorLeft are the directories the janitor logged as not
	// blockstor's, so that each is logged once.
	janitorLeft map[string]bool
	// stepping are the spaces whose pass runs; stopped is set once Start
	// waits for the candidates, after which none is started.
	stepping map[string]bool
	stopped  bool

	devMu   sync.Mutex
	devices map[string][]string

	unwatched atomic.Pointer[string]

	// checkMu guards checkStreak: per space, the checks in a row that
	// reached no decision, and registerWait: per space, the registers in
	// a row that failed and when the next may run.
	checkMu      sync.Mutex
	checkStreak  map[string]int
	registerWait map[string]registerRetry

	leaseMu   sync.Mutex
	leaseSeen map[string]leaseObservation
	// now replaces time.Now in tests.
	now func() time.Time

	// candidates are the electors running; Start waits for them.
	candidates sync.WaitGroup
}

// leaseObservation is a coordinator Lease record and when this node first
// saw it.
type leaseObservation struct {
	record string
	at     time.Time
}

// ConflictsUnwatched records why the kernel log cannot be watched for
// reservation conflicts; the registrar reports it in this node's entry.
func (r *Runner) ConflictsUnwatched(reason string) {
	r.unwatched.Store(&reason)
}

// NeedLeaderElection implements manager.LeaderElectionRunnable: every
// satellite runs it.
func (*Runner) NeedLeaderElection() bool { return false }

// Start implements manager.Runnable. When ctx ends it returns only after
// every candidate stopped: a coordinator steps down and releases its Lease
// after its term's last command (5.1), and a runnable that returned at
// once let the process exit first, so the Lease was never handed back on
// a clean shutdown and the next coordinator waited out its full duration.
func (r *Runner) Start(ctx context.Context) error {
	ticker := time.NewTicker(r.Interval)
	defer ticker.Stop()

	for {
		r.sync(ctx)

		select {
		case <-ctx.Done():
			r.mu.Lock()
			r.stopped = true
			r.mu.Unlock()

			r.candidates.Wait()

			return nil
		case <-ticker.C:
		case <-r.Wake:
		}
	}
}

// ConflictNames are the kernel's names of the shared spaces' devices on
// this node, for ConflictWatcher.
func (r *Runner) ConflictNames() []string {
	r.devMu.Lock()

	var devs []string
	for _, d := range r.devices {
		devs = append(devs, d...)
	}

	r.devMu.Unlock()

	sysBlock := r.SysBlock
	if sysBlock == "" {
		sysBlock = "/sys/class/block"
	}

	return kernelNames(sysBlock, devs)
}

// noteDevices remembers the devices of a space for ConflictNames.
func (r *Runner) noteDevices(spaceID string, devs []string) {
	r.devMu.Lock()
	defer r.devMu.Unlock()

	if r.devices == nil {
		r.devices = map[string][]string{}
	}

	r.devices[spaceID] = devs
}

// sync starts a candidate for each space of this node's shared pools that
// qualifies, and stops the candidates of spaces it has no pool in. Each
// space's pass (its registration, then its candidacy) runs on its own: a
// device of one space whose reads hang holds that space's pass only, and
// that space gets no second pass while the first runs. sync waits for
// the passes up to StepWait.
func (r *Runner) sync(ctx context.Context) {
	spaces, err := r.spaces(ctx)
	if err != nil {
		r.Log.Info("list shared pools", "err", err)

		return
	}

	r.mu.Lock()

	if r.running == nil {
		r.running = map[string]context.CancelFunc{}
		r.stepping = map[string]bool{}
	}

	for spaceID, cancel := range r.running {
		if !spaces[spaceID] {
			cancel()
			delete(r.running, spaceID)
		}
	}

	removing, err := r.removing(ctx)
	if err != nil {
		r.Log.Info("list the shared spaces being removed", "err", err)
	}

	var passes sync.WaitGroup

	for spaceID := range spaces {
		if removing[spaceID] {
			// A pool row this node still lists of a space whose
			// teardown started: the controller saw none on a direct
			// read, so the row is a cache that trails its delete.
			continue
		}

		r.startPass(ctx, &passes, spaceID, r.step)
	}

	for spaceID := range removing {
		r.startPass(ctx, &passes, spaceID, r.teardown)
	}

	r.mu.Unlock()

	r.waitPasses(ctx, &passes)

	keep := map[string]bool{}
	for spaceID := range spaces {
		keep[spaceID] = true
	}

	for spaceID := range removing {
		keep[spaceID] = true
	}

	r.janitor(ctx, keep)
}

// startPass runs pass for spaceID on its own unless the previous pass of
// the space has not returned; r.mu is held.
func (r *Runner) startPass(ctx context.Context, passes *sync.WaitGroup, spaceID string,
	pass func(context.Context, string),
) {
	if r.stepping[spaceID] {
		r.Log.Info("the previous pass of this space has not returned; skipped", "space", spaceID)

		return
	}

	r.stepping[spaceID] = true

	passes.Go(func() {
		defer func() {
			r.mu.Lock()
			delete(r.stepping, spaceID)
			r.mu.Unlock()
		}()

		pass(ctx, spaceID)
	})
}

// waitPasses waits for the round's passes, up to StepWait.
func (r *Runner) waitPasses(ctx context.Context, passes *sync.WaitGroup) {
	done := make(chan struct{})

	go func() {
		passes.Wait()
		close(done)
	}()

	wait := r.StepWait
	if wait <= 0 {
		wait = r.Interval
	}

	timer := time.NewTimer(wait)
	defer timer.Stop()

	select {
	case <-done:
	case <-timer.C:
	case <-ctx.Done():
	}
}

// step is one space's pass: this node's registration, then its candidacy
// for the coordinator.
func (r *Runner) step(ctx context.Context, spaceID string) {
	err := r.register(ctx, spaceID)
	if err != nil && !errors.Is(err, errNoEntry) {
		r.Log.Info("persistent reservation of this node", "space", spaceID, "err", err)
	}

	r.mu.Lock()
	_, running := r.running[spaceID]
	r.mu.Unlock()

	if running || !r.candidate(ctx, spaceID) {
		return
	}

	cfg := r.config(spaceID)

	err = coordinator.ReleaseStale(ctx, &cfg, r.Processes)
	if err != nil {
		r.Log.Info("not a candidate yet", "space", spaceID, "err", err)

		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, ok := r.running[spaceID]; ok || r.stopped || ctx.Err() != nil {
		return
	}

	// The cancel is kept in running and called when the node leaves the
	// space; ctx ending stops the candidate too.
	termCtx, cancel := context.WithCancel(ctx) //nolint:gosec // G118: called from running
	r.running[spaceID] = cancel
	elector := &coordinator.Elector{Config: cfg, Namespace: r.Namespace, Leases: r.Leases}

	if r.terms == nil {
		r.terms = map[string]chan struct{}{}
	}

	done := make(chan struct{})
	r.terms[spaceID] = done

	r.candidates.Go(func() {
		defer close(done)

		err := elector.Run(termCtx)
		if err != nil {
			r.Log.Info("coordinator candidate stopped", "space", spaceID, "err", err)
		}
	})
}

// spaces lists the spaces this node has a shared pool of.
func (r *Runner) spaces(ctx context.Context) (map[string]bool, error) {
	var pools crdv1alpha1.StoragePoolList

	err := r.Client.List(ctx, &pools)
	if err != nil {
		return nil, fmt.Errorf("list storage pools: %w", err)
	}

	out := map[string]bool{}

	for i := range pools.Items {
		pool := &pools.Items[i]
		if naming.Same(pool.Spec.NodeName, r.Node) && apiv1.IsSharedPoolKind(pool.Spec.ProviderKind) &&
			pool.Spec.SharedSpaceID != "" && pool.DeletionTimestamp.IsZero() {
			out[pool.Spec.SharedSpaceID] = true
		}
	}

	return out, nil
}

// candidate is 5.1's rule: a node that sees the volume group with the
// recorded UUID. Before a node adopted the volume group there is none
// (D55).
func (r *Runner) candidate(ctx context.Context, spaceID string) bool {
	return r.CheckPool(ctx, spaceID).Reason == ""
}

func (r *Runner) config(spaceID string) coordinator.Config {
	return coordinator.Config{
		Node: r.Node, SpaceID: spaceID, Client: r.Client, LVM: r.LVM, Devices: r.Devices,
		BackupDir: r.BackupDir, Timings: r.Timings, Images: r.Images, Log: r.Log.WithValues("space", spaceID),
		Reservations: r.Reservations, Reader: r.Reader, Events: r.Events,
	}
}
