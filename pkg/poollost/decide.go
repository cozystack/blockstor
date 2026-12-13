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

// Package poollost decides the requests to declare a pool's storage
// lost (docs/storage-pool-lost.md): the controller probes the
// satellites, applies the checks of 4.4, and records the loss or the
// refusal on the StoragePool. The doors, the REST call and the native
// CLI, write a request and wait for its answer with Request.
package poollost

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/store/k8s"
)

// DefaultProbeWait bounds how long the controller waits for the probe
// answers it decides on (docs/storage-pool-lost.md 4.4).
const DefaultProbeWait = 30 * time.Second

// DefaultRequestTTL is how old a request may be when the controller
// first decides it; an older one is refused as expired
// (docs/storage-pool-lost.md 3).
const DefaultRequestTTL = 2 * time.Minute

// probePoll is how often the controller looks for the answers.
const probePoll = 200 * time.Millisecond

// EventReason is the reason of the Warning Event on each pool declared
// lost (4.5).
const EventReason = "StorageLost"

// maxEventNote is the most an Event's note holds.
const maxEventNote = 1024

// ErrNoProbes is returned by a store that cannot ask satellites for a
// probe or record an answer.
var ErrNoProbes = errors.New("this store cannot ask satellites for a probe")

// Decider decides the requests to declare a pool's storage lost.
type Decider struct {
	Store store.Store

	// Events records the Warning Event StorageLost; nil records none.
	Events events.EventRecorder

	// Client reads the StoragePool object an Event regards, so the
	// Event carries its UID; nil names the object only.
	Client client.Client

	// ProbeWait bounds the wait for probe answers; zero means
	// DefaultProbeWait.
	ProbeWait time.Duration

	// RequestTTL is how old a request may be when it is decided; zero
	// means DefaultRequestTTL.
	RequestTTL time.Duration

	// locks serializes the decisions that probe the same pools: one per
	// shared space, one per local pool. A probe request carries one
	// token per pool, and a second decision would overwrite the first's.
	locks sync.Map
}

// Answer decides the pending request of the pool node/pool, if it has
// one, and records the answer in the pool's status.
func (d *Decider) Answer(ctx context.Context, node, poolName string) error {
	pool, err := d.Store.StoragePools().Get(ctx, node, poolName)
	if err != nil {
		return errors.Wrapf(err, "read storage pool %s/%s", node, poolName)
	}

	return d.AnswerPool(ctx, &pool)
}

// AnswerPool decides the pending request of pool, as the caller read it
// (the controller reads it past its cache), and records the answer.
func (d *Decider) AnswerPool(ctx context.Context, pool *apiv1.StoragePool) error {
	answers, ok := d.Store.StoragePools().(store.PoolLostAnswers)
	if !ok {
		return ErrNoProbes
	}

	if !Pending(pool) {
		return nil
	}

	unlock := d.lock(lockKey(pool))
	defer unlock()

	req := *pool.LostRequest

	answer, err := d.decide(ctx, pool, &req)
	if err != nil {
		// Stopping is no answer: the request is decided on the next start.
		if ctx.Err() != nil {
			return err
		}

		answer = failedAnswer(pool, err)
	}

	answer.Requester, answer.At, answer.DecidedAt = req.Requester, req.At, time.Now().UTC()

	return errors.Wrapf(answers.SetPoolLostAnswer(ctx, pool.NodeName, pool.StoragePoolName, answer),
		"record the answer to the lost request of %s/%s", pool.NodeName, pool.StoragePoolName)
}

// lockKey names what a decision on pool probes.
func lockKey(pool *apiv1.StoragePool) string {
	if apiv1.IsSharedPoolKind(pool.ProviderKind) && pool.SharedSpaceID != "" {
		return "space/" + pool.SharedSpaceID
	}

	return "pool/" + naming.Key(pool.NodeName) + "/" + naming.Key(pool.StoragePoolName)
}

// lock holds the decisions on key until the returned func is called.
func (d *Decider) lock(key string) func() {
	mu, _ := d.locks.LoadOrStore(key, &sync.Mutex{})
	m := mu.(*sync.Mutex) //nolint:forcetypeassert // the map holds nothing else

	m.Lock()

	return m.Unlock
}

// refusal is one reason a request is refused.
type refusal struct {
	message, cause, correction string
}

// probeReport is a pool's answer to the controller's probe.
type probeReport struct {
	node, pool string
	probe      *apiv1.PoolProbe
}

func (p probeReport) String() string {
	if p.probe == nil {
		return p.node + "/" + p.pool + ": no answer"
	}

	parts := []string{"backing present=" + strconv.FormatBool(p.probe.BackingPresent)}
	if p.probe.VGUUID != "" {
		parts = append(parts, "vgUUID="+p.probe.VGUUID)
	}

	if len(p.probe.Active) > 0 {
		parts = append(parts, "active: "+strings.Join(p.probe.Active, ", "))
	}

	if p.probe.Unknown != "" {
		parts = append(parts, "unknown: "+p.probe.Unknown)
	}

	return p.node + "/" + p.pool + " at " + p.probe.ObservedAt.UTC().Format(time.RFC3339) + ": " + strings.Join(parts, "; ")
}

// Pending tells whether the pool carries a request not answered yet.
func Pending(pool *apiv1.StoragePool) bool {
	return pool.LostRequest != nil && !pool.LostAnswer.Answers(pool.LostRequest)
}

// decide answers a request on pool: it marks the pool's storage, or a
// shared pool's whole space, lost after checking fresh probe answers,
// and deletes nothing (docs/storage-pool-lost.md 4.1). An error is one
// of the store's, after which the request stays pending.
func (d *Decider) decide(ctx context.Context, pool *apiv1.StoragePool, req *apiv1.StorageLostRequest) (*apiv1.StorageLostAnswer, error) {
	if apiv1.IsSharedPoolKind(pool.ProviderKind) {
		return d.decideSpace(ctx, pool, req)
	}

	// A pool lost already is answered so whatever the request's age.
	if pool.Lost != nil {
		return AlreadyLost(pool), nil
	}

	refused := d.expired(req)
	if refused == nil {
		refused = d.checkNodeOnline(ctx, pool.NodeName)
	}

	if refused != nil {
		return refusedAnswer(pool, refused), nil
	}

	reports, refused := d.probe(ctx, []apiv1.StoragePool{*pool})
	if refused == nil {
		refused = refuseLocal(reports[0])
	}

	if refused != nil {
		return refusedAnswer(pool, refused), nil
	}

	lost := lostRecord(pool, req)

	err := markPoolLost(ctx, d.Store, pool, lost)
	if err != nil {
		return nil, err
	}

	d.recordLost(ctx, []apiv1.StoragePool{*pool}, lost, reports, "")

	return d.declared(ctx, []apiv1.StoragePool{*pool}, ""), nil
}

// failedAnswer is the answer to a request whose decision failed on the
// cluster state, as the REST call answered a store error with 500 at
// once rather than leaving the caller to wait out its time.
func failedAnswer(pool *apiv1.StoragePool, err error) *apiv1.StorageLostAnswer {
	return &apiv1.StorageLostAnswer{
		Result: apiv1.StorageLostFailed,
		Message: "storage pool " + pool.StoragePoolName + " on node " + pool.NodeName +
			": the lost request could not be decided: " + err.Error(),
		Cause:      "reading or writing the cluster state failed while the request was decided",
		Correction: "call again; a step already recorded is kept and the decision goes on from it",
	}
}

// expired refuses a request older than RequestTTL: one left behind by a
// door that stopped waiting, or written while the controller did not
// run, may no longer be what the operator wants. The age counts from
// when the API server took the request, so neither a writer's clock
// that is behind nor an at in the future changes it; a store that
// cannot tell falls back to the request's at.
func (d *Decider) expired(req *apiv1.StorageLostRequest) *refusal {
	ttl := d.RequestTTL
	if ttl <= 0 {
		ttl = DefaultRequestTTL
	}

	written := req.WrittenAt
	if written.IsZero() {
		written = req.At
	}

	age := time.Since(written)
	if age <= ttl {
		return nil
	}

	return &refusal{
		message: "the request of " + req.Requester + " made at " + req.At.UTC().Format(time.RFC3339) +
			" expired: it was written " + age.Truncate(time.Second).String() + " ago, and a request is decided only within " +
			ttl.String(),
		cause:      "a request that waited this long may no longer be what was asked for; nothing was probed or recorded",
		correction: "write the request again (call `sp lost` again, or set spec.lostRequest with a current at)",
	}
}

// checkNodeOnline refuses a pool whose satellite is not ONLINE: it may
// come back with its storage, and `node lost` is the call for a node
// that is gone (4.4).
func (d *Decider) checkNodeOnline(ctx context.Context, name string) *refusal {
	node, err := d.Store.Nodes().GetUncached(ctx, name)
	if err != nil {
		return &refusal{message: "cannot read node " + name + ": " + err.Error()}
	}

	if strings.EqualFold(node.ConnectionStatus, apiv1.NodeTypeOnline) {
		return nil
	}

	return &refusal{
		message:    "the satellite of node " + name + " is " + connectionStatus(node.ConnectionStatus) + ", not ONLINE",
		cause:      "a node that is not online may come back with its storage; its pool cannot be checked",
		correction: "bring the satellite back, or use `node lost` for a node that is gone",
	}
}

func connectionStatus(status string) string {
	if status == "" {
		return "not reporting"
	}

	return status
}

// refuseLocal decides on a local pool's probe answer: the backing must
// not answer, and nothing of it may be active on the node (4.4).
func refuseLocal(report probeReport) *refusal {
	probe := report.probe

	switch {
	case hangs(probe):
		return hangRefusal(report.node+"/"+report.pool, "the storage", probe)
	case probe.Unknown != "":
		return &refusal{
			message:    "the probe of " + report.node + "/" + report.pool + " could not tell whether the storage is there",
			cause:      probe.Unknown,
			correction: "fix what keeps the probe from answering and call again",
		}
	case probe.BackingPresent:
		return &refusal{
			message:    "the backing of " + report.node + "/" + report.pool + " is there",
			cause:      "the satellite's probe found the VG, thin pool, zpool or directory of the pool",
			correction: "a pool whose storage is there is not lost; use `sp d` once its volumes are deleted",
		}
	case len(probe.Active) > 0:
		return &refusal{
			message:    "the storage of " + report.node + "/" + report.pool + " is still active on the node",
			cause:      strings.Join(probe.Active, "; "),
			correction: activeCorrection(report.node, probe.Active),
		}
	}

	return nil
}

// hangs tells whether a probe could not tell because a read of the
// storage did not return.
func hangs(probe *apiv1.PoolProbe) bool {
	return strings.HasPrefix(probe.Unknown, crdv1alpha1.ProbeHangs)
}

// hangCorrection is what the operator does about storage whose reads
// hang: such a LUN has neither answered nor failed, and a LUN that is
// only slow, or whose path comes back, is not lost.
const hangCorrection = "wait until the kernel fails the I/O to the device: its reads end with an error once the transport " +
	"gives up (the SCSI device goes transport-offline or offline after iSCSI replacement_timeout or FC dev_loss_tmo; " +
	"a multipath map fails once no_path_retry runs out), then call again; storage that answers again instead is not lost"

// hangRefusal refuses a request on a probe answer whose read of the
// storage hangs: on names where (a node, or a node's pool), read names
// what was read.
func hangRefusal(on, read string, probe *apiv1.PoolProbe) *refusal {
	return &refusal{
		message:    "a read of " + read + " hangs on " + on + "; storage that is gone cannot be told from storage that has not answered yet",
		cause:      strings.TrimPrefix(probe.Unknown, crdv1alpha1.ProbeHangs),
		correction: hangCorrection,
	}
}

// dmActivePrefix starts a probe's entry for a device-mapper device of the
// pool still on the node.
const dmActivePrefix = "device-mapper device "

// activeCorrection is what the operator does about what a probe found
// active on node: the exact command for each device-mapper device left
// behind, which `sp lost` never removes itself, since it cannot tell
// a device nobody needs from one a process still uses.
func activeCorrection(node string, active []string) string {
	var (
		cmds  []string
		other bool
	)

	for _, entry := range active {
		name, ok := strings.CutPrefix(entry, dmActivePrefix)
		if ok {
			cmds = append(cmds, "`dmsetup remove "+name+"`")
		} else {
			other = true
		}
	}

	if len(cmds) == 0 {
		return "detach the DRBD volumes and remove the devices of the pool on node " + node + ", then call again"
	}

	correction := "on node " + node + " run " + strings.Join(cmds, ", then ") +
		" (a device that is still open has a holder to stop first), then call again"
	if other {
		correction = "detach the DRBD volumes and remove the other devices named; " + correction
	}

	return correction
}

// probe asks the satellite of each pool for a fresh probe and waits for
// the answers, bounded by ProbeWait. A pool that does not answer in
// time refuses the request, named.
func (d *Decider) probe(ctx context.Context, pools []apiv1.StoragePool) ([]probeReport, *refusal) {
	prober, ok := d.Store.StoragePools().(store.PoolProbes)
	if !ok {
		return nil, &refusal{message: ErrNoProbes.Error()}
	}

	token := newProbeToken()

	for i := range pools {
		err := prober.RequestPoolProbe(ctx, pools[i].NodeName, pools[i].StoragePoolName, token)
		if err != nil {
			return nil, &refusal{message: "cannot ask " + pools[i].NodeName + "/" + pools[i].StoragePoolName + " for a probe: " + err.Error()}
		}
	}

	wait := d.ProbeWait
	if wait <= 0 {
		wait = DefaultProbeWait
	}

	deadline := time.Now().Add(wait)
	reports := make([]probeReport, len(pools))

	for {
		pending := d.collectProbes(ctx, pools, token, reports)
		if len(pending) == 0 {
			return reports, nil
		}

		if time.Now().After(deadline) || ctx.Err() != nil {
			return nil, noAnswer(wait, pending, reports)
		}

		select {
		case <-ctx.Done():
		case <-time.After(probePoll):
		}
	}
}

// noAnswer refuses a request whose probes did not all answer in time. An
// answer that did arrive and says a read of the storage hangs tells why
// the others are late: their satellites wait on the same LUN. The
// refusal then says so, rather than send the operator to look for
// satellites that do not run.
func noAnswer(wait time.Duration, pending []string, reports []probeReport) *refusal {
	late := "no probe answer within " + wait.String() + " from " + strings.Join(pending, ", ")

	for _, report := range reports {
		if report.probe != nil && hangs(report.probe) {
			refused := hangRefusal(report.node+"/"+report.pool, "the storage", report.probe)
			refused.message += "; " + late

			return refused
		}
	}

	return &refusal{
		message:    late,
		cause:      "the call decides only on reports taken after it arrived",
		correction: "check that the satellites of the named pools run, and call again",
	}
}

// collectProbes fills reports with the answers to token that arrived,
// and names the pools still pending.
func (d *Decider) collectProbes(ctx context.Context, pools []apiv1.StoragePool, token string, reports []probeReport) []string {
	var pending []string

	for i := range pools {
		if reports[i].probe != nil {
			continue
		}

		got, err := d.Store.StoragePools().Get(ctx, pools[i].NodeName, pools[i].StoragePoolName)
		if err != nil || got.Probe == nil || got.Probe.Token != token {
			pending = append(pending, pools[i].NodeName+"/"+pools[i].StoragePoolName)

			continue
		}

		reports[i] = probeReport{node: got.NodeName, pool: got.StoragePoolName, probe: got.Probe}
	}

	return pending
}

func newProbeToken() string {
	var b [16]byte

	_, _ = rand.Read(b[:])

	return hex.EncodeToString(b[:])
}

func lostRecord(pool *apiv1.StoragePool, req *apiv1.StorageLostRequest) *apiv1.StorageLost {
	return &apiv1.StorageLost{
		At:        time.Now().UTC().Truncate(time.Second),
		Requester: req.Requester,
		Pool:      pool.NodeName + "/" + pool.StoragePoolName,
	}
}

// markPoolLost sets the pool's record; a pool that is lost already keeps
// its own.
func markPoolLost(ctx context.Context, st store.Store, pool *apiv1.StoragePool, lost *apiv1.StorageLost) error {
	err := st.StoragePools().PatchStoragePoolSpec(ctx, pool.NodeName, pool.StoragePoolName, func(sp *apiv1.StoragePool) error {
		if sp.Lost == nil {
			record := *lost
			sp.Lost = &record
		}

		return nil
	})

	return errors.Wrapf(err, "mark storage pool %s/%s lost", pool.NodeName, pool.StoragePoolName)
}

// recordLost emits the Warning Event StorageLost on each pool, naming
// the requester and the probe answers, and for a shared space the storage
// classes to create again, and logs the same (4.5).
func (d *Decider) recordLost(
	ctx context.Context, pools []apiv1.StoragePool, lost *apiv1.StorageLost, reports []probeReport, space string,
) {
	answers := make([]string, 0, len(reports))
	for _, report := range reports {
		answers = append(answers, report.String())
	}

	note := "storage declared lost by " + lost.Requester + " on " + lost.Pool
	if space != "" {
		note += "; " + spaceClassesNote(space)
	}

	if len(answers) == 0 {
		note += "; no node to probe"
	} else {
		note += "; probe answers: " + strings.Join(answers, " | ")
	}

	log.FromContext(ctx).WithName("storage-pool-lost").Info("storage pool declared lost", "pool", lost.Pool,
		"requester", lost.Requester, "answers", answers)

	if d.Events == nil {
		return
	}

	for i := range pools {
		d.emitLostEvent(ctx, &pools[i], note)
	}
}

func (d *Decider) emitLostEvent(ctx context.Context, pool *apiv1.StoragePool, note string) {
	if len(note) > maxEventNote {
		note = note[:maxEventNote-3] + "..."
	}

	d.Events.Eventf(d.lostEventObject(ctx, pool), nil, corev1.EventTypeWarning, EventReason, "DeclareLost", "%s", note)
}

// lostEventObject is the StoragePool object an Event of pool regards:
// the one in the API, so the Event carries its UID, or one that only
// names it when it cannot be read.
func (d *Decider) lostEventObject(ctx context.Context, pool *apiv1.StoragePool) *crdv1alpha1.StoragePool {
	name := ObjectName(pool.NodeName, pool.StoragePoolName)
	obj := &crdv1alpha1.StoragePool{}

	if d.Client != nil && d.Client.Get(ctx, client.ObjectKey{Name: name}, obj) == nil {
		return obj
	}

	return &crdv1alpha1.StoragePool{
		TypeMeta:   metav1.TypeMeta{APIVersion: crdv1alpha1.GroupVersion.String(), Kind: "StoragePool"},
		ObjectMeta: metav1.ObjectMeta{Name: name},
	}
}

// ObjectName is the canonical object name of a pool, as the store
// creates it.
func ObjectName(node, pool string) string {
	return k8s.Name(pool + "." + node)
}

// spaceClassesNote says which storage classes stop working with a lost
// space (docs/storage-pool-lost.md 4.2): those that follow
// docs/shared-lun.md D26 name the space id, not the pool.
func spaceClassesNote(space string) string {
	return "a StorageClass whose allowRemoteVolumeAccess names " + apiv1.SharedSpaceKeyDomain + "/" + space +
		" places nothing once the space's pools are gone: create it again with the new space's id"
}

// declared is the answer of a request that marked pools: the pools
// marked and the replicas and snapshots whose deletion now completes.
func (d *Decider) declared(ctx context.Context, pools []apiv1.StoragePool, space string) *apiv1.StorageLostAnswer {
	what := "storage pool " + pools[0].StoragePoolName + " on node " + pools[0].NodeName
	if space != "" {
		names := make([]string, 0, len(pools))
		for i := range pools {
			names = append(names, pools[i].NodeName+"/"+pools[i].StoragePoolName)
		}

		what = "shared space " + space + " and its pools " + strings.Join(names, ", ")
	}

	var unblocked []string

	for i := range pools {
		refs, _ := store.ReplicasInPool(ctx, d.Store, pools[i].NodeName, pools[i].StoragePoolName)
		unblocked = append(unblocked, refs...)
	}

	details := "no replica uses the pool; it goes at once"

	if len(unblocked) > 0 {
		slices.Sort(unblocked)
		details = "replicas whose deletion now completes without the storage: " + strings.Join(slices.Compact(unblocked), ", ")
	}

	correction := "delete the replicas and snapshots of the pool (`r d`, `rd d`, `s d`); the pool row goes once it is empty"
	if space != "" {
		correction += "; " + spaceClassesNote(space)
	}

	return &apiv1.StorageLostAnswer{
		Result:     apiv1.StorageLostDeclared,
		Message:    what + " declared lost",
		Details:    details,
		Correction: correction,
	}
}

// AlreadyLost is the answer about a pool that is lost already.
func AlreadyLost(pool *apiv1.StoragePool) *apiv1.StorageLostAnswer {
	since := ""
	if pool.Lost != nil {
		since = " at " + pool.Lost.At.UTC().Format(time.RFC3339) + " by " + pool.Lost.Requester
	}

	return &apiv1.StorageLostAnswer{
		Result:  apiv1.StorageLostAlreadyLost,
		Message: "storage pool " + pool.StoragePoolName + " on node " + pool.NodeName + " is lost already" + since,
	}
}

func refusedAnswer(pool *apiv1.StoragePool, refused *refusal) *apiv1.StorageLostAnswer {
	return &apiv1.StorageLostAnswer{
		Result:     apiv1.StorageLostRefused,
		Message:    "storage pool " + pool.StoragePoolName + " on node " + pool.NodeName + " is not declared lost: " + refused.message,
		Cause:      refused.cause,
		Correction: refused.correction,
	}
}
