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
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/store/k8s"
)

// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// DefaultLostProbeWait bounds how long `sp lost` waits for the probe
// answers it decides on (docs/storage-pool-lost.md 4.4).
const DefaultLostProbeWait = 30 * time.Second

// lostProbePoll is how often the handler looks for the answers.
const lostProbePoll = 200 * time.Millisecond

// lostEventReason is the reason of the Warning Event on each pool
// declared lost (4.5).
const lostEventReason = "StorageLost"

// maxEventNote is the most an Event's note holds.
const maxEventNote = 1024

// registerStoragePoolLost wires `sp lost`: DELETE, as upstream's `node
// lost`, and POST on the same path (docs/storage-pool-lost.md 3).
func (s *Server) registerStoragePoolLost(mux *http.ServeMux) {
	mux.HandleFunc("DELETE /v1/nodes/{node}/storage-pools/{pool}/lost", s.requireStore(s.handleStoragePoolLost))
	mux.HandleFunc("POST /v1/nodes/{node}/storage-pools/{pool}/lost", s.requireStore(s.handleStoragePoolLost))
}

// lostRefusal is one reason the call is refused.
type lostRefusal struct {
	message, cause, correction string
}

// probeReport is a pool's answer to the handler's probe.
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

// handleStoragePoolLost serves `sp lost`: it marks a pool's storage, or
// a shared pool's whole space, lost after checking fresh probe answers,
// and deletes nothing (docs/storage-pool-lost.md 4.1).
func (s *Server) handleStoragePoolLost(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	node, poolName := r.PathValue("node"), r.PathValue("pool")

	pool, err := s.Store.StoragePools().Get(ctx, node, poolName)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	if apiv1.IsSharedPoolKind(pool.ProviderKind) {
		s.declareSpaceLost(w, r, &pool)

		return
	}

	if pool.Lost != nil {
		writeAlreadyLost(w, &pool)

		return
	}

	refusal := s.checkNodeOnline(ctx, pool.NodeName)
	if refusal == nil {
		var reports []probeReport

		reports, refusal = s.probe(ctx, []apiv1.StoragePool{pool})
		if refusal == nil {
			refusal = refuseLocal(reports[0])
		}

		if refusal == nil {
			lost := s.lostRecord(r, &pool)

			err = s.markPoolLost(ctx, &pool, lost)
			if err != nil {
				writeStoreError(w, err)

				return
			}

			s.recordLost(ctx, []apiv1.StoragePool{pool}, lost, reports, "")
			s.writeLost(ctx, w, []apiv1.StoragePool{pool}, "")

			return
		}
	}

	writeLostRefusal(w, &pool, refusal)
}

// checkNodeOnline refuses a pool whose satellite is not ONLINE: it may
// come back with its storage, and `node lost` is the call for a node
// that is gone (4.4).
func (s *Server) checkNodeOnline(ctx context.Context, name string) *lostRefusal {
	node, err := s.Store.Nodes().GetUncached(ctx, name)
	if err != nil {
		return &lostRefusal{message: "cannot read node " + name + ": " + err.Error()}
	}

	if strings.EqualFold(node.ConnectionStatus, apiv1.NodeTypeOnline) {
		return nil
	}

	return &lostRefusal{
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
func refuseLocal(report probeReport) *lostRefusal {
	probe := report.probe

	switch {
	case hangs(probe):
		return hangRefusal(report.node+"/"+report.pool, "the storage", probe)
	case probe.Unknown != "":
		return &lostRefusal{
			message:    "the probe of " + report.node + "/" + report.pool + " could not tell whether the storage is there",
			cause:      probe.Unknown,
			correction: "fix what keeps the probe from answering and call again",
		}
	case probe.BackingPresent:
		return &lostRefusal{
			message:    "the backing of " + report.node + "/" + report.pool + " is there",
			cause:      "the satellite's probe found the VG, thin pool, zpool or directory of the pool",
			correction: "a pool whose storage is there is not lost; use `sp d` once its volumes are deleted",
		}
	case len(probe.Active) > 0:
		return &lostRefusal{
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

// hangRefusal refuses the call on a probe answer whose read of the
// storage hangs: on names where (a node, or a node's pool), read
// names what was read.
func hangRefusal(on, read string, probe *apiv1.PoolProbe) *lostRefusal {
	return &lostRefusal{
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
// the answers, bounded by LostProbeWait. A pool that does not answer in
// time refuses the call, named.
func (s *Server) probe(ctx context.Context, pools []apiv1.StoragePool) ([]probeReport, *lostRefusal) {
	prober, ok := s.Store.StoragePools().(store.PoolProbes)
	if !ok {
		return nil, &lostRefusal{message: "this store cannot ask satellites for a probe"}
	}

	token := newProbeToken()

	for i := range pools {
		err := prober.RequestPoolProbe(ctx, pools[i].NodeName, pools[i].StoragePoolName, token)
		if err != nil {
			return nil, &lostRefusal{message: "cannot ask " + pools[i].NodeName + "/" + pools[i].StoragePoolName + " for a probe: " + err.Error()}
		}
	}

	wait := s.LostProbeWait
	if wait <= 0 {
		wait = DefaultLostProbeWait
	}

	deadline := time.Now().Add(wait)
	reports := make([]probeReport, len(pools))

	for {
		pending := s.collectProbes(ctx, pools, token, reports)
		if len(pending) == 0 {
			return reports, nil
		}

		if time.Now().After(deadline) || ctx.Err() != nil {
			return nil, noAnswer(wait, pending, reports)
		}

		select {
		case <-ctx.Done():
		case <-time.After(lostProbePoll):
		}
	}
}

// noAnswer refuses a call whose probes did not all answer in time. An
// answer that did arrive and says a read of the storage hangs tells why
// the others are late: their satellites wait on the same LUN. The
// refusal then says so, rather than send the operator to look for
// satellites that do not run.
func noAnswer(wait time.Duration, pending []string, reports []probeReport) *lostRefusal {
	late := "no probe answer within " + wait.String() + " from " + strings.Join(pending, ", ")

	for _, report := range reports {
		if report.probe != nil && hangs(report.probe) {
			refusal := hangRefusal(report.node+"/"+report.pool, "the storage", report.probe)
			refusal.message += "; " + late

			return refusal
		}
	}

	return &lostRefusal{
		message:    late,
		cause:      "the call decides only on reports taken after it arrived",
		correction: "check that the satellites of the named pools run, and call again",
	}
}

// collectProbes fills reports with the answers to token that arrived,
// and names the pools still pending.
func (s *Server) collectProbes(ctx context.Context, pools []apiv1.StoragePool, token string, reports []probeReport) []string {
	var pending []string

	for i := range pools {
		if reports[i].probe != nil {
			continue
		}

		got, err := s.Store.StoragePools().Get(ctx, pools[i].NodeName, pools[i].StoragePoolName)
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

// requester names who made the call: the subject of its client
// certificate on the TLS port, or the address on the debug port.
func requester(r *http.Request) string {
	if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 {
		return "CN=" + r.TLS.PeerCertificates[0].Subject.CommonName
	}

	who := "unauthenticated client at " + r.RemoteAddr

	hint := requesterHint(r.Header.Get(apiv1.HeaderRequesterHint))
	if hint != "" {
		who += " (client-supplied, unverified: " + hint + ")"
	}

	return who
}

// maxRequesterHint bounds the client's hint in the record.
const maxRequesterHint = 128

// requesterHint keeps the printable ASCII of a client's hint, bounded.
func requesterHint(raw string) string {
	var hint strings.Builder

	for _, char := range raw {
		if hint.Len() >= maxRequesterHint {
			break
		}

		if char >= ' ' && char <= '~' {
			hint.WriteRune(char)
		}
	}

	return strings.TrimSpace(hint.String())
}

func (s *Server) lostRecord(r *http.Request, pool *apiv1.StoragePool) *apiv1.StorageLost {
	return &apiv1.StorageLost{
		At:        time.Now().UTC().Truncate(time.Second),
		Requester: requester(r),
		Pool:      pool.NodeName + "/" + pool.StoragePoolName,
	}
}

// markPoolLost sets the pool's record; a pool that is lost already keeps
// its own.
func (s *Server) markPoolLost(ctx context.Context, pool *apiv1.StoragePool, lost *apiv1.StorageLost) error {
	//nolint:wrapcheck // surfaced via writeStoreError
	return s.Store.StoragePools().PatchStoragePoolSpec(ctx, pool.NodeName, pool.StoragePoolName, func(sp *apiv1.StoragePool) error {
		if sp.Lost == nil {
			record := *lost
			sp.Lost = &record
		}

		return nil
	})
}

// recordLost emits the Warning Event StorageLost on each pool, naming
// the requester and the probe answers, and for a shared space the storage
// classes to create again, and logs the same (4.5).
func (s *Server) recordLost(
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

	log.FromContext(ctx).WithName("rest").Info("storage pool declared lost", "pool", lost.Pool,
		"requester", lost.Requester, "answers", answers)

	if s.Events == nil {
		return
	}

	for i := range pools {
		s.emitLostEvent(ctx, &pools[i], note)
	}
}

func (s *Server) emitLostEvent(ctx context.Context, pool *apiv1.StoragePool, note string) {
	if len(note) > maxEventNote {
		note = note[:maxEventNote-3] + "..."
	}

	s.Events.Eventf(s.lostEventObject(ctx, pool), nil, corev1.EventTypeWarning, lostEventReason, "DeclareLost", "%s", note)
}

// lostEventObject is the StoragePool object an Event of pool regards:
// the one in the API, so the Event carries its UID, or one that only
// names it when it cannot be read.
func (s *Server) lostEventObject(ctx context.Context, pool *apiv1.StoragePool) *crdv1alpha1.StoragePool {
	name := crdStoragePoolName(pool.NodeName, pool.StoragePoolName)
	obj := &crdv1alpha1.StoragePool{}

	if s.Client != nil && s.Client.Get(ctx, client.ObjectKey{Name: name}, obj) == nil {
		return obj
	}

	return &crdv1alpha1.StoragePool{
		TypeMeta:   metav1.TypeMeta{APIVersion: crdv1alpha1.GroupVersion.String(), Kind: "StoragePool"},
		ObjectMeta: metav1.ObjectMeta{Name: name},
	}
}

// crdStoragePoolName is the canonical object name of a pool, as the
// store creates it.
func crdStoragePoolName(node, pool string) string {
	return k8s.Name(pool + "." + node)
}

// spaceClassesNote says which storage classes stop working with a lost
// space (docs/storage-pool-lost.md 4.2): those that follow
// docs/shared-lun.md D26 name the space id, not the pool.
func spaceClassesNote(space string) string {
	return "a StorageClass whose allowRemoteVolumeAccess names " + apiv1.SharedSpaceKeyDomain + "/" + space +
		" places nothing once the space's pools are gone: create it again with the new space's id"
}

// writeLost answers success: the pools marked and the replicas and
// snapshots whose deletion now completes.
func (s *Server) writeLost(ctx context.Context, w http.ResponseWriter, pools []apiv1.StoragePool, space string) {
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
		refs, _ := s.referencingResources(ctx, pools[i].NodeName, pools[i].StoragePoolName)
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

	writeJSON(w, http.StatusOK, []apiv1.APICallRc{{
		RetCode: maskInfo | apiv1.APICallRcMaskStorPool,
		Message: what + " declared lost",
		Details: details,
		Correc:  correction,
		ObjRefs: map[string]string{objRefNode: pools[0].NodeName, objRefStorPool: pools[0].StoragePoolName},
	}})
}

func writeAlreadyLost(w http.ResponseWriter, pool *apiv1.StoragePool) {
	since := ""
	if pool.Lost != nil {
		since = " at " + pool.Lost.At.UTC().Format(time.RFC3339) + " by " + pool.Lost.Requester
	}

	writeJSON(w, http.StatusOK, []apiv1.APICallRc{{
		RetCode: maskInfo | apiv1.APICallRcMaskStorPool,
		Message: "storage pool " + pool.StoragePoolName + " on node " + pool.NodeName + " is lost already" + since,
		ObjRefs: map[string]string{objRefNode: pool.NodeName, objRefStorPool: pool.StoragePoolName},
	}})
}

func writeLostRefusal(w http.ResponseWriter, pool *apiv1.StoragePool, refusal *lostRefusal) {
	writeJSON(w, http.StatusConflict, []apiv1.APICallRc{{
		RetCode: apiCallRcError | apiv1.APICallRcMaskStorPool | apiCallRcFailInUse,
		Message: "storage pool " + pool.StoragePoolName + " on node " + pool.NodeName + " is not declared lost: " + refusal.message,
		Cause:   refusal.cause,
		Correc:  refusal.correction,
		ObjRefs: map[string]string{objRefNode: pool.NodeName, objRefStorPool: pool.StoragePoolName},
	}})
}
