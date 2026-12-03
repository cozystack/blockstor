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
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/LINBIT/golinstor/client"
	"github.com/LINBIT/golinstor/clonestatus"
	"github.com/cockroachdb/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/clonetransform"
	"github.com/cozystack/blockstor/pkg/drbd"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/satellite/stream"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/store/k8s"
)

// A clone with a transform (docs/clone-transform.md) copies the source's
// data into a new definition and changes its encryption on the way: each
// side is either plain or a LUKS2 volume above DRBD, the format
// blockstor-csi opens on the attach node. It is a blockstor extension of
// LINSTOR's clone: a request without `transform` is LINSTOR's clone,
// unchanged.
//
// The keys arrive in the request, which is taken only over the apiserver's
// mutual TLS, and leave it only for the satellite that copies, over the
// satellites' stream channel under the apiserver's own stream certificate.
// No object, property, status, Event or log line carries them.

// cloneTransformSide is one side of a transform: plain when absent or when
// LUKSAboveDRBD is false.
type cloneTransformSide struct {
	LUKSAboveDRBD bool `json:"luks_above_drbd,omitempty"`

	// SlotKey is the keyslot key of the LUKS2 header, the bytes
	// blockstor-csi hands cryptsetup as a key file; base64 in JSON.
	SlotKey []byte `json:"slot_key,omitempty"`

	// PBKDFMemoryKiB and PBKDFIterTimeMs are the Argon2id cost of the
	// target's new keyslot; the source takes neither.
	PBKDFMemoryKiB  int `json:"pbkdf_memory_kib,omitempty"`
	PBKDFIterTimeMs int `json:"pbkdf_iter_time_ms,omitempty"`
}

func (s *cloneTransformSide) luks() bool { return s != nil && s.LUKSAboveDRBD }

// cloneTransform is the request's `transform` object.
type cloneTransform struct {
	Source *cloneTransformSide `json:"source,omitempty"`
	Target *cloneTransformSide `json:"target,omitempty"`
}

// clear overwrites the keys.
func (t *cloneTransform) clear() {
	if t == nil {
		return
	}

	for _, side := range []*cloneTransformSide{t.Source, t.Target} {
		if side != nil {
			clear(side.SlotKey)
		}
	}
}

func (t *cloneTransform) keys() clonetransform.Keys {
	var keys clonetransform.Keys

	if t.Source.luks() {
		keys.Source = t.Source.SlotKey
	}

	if t.Target.luks() {
		keys.Target = t.Target.SlotKey
	}

	return keys
}

// CloneTransformKeyPusher delivers the keys of a clone transform to the
// satellite of a node.
type CloneTransformKeyPusher interface {
	PushCloneTransformKeys(ctx context.Context, node, target, job string, keys clonetransform.Keys) error
}

// StreamKeyPusher delivers keys over the satellites' stream channel,
// presenting the apiserver's stream client certificate, to the node's
// address its Node object records.
type StreamKeyPusher struct {
	Client *stream.Client
	Store  store.Store
}

// PushCloneTransformKeys implements CloneTransformKeyPusher.
func (p *StreamKeyPusher) PushCloneTransformKeys(
	ctx context.Context, node, target, job string, keys clonetransform.Keys,
) error {
	n, err := p.Store.Nodes().Get(ctx, node)
	if err != nil {
		return errors.Wrapf(err, "node %s", node)
	}

	addr := ""

	for _, nic := range n.NetInterfaces {
		if nic.Address != "" && (addr == "" || nic.Name == "default") {
			addr = nic.Address
		}
	}

	if addr == "" {
		return errors.Errorf("node %s has no address to reach its satellite at", node)
	}

	return p.Client.PushTransformKeys(ctx, stream.PeerAddr(addr), target, job, keys) //nolint:wrapcheck // names the peer
}

// transformAuthenticated reports whether r came over the mutual-TLS
// listener with a verified client certificate.
func (s *Server) transformAuthenticated(r *http.Request) bool {
	if s.TransformAuthenticated != nil {
		return s.TransformAuthenticated(r)
	}

	return r.TLS != nil && len(r.TLS.VerifiedChains) > 0
}

// cloneTransformRefusal is a refusal of a transform before anything is
// written.
func cloneTransformRefusal(srcName, message, correction string) *apiv1.APICallRc {
	return &apiv1.APICallRc{
		RetCode: apiCallRcError,
		Message: "clone of resource definition '" + srcName + "' with transform: " + message,
		Correc:  correction,
	}
}

// checkTransform validates the transform object alone.
func checkTransform(t *cloneTransform) (string, bool) {
	sides := map[string]*cloneTransformSide{"source": t.Source, "target": t.Target}

	for name, side := range sides {
		switch {
		case side == nil:
		case side.LUKSAboveDRBD && len(side.SlotKey) == 0:
			return name + " is luks_above_drbd but carries no slot_key", false
		case !side.LUKSAboveDRBD && len(side.SlotKey) > 0:
			return name + " carries a slot_key but is not luks_above_drbd", false
		case len(side.SlotKey) > clonetransform.MaxKeyBytes:
			return name + " slot_key is longer than " + strconv.Itoa(clonetransform.MaxKeyBytes) + " bytes", false
		case side.PBKDFMemoryKiB < 0 || side.PBKDFIterTimeMs < 0:
			return name + " has a negative PBKDF cost", false
		}
	}

	if t.Source != nil && (t.Source.PBKDFMemoryKiB != 0 || t.Source.PBKDFIterTimeMs != 0) {
		return "the source's header is read, not written: it takes no PBKDF cost", false
	}

	if !t.Source.luks() && !t.Target.luks() {
		return "both sides are plain; clone without transform", false
	}

	return "", true
}

// cloneWithTransform serves a clone request that carries `transform`. Every
// refusal comes before anything is written; the keys are cleared when the
// request is answered.
func (s *Server) cloneWithTransform(w http.ResponseWriter, r *http.Request, srcName string, req *rdCloneRequest) {
	defer req.Transform.clear()

	ctx := r.Context()

	if !s.transformAuthenticated(r) {
		writeCloneRefused(w, http.StatusForbidden, srcName, req.Name, cloneTransformRefusal(srcName,
			"keys are taken only over the mutual-TLS listener", "send the request to the apiserver's TLS port with a client certificate"))

		return
	}

	if s.CloneTransformKeys == nil {
		writeCloneRefused(w, http.StatusNotImplemented, srcName, req.Name, cloneTransformRefusal(srcName,
			"the apiserver has no stream certificate to reach the satellites with",
			"start the apiserver with --stream-tls-cert-file, --stream-tls-key-file and --stream-tls-ca-file"))

		return
	}

	if !s.cloneRequestShapeIsUsable(ctx, w, srcName, req) {
		return
	}

	if msg, ok := checkTransform(req.Transform); !ok {
		writeCloneRefused(w, http.StatusBadRequest, srcName, req.Name, cloneTransformRefusal(srcName, msg, ""))

		return
	}

	src, ok := s.transformSource(ctx, w, srcName, req)
	if !ok {
		return
	}

	existing, err := s.Store.ResourceDefinitions().GetUncached(ctx, req.Name)
	if err == nil {
		s.resumeCloneTransform(ctx, w, src, req, &existing)

		return
	}

	if !errors.Is(err, store.ErrNotFound) {
		writeCloneTargetUnreadable(w, srcName, req.Name, err)

		return
	}

	s.startCloneTransform(w, r, src, req)
}

// transformSource reads the source and checks it can be transformed: it has
// volumes, DRBD and no LUKS layer of blockstor's below it, and the request
// asks for its stack. False means a refusal has been written.
func (s *Server) transformSource(
	ctx context.Context, w http.ResponseWriter, srcName string, req *rdCloneRequest,
) (*apiv1.ResourceDefinition, bool) {
	src, err := s.Store.ResourceDefinitions().Get(ctx, srcName)
	if err != nil {
		writeCloneStoreError(w, srcName, req.Name, err)

		return nil, false
	}

	stack, ok := s.cloneSourceLayerStack(ctx, w, &src, req.Name)
	if !ok || !cloneLayerStackIsHonourable(w, &src, req, stack) {
		return nil, false
	}

	switch {
	case apiv1.LayerInStack(stack, apiv1.LayerKindLUKS):
		writeCloneRefused(w, http.StatusConflict, srcName, req.Name, cloneTransformRefusal(srcName,
			"the source has blockstor's own LUKS layer below DRBD, and a transform handles LUKS above DRBD only",
			"clone it without transform"))

		return nil, false
	case !apiv1.LayerInStack(stack, apiv1.LayerKindDRBD):
		writeCloneRefused(w, http.StatusConflict, srcName, req.Name, cloneTransformRefusal(srcName,
			"the source has no DRBD layer to copy through", ""))

		return nil, false
	}

	src.LayerStack = stack

	return &src, true
}

// startCloneTransform takes the snapshot, creates the target with one
// replica on the copying node and the record of the transform, and delivers
// the keys to that node's satellite.
func (s *Server) startCloneTransform(w http.ResponseWriter, r *http.Request, src *apiv1.ResourceDefinition, req *rdCloneRequest) {
	ctx := r.Context()

	srcVDs, err := store.LiveVolumes(ctx, s.Store, src.Name)
	if err != nil || len(apiv1.LiveVolumeDefinitions(srcVDs)) == 0 {
		writeCloneRefused(w, http.StatusConflict, src.Name, req.Name, cloneTransformRefusal(src.Name,
			"the source has no volume to copy", ""))

		return
	}

	node, pool, ok := s.transformNode(ctx, w, src, req)
	if !ok || !cloneSnapshotNameIsUsable(w, src.Name, req.Name) {
		return
	}

	snap, _, ok := s.ensureCloneSnapshot(w, r, src, req.Name, nil)
	if !ok {
		return
	}

	spec := &clonetransform.Spec{
		Job: newTransformJob(), Node: node, Snapshot: src.Name + ":" + snap.Name,
		SourceLUKS: req.Transform.Source.luks(), TargetLUKS: req.Transform.Target.luks(),
	}

	if req.Transform.Target != nil {
		spec.PBKDFMemoryKiB = req.Transform.Target.PBKDFMemoryKiB
		spec.PBKDFIterTimeMs = req.Transform.Target.PBKDFIterTimeMs
	}

	if spec.TargetLUKS && spec.PBKDFMemoryKiB == 0 {
		spec.PBKDFMemoryKiB = clonetransform.DefaultPBKDFMemoryKiB
	}

	err = s.createTransformTarget(ctx, src, apiv1.LiveVolumeDefinitions(srcVDs), req, spec, pool)
	if err != nil {
		writeCloneStoreError(w, src.Name, req.Name, err)

		return
	}

	s.deliverTransformKeys(ctx, w, src.Name, req, spec)
}

// deliverTransformKeys hands the keys to the copying node and answers.
func (s *Server) deliverTransformKeys(
	ctx context.Context, w http.ResponseWriter, srcName string, req *rdCloneRequest, spec *clonetransform.Spec,
) {
	err := s.CloneTransformKeys.PushCloneTransformKeys(ctx, spec.Node, req.Name, spec.Job, req.Transform.keys())
	if err != nil {
		// The target stays; the retry of this request delivers again.
		writeCloneRefused(w, http.StatusServiceUnavailable, srcName, req.Name, cloneTransformRefusal(srcName,
			"the keys could not be delivered to the satellite of "+spec.Node+": "+scrubImplDetails(err.Error()),
			"retry the request; it delivers them again"))

		return
	}

	writeCloneStarted(w, srcName, req.Name, "resource definition clone with transform started: "+req.Name, nil)
}

// transformNode picks the node that copies: one with a disk of the source,
// sorted by name, and the pool the source is on there. False means a
// refusal has been written.
func (s *Server) transformNode(
	ctx context.Context, w http.ResponseWriter, src *apiv1.ResourceDefinition, req *rdCloneRequest,
) (string, string, bool) {
	replicas, err := s.Store.Resources().ListByDefinition(ctx, src.Name)
	if err != nil {
		writeCloneStoreError(w, src.Name, req.Name, err)

		return "", "", false
	}

	slices.SortFunc(replicas, func(a, b apiv1.Resource) int { return strings.Compare(a.NodeName, b.NodeName) })

	for i := range replicas {
		pool := replicas[i].Props["StorPoolName"]
		if isDisklessReplica(&replicas[i]) || pool == "" || slices.Contains(replicas[i].Flags, rdFlagDelete) {
			continue
		}

		return replicas[i].NodeName, pool, true
	}

	writeCloneRefused(w, http.StatusConflict, src.Name, req.Name, cloneTransformRefusal(src.Name,
		"no replica of the source has a disk to copy from", ""))

	return "", "", false
}

// createTransformTarget creates the target: the source's group and stack,
// its travelling props with the request's edits and the transform record,
// a volume per source volume, sized for the target's header, and one
// replica on the copying node. A target half created is deleted again.
func (s *Server) createTransformTarget(
	ctx context.Context, src *apiv1.ResourceDefinition, srcVDs []apiv1.VolumeDefinition,
	req *rdCloneRequest, spec *clonetransform.Spec, pool string,
) error {
	record, err := spec.Encode()
	if err != nil {
		return err //nolint:wrapcheck // says what it encoded
	}

	target := apiv1.ResourceDefinition{
		Name:              req.Name,
		ResourceGroupName: src.ResourceGroupName,
		LayerStack:        slices.Clone(src.LayerStack),
		PeerSlots:         store.ReplicaPeerSlots(0, src.PeerSlots),
		Props:             map[string]string{},
	}

	if req.ResourceGroup != "" {
		target.ResourceGroupName = req.ResourceGroup
	}

	maps.Copy(target.Props, store.TravellingProps(src.Props))
	drbd.DropSharedSecret(target.Props)
	maps.Copy(target.Props, req.OverrideProps)

	for _, key := range req.DeleteProps {
		delete(target.Props, key)
	}

	deletePropNamespaces(target.Props, req.DeleteNamespaces)

	target.Props[clonetransform.SpecProp] = record

	err = store.SeedPeerAuthentication(ctx, s.Store, &target, "")
	if err != nil {
		return err //nolint:wrapcheck // surfaced via writeCloneStoreError
	}

	err = s.Store.ResourceDefinitions().Create(ctx, &target)
	if err != nil {
		return err //nolint:wrapcheck // surfaced via writeCloneStoreError
	}

	err = s.populateTransformTarget(ctx, srcVDs, req.Name, spec, pool)
	if err != nil {
		_ = s.Store.ResourceDefinitions().Delete(context.WithoutCancel(ctx), req.Name)

		return err
	}

	return nil
}

func (s *Server) populateTransformTarget(
	ctx context.Context, srcVDs []apiv1.VolumeDefinition, target string, spec *clonetransform.Spec, pool string,
) error {
	for i := range srcVDs {
		size := srcVDs[i].SizeKib
		if spec.TargetLUKS && !spec.SourceLUKS {
			size += clonetransform.ReserveBytes / 1024
		}

		err := s.Store.VolumeDefinitions().Create(ctx, target, &apiv1.VolumeDefinition{
			VolumeNumber: srcVDs[i].VolumeNumber, SizeKib: size,
		})
		if err != nil {
			return err //nolint:wrapcheck // surfaced via writeCloneStoreError
		}
	}

	return s.Store.Resources().Create(ctx, &apiv1.Resource{ //nolint:wrapcheck // surfaced via writeCloneStoreError
		Name: target, NodeName: spec.Node, Props: map[string]string{"StorPoolName": pool},
	})
}

// resumeCloneTransform answers a request whose target exists: a finished
// transform is answered as done; an unfinished one gets its keys again, so a
// copy whose satellite restarted can go on; a failed one starts over under a
// new job, from the same snapshot. A target this transform did not create is
// refused.
func (s *Server) resumeCloneTransform(
	ctx context.Context, w http.ResponseWriter, src *apiv1.ResourceDefinition, req *rdCloneRequest,
	target *apiv1.ResourceDefinition,
) {
	spec, found, err := clonetransform.SpecOf(target.Props)
	if found && err == nil {
		snapRD, _, _ := spec.SnapshotParts()
		found = naming.Same(snapRD, src.Name)
	}

	if !found || err != nil {
		writeCloneRefused(w, http.StatusConflict, src.Name, req.Name, &apiv1.APICallRc{
			RetCode: apiCallRcError | apiCallRcFailExistsRscDfn,
			Message: "resource definition '" + req.Name + "' already exists and is not a transform clone of '" + src.Name + "'",
		})

		return
	}

	switch s.transformState(ctx, target, spec) {
	case clonetransform.ReasonDone:
		writeCloneStarted(w, src.Name, req.Name, cloneDoneMessage(true, req.Name), nil)

		return
	case clonetransform.ReasonFailed:
		spec.Job = newTransformJob()

		err = s.recordTransform(ctx, target.Name, spec)
		if err != nil {
			writeCloneStoreError(w, src.Name, req.Name, err)

			return
		}
	}

	if req.Transform.Source.luks() != spec.SourceLUKS || req.Transform.Target.luks() != spec.TargetLUKS {
		writeCloneRefused(w, http.StatusConflict, src.Name, req.Name, cloneTransformRefusal(src.Name,
			"the target was started with another transform", "delete '"+req.Name+"' and clone again"))

		return
	}

	s.deliverTransformKeys(ctx, w, src.Name, req, spec)
}

// recordTransform rewrites the transform record of target.
func (s *Server) recordTransform(ctx context.Context, target string, spec *clonetransform.Spec) error {
	record, err := spec.Encode()
	if err != nil {
		return err //nolint:wrapcheck // says what it encoded
	}

	return s.Store.ResourceDefinitions().PatchResourceDefinitionSpec(ctx, target, //nolint:wrapcheck // surfaced via writeCloneStoreError
		func(rd *apiv1.ResourceDefinition) error {
			if rd.Props == nil {
				rd.Props = map[string]string{}
			}

			rd.Props[clonetransform.SpecProp] = record

			return nil
		})
}

// transformState is the reason of the copying replica's CloneTransformed
// condition for spec's job: Done, Failed, Copying, or "" before it starts.
func (s *Server) transformState(ctx context.Context, target *apiv1.ResourceDefinition, spec *clonetransform.Spec) string {
	if s.Client == nil {
		return ""
	}

	var replica crdv1alpha1.Resource

	err := s.Client.Get(ctx, ctrlclient.ObjectKey{Name: k8s.ResourceCRName(naming.Key(target.Name), spec.Node)}, &replica)
	if err != nil {
		return ""
	}

	cond := meta.FindStatusCondition(replica.Status.Conditions, clonetransform.ConditionType)
	if cond == nil || !strings.HasPrefix(cond.Message, "job "+spec.Job+": ") {
		return ""
	}

	return cond.Reason
}

// answerTransformCloneStatus answers the clone poll for a transform target:
// COMPLETE once the copy is done, which also releases the clone's snapshot;
// 404 otherwise, as for every unfinished clone (answerMarkedCloneStatus), so
// the driver sends the POST again, which delivers the keys again or starts
// a failed copy over.
func (s *Server) answerTransformCloneStatus(
	ctx context.Context, w http.ResponseWriter, srcName string, target *apiv1.ResourceDefinition, spec *clonetransform.Spec,
) {
	if s.transformState(ctx, target, spec) != clonetransform.ReasonDone {
		writeJSON(w, http.StatusNotFound, []apiv1.APICallRc{{
			RetCode: apiCallRcError | apiCallRcFailNotFoundRscDfn,
			Message: "clone '" + target.Name + "' of '" + srcName + "' is not finished",
		}})

		return
	}

	if snapRD, snapName, ok := spec.SnapshotParts(); ok {
		_ = s.Store.Snapshots().Delete(ctx, snapRD, snapName)
	}

	writeJSON(w, http.StatusOK, client.ResourceDefinitionCloneStatus{Status: clonestatus.Complete})
}

func newTransformJob() string {
	raw := make([]byte, 8)
	_, _ = rand.Read(raw)

	return hex.EncodeToString(raw)
}
