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
	"errors"
	"fmt"
	"net/http"
	"time"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/door"
	"github.com/cozystack/blockstor/pkg/store"
)

// DefaultSharedAttachWait bounds how long a make-available on a shared
// pool waits for the node to report its device, the 10 s the DRBD path
// uses (docs/shared-lun.md 8.1). When it runs out the call still answers
// success; linstor-csi then finds no device path, fails the publish and
// retries, and the retry is a repeat.
const DefaultSharedAttachWait = 10 * time.Second

// causeInUse is the cause LINSTOR gives with FAIL_IN_USE.
const causeInUse = "Resource is mounted/in use."

// sharedAttachPoll is how often the wait re-reads the replica.
//
//nolint:gochecknoglobals // tunable; tests shorten it
var sharedAttachPoll = 200 * time.Millisecond

func (s *Server) sharedAttachWait() time.Duration {
	if s.SharedAttachWait > 0 {
		return s.SharedAttachWait
	}

	return DefaultSharedAttachWait
}

// sharedMakeAvailable serves make-available and resource activate on a
// definition in a shared pool. It reports false when the definition is
// not in one, and the caller takes its usual path; true means the request
// was answered.
func (s *Server) sharedMakeAvailable(w http.ResponseWriter, r *http.Request, rdName, node string, dualPrimary bool) bool {
	ctx := r.Context()
	// A second consumer is served: of a raw volume as a second mapping
	// (docs/shared-lun.md 8.3), of a qcow2 volume as a standby device
	// that takes the image in turns (docs/shared-lun-qcow2.md 9).
	opts := attach.Options{DualPrimary: dualPrimary, SecondConsumerRaw: true, SecondConsumerQcow2: true}

	deadline := time.Now().Add(s.sharedAttachWait())

	var (
		granted door.Granted
		created bool
	)

	for {
		// A move asks the active node for a fresh report (D59); its
		// wait leaves the call half of its bound for the device.
		observeBy := time.Now().Add(min(time.Until(deadline)/2, door.ObserveWait))

		got, made, err := door.Activate(ctx, s.Store, rdName, node, opts, observeBy)
		created = created || made
		granted = got

		if errors.Is(err, door.ErrNotShared) {
			return false
		}

		// The LV not created yet, or the node still letting go after
		// a detach: both clear by themselves within seconds, so they
		// are waited out inside the bound instead of failing the call.
		if (errors.Is(err, attach.ErrNotReady) || errors.Is(err, attach.ErrStillReleasing)) &&
			time.Now().Add(sharedAttachPoll).Before(deadline) && ctx.Err() == nil {
			time.Sleep(sharedAttachPoll)

			continue
		}

		if err != nil {
			writeSharedAttachError(w, rdName, node, err)

			return true
		}

		break
	}

	msgs := []apiv1.APICallRc{{
		RetCode: maskInfo,
		Message: "Resource '" + rdName + "' on node '" + node + "' made available",
	}}

	if created {
		msgs[0].Message = "Resource '" + rdName + "' created on node '" + node + "' and made available"
	}

	if !s.waitSharedDevice(ctx, rdName, node, granted, deadline) {
		msgs = append(msgs, apiv1.APICallRc{
			RetCode: maskWarn,
			Message: fmt.Sprintf("Resource '%s' on node '%s' has no device yet; the node attaches it "+
				"once every node that had it let go", rdName, node),
		})
	}

	writeJSON(w, http.StatusOK, msgs)

	return true
}

// waitSharedDevice waits until node reports every granted volume Active
// under its epoch with a device path, or the deadline passes.
func (s *Server) waitSharedDevice(ctx context.Context, rdName, node string, granted door.Granted, deadline time.Time) bool {
	for {
		res, err := s.Store.Resources().Get(ctx, rdName, node)
		if err == nil && door.Ready(&res, granted) {
			return true
		}

		if !time.Now().Add(sharedAttachPoll).Before(deadline) || ctx.Err() != nil {
			return false
		}

		time.Sleep(sharedAttachPoll)
	}
}

// sharedUnmakeAvailable serves unmake-available and resource deactivate on
// a definition in a shared pool: the node moves to releasing, the replica
// stays (D13). It reports false when the definition is not in one.
func (s *Server) sharedUnmakeAvailable(w http.ResponseWriter, r *http.Request, rdName, node string) bool {
	err := door.Deactivate(r.Context(), s.Store, rdName, node)
	if errors.Is(err, door.ErrNotShared) {
		return false
	}

	if err != nil {
		writeSharedAttachError(w, rdName, node, err)

		return true
	}

	writeJSON(w, http.StatusOK, []apiv1.APICallRc{{
		RetCode: maskInfo,
		Message: "Resource '" + rdName + "' on node '" + node + "' made unavailable",
	}})

	return true
}

// writeSharedAttachError answers a refusal of the attach gate with the
// LINSTOR code a client can tell it by.
func writeSharedAttachError(w http.ResponseWriter, rdName, node string, err error) {
	refs := map[string]string{objRefRscDfn: rdName, objRefNode: node}

	switch {
	case errors.Is(err, attach.ErrInUse):
		writeJSON(w, http.StatusConflict, []apiv1.APICallRc{{
			RetCode: apiCallRcError | apiCallRcFailInUse,
			Message: fmt.Sprintf("Resource '%s' is still in use: %v", rdName, err),
			Cause:   causeInUse,
			ObjRefs: refs,
		}})
	case errors.Is(err, attach.ErrTwoActive):
		writeJSON(w, http.StatusConflict, []apiv1.APICallRc{{
			RetCode: apiCallRcError | apiCallRcFailExistsLiveMigrate,
			Message: fmt.Sprintf("Resource '%s' is in use on multiple nodes: %v", rdName, err),
			ObjRefs: refs,
		}})
	case errors.Is(err, attach.ErrSecondConsumer):
		writeJSON(w, http.StatusBadRequest, []apiv1.APICallRc{{
			RetCode: apiCallRcError | apiCallRcFailInvldLayerStack,
			Message: fmt.Sprintf("Resource '%s': %v", rdName, err),
			ObjRefs: refs,
		}})
	case errors.Is(err, attach.ErrNotFenced), errors.Is(err, attach.ErrStillReleasing), errors.Is(err, attach.ErrNotReady),
		errors.Is(err, attach.ErrNotRegistered):
		writeJSON(w, http.StatusConflict, []apiv1.APICallRc{{
			RetCode: apiCallRcError | apiCallRcFailInUse,
			Message: fmt.Sprintf("Resource '%s' cannot be attached on '%s' yet: %v", rdName, node, err),
			ObjRefs: refs,
		}})
	case errors.Is(err, door.ErrQSDFault):
		writeJSON(w, http.StatusConflict, []apiv1.APICallRc{{
			RetCode: apiCallRcError | apiv1.APICallRcFailStorPoolConfigurationError,
			Message: fmt.Sprintf("Resource '%s' cannot be attached on '%s': %v", rdName, node, err),
			Cause:   "The node's blockstor-qsd pod is missing, does not answer, or lacks the kernel modules vdpa, vduse and virtio_vdpa.",
			ObjRefs: refs,
		}})
	case errors.Is(err, door.ErrNoPool):
		writeJSON(w, http.StatusBadRequest, []apiv1.APICallRc{{
			RetCode: apiCallRcError | apiCallRcFailInvldStorPoolName,
			Message: fmt.Sprintf("Resource '%s' cannot be attached on '%s': %v", rdName, node, err),
			ObjRefs: refs,
		}})
	case errors.Is(err, store.ErrSharedAttachRefused):
		writeError(w, http.StatusConflict, err.Error())
	default:
		writeStoreError(w, err)
	}
}
