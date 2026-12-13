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

package v1

import "time"

// HeaderRequesterHint carries who a client says is calling, when the
// connection itself does not tell: a client calling `sp lost` over a
// kube port-forward may name the kubeconfig user. The apiserver records it
// marked as client-supplied and unverified; the port-forward's entry in
// the kube-apiserver audit log is the authoritative identity.
const HeaderRequesterHint = "X-Blockstor-Requester-Hint"

// StorageLost is the record of an `sp lost` call on a pool, an internal
// carrier of StoragePool.Lost, not on the wire.
type StorageLost struct {
	At        time.Time
	Requester string
	// Pool is the pool the call named, as <node>/<pool>.
	Pool string
}

// StorageLostRequest is a request to declare a pool's storage lost, an
// internal carrier of StoragePool.LostRequest, not on the wire.
type StorageLostRequest struct {
	// Requester and At identify the request; At counts to the second,
	// as the API keeps a time.
	Requester string
	At        time.Time
	// WrittenAt is when the API server took the request, as it stamps
	// the write (the time of the managedFields entry that owns it),
	// not the writer's clock; zero when the store cannot tell. The
	// age limit of a request is measured from it.
	WrittenAt time.Time
}

// SameSecond tells whether two request times are the same, to the second:
// the API writes a time without its fraction, so a request whose at
// carried one reads back in its answer without it.
func SameSecond(a, b time.Time) bool {
	return a.Truncate(time.Second).Equal(b.Truncate(time.Second))
}

// The results of a request to declare a pool's storage lost.
const (
	StorageLostDeclared    = "Declared"
	StorageLostAlreadyLost = "AlreadyLost"
	StorageLostRefused     = "Refused"
	StorageLostFailed      = "Failed"
)

// StorageLostAnswer is the controller's answer to a StorageLostRequest,
// an internal carrier of StoragePool.LostAnswer, not on the wire.
type StorageLostAnswer struct {
	// Requester and At are those of the request answered.
	Requester string
	At        time.Time
	// Result is StorageLostDeclared, StorageLostAlreadyLost,
	// StorageLostRefused or StorageLostFailed.
	Result                              string
	Message, Details, Cause, Correction string
	DecidedAt                           time.Time
}

// Answers tells whether the answer is to req itself.
func (a *StorageLostAnswer) Answers(req *StorageLostRequest) bool {
	return a != nil && req != nil && a.Requester == req.Requester && SameSecond(a.At, req.At)
}

// PoolProbe is a satellite's answer to a probe request, an internal
// carrier of StoragePool.Probe, not on the wire.
type PoolProbe struct {
	Token          string
	ObservedAt     time.Time
	BackingPresent bool
	VGUUID         string
	Active         []string
	Unknown        string
}

// LostReport is the ApiCallRc a lost pool carries in its reports, so
// that `linstor sp l` shows it Faulty and says why.
func LostReport(node, pool string, lost *StorageLost) APICallRc {
	return APICallRc{
		RetCode: APICallRcMaskError | APICallRcMaskStorPool | APICallRcFailStorPoolConfigurationError,
		Message: "storage pool " + pool + " on node " + node + " was declared lost at " +
			lost.At.UTC().Format(time.RFC3339) + " (" + lost.Pool + ")",
		Cause: "`sp lost` declared the pool's storage gone. Nothing is placed, created or attached on it again; " +
			"deletions of its volumes complete without the storage.",
		Correc: "Delete the resources and snapshots that use the pool; the pool goes once it is empty. " +
			"Then create it again on new storage (docs/storage-pool-lost.md).",
		ObjRefs: map[string]string{"Node": node, "StorPool": pool},
	}
}
