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

package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"

	"github.com/LINBIT/golinstor/client"
)

// A snapshot of a definition in a qcow2 shared pool is a layer on the LUN
// (docs/shared-lun-snapshots.md 13.1): the REST door records its shared
// space and cut, the controller takes it alone, and a restore or clone
// from it restores the definition's shared volumes before any replica is
// placed. None of that is in the CRD writes the native verbs make: a
// snapshot the native door wrote straight into the store went to a node
// that has nothing to take, and failed at once. The native verbs send
// such a definition, or a snapshot of one, to the REST door instead, in
// the bodies golinstor sends, and print its answer.

// errSharedRefused carries the apiserver's refusal of a snapshot verb on
// a shared qcow2 definition.
var errSharedRefused = errors.New("refused by the apiserver")

// sharedRESTPost posts body to path on the REST door and prints the
// answer.
func sharedRESTPost(ctx context.Context, run *runContext, path string, body any) error {
	if run.REST == nil {
		return fmt.Errorf("a snapshot in a shared qcow2 pool is taken by the REST apiserver: %w", ErrNoREST)
	}

	payload, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("encode the request: %w", err)
	}

	caller, err := run.REST(ctx)
	if err != nil {
		return fmt.Errorf("reach the REST apiserver: %w", err)
	}

	defer func() { _ = caller.Close() }()

	status, answer, err := caller.Do(ctx, http.MethodPost, path, payload)
	if err != nil {
		return fmt.Errorf("POST %s: %w", path, err)
	}

	return writeAPICallRcs(run.Out, run.Flags.Machine, status, answer, errSharedRefused)
}

func definitionPath(rdName string) string {
	return "/v1/resource-definitions/" + url.PathEscape(rdName)
}

// sharedSnapshotCreate is `snapshot create` of a definition in a shared
// qcow2 pool. The REST door ignores a node list and says so.
func sharedSnapshotCreate(ctx context.Context, run *runContext, rdName, snapName string, nodes []string) error {
	body := client.Snapshot{Name: snapName, ResourceName: rdName, Nodes: nodes}

	return sharedRESTPost(ctx, run, definitionPath(rdName)+"/snapshots", body)
}

// sharedSnapshotCreateMultiple is `snapshot create-multiple` of a batch
// with a definition in a shared qcow2 pool. The whole batch goes to the
// REST door, which cuts the shared entries apart from the suspend group
// of the others, or refuses the mix.
func sharedSnapshotCreateMultiple(ctx context.Context, run *runContext, pairs []snapshotPair) error {
	body := struct {
		Snapshots []client.Snapshot `json:"snapshots"`
	}{Snapshots: make([]client.Snapshot, 0, len(pairs))}

	for _, pair := range pairs {
		body.Snapshots = append(body.Snapshots, client.Snapshot{
			Name: pair.snapshot, ResourceName: pair.resource, Nodes: run.Flags.Nodes,
		})
	}

	return sharedRESTPost(ctx, run, "/v1/actions/snapshot/multi", body)
}

// sharedClone is `resource-definition clone` of a definition in a shared
// qcow2 pool.
func sharedClone(ctx context.Context, run *runContext, srcName, target string) error {
	return sharedRESTPost(ctx, run, definitionPath(srcName)+"/clone", client.ResourceDefinitionCloneRequest{Name: target})
}

// sharedRestoreSource sends `snapshot resource restore` from a shared
// snapshot to the REST door, and reports whether it did. A snapshot that
// is not there is left to the native path, which answers a replay of a
// finished restore and the absence alike.
func sharedRestoreSource(ctx context.Context, run *runContext, args restoreArgs) (bool, error) {
	snap, err := run.Store.Snapshots().Get(ctx, args.fromResource, args.fromSnapshot)
	if isNotFound(err) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("get snapshot %s of %s: %w", args.fromSnapshot, args.fromResource, err)
	}

	if snap.SharedSpaceID == "" {
		return false, nil
	}

	return true, sharedRestoreResource(ctx, run, args)
}

// sharedRestoreResource is `snapshot resource restore` from a shared
// snapshot.
func sharedRestoreResource(ctx context.Context, run *runContext, args restoreArgs) error {
	path := definitionPath(args.fromResource) + "/snapshot-restore-resource/" + url.PathEscape(args.fromSnapshot)

	return sharedRESTPost(ctx, run, path, client.SnapshotRestore{ToResource: args.toResource, Nodes: run.Flags.Nodes})
}

// sharedRestoreVolumeDefinition is `snapshot volume-definition restore`
// from a shared snapshot.
func sharedRestoreVolumeDefinition(ctx context.Context, run *runContext, args restoreArgs) error {
	path := definitionPath(args.fromResource) + "/snapshot-restore-volume-definition/" + url.PathEscape(args.fromSnapshot)

	return sharedRESTPost(ctx, run, path, client.SnapshotRestore{ToResource: args.toResource})
}
