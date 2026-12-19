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

package take

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/validate"
)

// Declared is a volume a definition restores from a shared snapshot: its
// volume definition carries store.RestoreFromSnapshotProp,
// `<definition>:<snapshot>` (docs/shared-lun-snapshots.md S47).
type Declared struct {
	VolumeNumber int32
	SizeKib      int64
	// Source is the definition the snapshot is of, Snapshot its name.
	Source   string
	Snapshot string
}

// DeclaredFrom reads the restore a volume definition's props declare;
// false when they declare none.
func DeclaredFrom(volumeNumber int32, sizeKib int64, props map[string]string) (Declared, bool) {
	source, snapshot, ok := strings.Cut(props[store.RestoreFromSnapshotProp], ":")
	if !ok || source == "" || snapshot == "" {
		return Declared{}, false
	}

	return Declared{VolumeNumber: volumeNumber, SizeKib: sizeKib, Source: source, Snapshot: snapshot}, true
}

// Marker is the value of store.RestoreFromSnapshotProp a volume
// definition restored from snapshot of source carries.
func Marker(source, snapshot string) string { return source + ":" + snapshot }

// MarkRestore declares on a volume definition's props that its volume
// is restored from the shared snapshot snap (S47), the way every door
// writes it; props of a volume of any other snapshot are returned as
// they are.
func MarkRestore(props map[string]string, snap *apiv1.Snapshot) map[string]string {
	if snap.SharedSpaceID == "" {
		return props
	}

	if props == nil {
		props = map[string]string{}
	}

	props[store.RestoreFromSnapshotProp] = Marker(snap.ResourceName, snap.Name)

	return props
}

// restoredVolume is a volume a RestoreVolumes call made, for its undo.
type restoredVolume struct {
	from   string
	target *Target
	chain  []crdv1alpha1.SharedChainEntry
}

// RestoreVolumes creates the SharedVolume of every volume of definition
// in declared over the layer its snapshot names for that volume (S10,
// S47), each owned by owner. A volume restored already, by this restore
// or an earlier pass of it, is left as it is. It returns why it waits,
// empty once every volume is restored: a snapshot still being taken. A
// refusal wraps ErrRestoreRefused and takes back the volumes this call
// restored, so a retry starts clean; any other error is one of reading
// or writing. Ids are read from random (nil: crypto/rand).
func RestoreVolumes(ctx context.Context, st store.Store, shared store.SharedStore, definition string,
	owner *metav1.OwnerReference, declared []Declared, random io.Reader,
) (string, error) {
	var done []restoredVolume

	for i := range declared {
		decl := &declared[i]

		// A volume whose snapshot is still being taken waits; the ones
		// restored before it stand, and the next pass finds them.
		from, waiting, err := restoreSource(ctx, st, shared, definition, decl)
		if err == nil && waiting != "" {
			return waiting, nil
		}

		if err == nil && from == "" {
			continue
		}

		next := restoredVolume{from: from, target: &Target{
			Definition: definition, VolumeNumber: decl.VolumeNumber, VirtualSizeKib: decl.SizeKib, Owner: owner,
		}}

		if err == nil {
			next.chain, err = Restore(ctx, shared, from, next.target, random)
		}

		if err != nil {
			return "", errors.Join(fmt.Errorf("restore volume %d of %s: %w", decl.VolumeNumber, definition, err),
				undoRestored(ctx, shared, done))
		}

		done = append(done, next)
	}

	return "", nil
}

// undoRestored takes back the volumes a refused restore made.
func undoRestored(ctx context.Context, shared store.SharedStore, done []restoredVolume) error {
	errs := make([]error, 0, len(done))
	for _, back := range done {
		errs = append(errs, Unrestore(ctx, shared, back.from, back.chain, back.target))
	}

	return errors.Join(errs...)
}

// restoreSource returns the layer decl's volume is restored from, empty
// when the volume is restored already, or why it waits. A volume of that
// name that no restore made, a snapshot that failed, is gone or names no
// layer of the volume, and a lost space are refusals.
func restoreSource(ctx context.Context, st store.Store, shared store.SharedStore, definition string, decl *Declared,
) (string, string, error) {
	name := store.SharedVolumeName(definition, decl.VolumeNumber)

	vol, err := shared.SharedVolumes().GetDirect(ctx, name)

	switch {
	case err == nil && vol.Labels[LabelRestoredFrom] == "":
		return "", "", fmt.Errorf("%w: shared volume %s exists and is not this restore's", ErrRestoreRefused, name)
	case err == nil:
		// Restored by an earlier pass; one a writer has used since is
		// the volume's own now.
		return "", "", nil
	case !errors.Is(err, store.ErrNotFound):
		return "", "", fmt.Errorf("read shared volume %s: %w", name, err)
	}

	snap, err := st.Snapshots().Get(ctx, decl.Source, decl.Snapshot)
	if errors.Is(err, store.ErrNotFound) {
		return "", "", fmt.Errorf("%w: snapshot %s of %s is gone", ErrRestoreRefused, decl.Snapshot, decl.Source)
	}

	if err != nil {
		return "", "", fmt.Errorf("read snapshot %s of %s: %w", decl.Snapshot, decl.Source, err)
	}

	switch {
	case snap.SharedSpaceID == "":
		return "", "", fmt.Errorf("%w: snapshot %s of %s is not in a shared qcow2 pool", ErrRestoreRefused, decl.Snapshot, decl.Source)
	case slices.ContainsFunc(snap.Flags, func(flag string) bool { return strings.HasPrefix(flag, "FAILED") }):
		return "", "", fmt.Errorf("%w: snapshot %s of %s failed", ErrRestoreRefused, decl.Snapshot, decl.Source)
	case !slices.Contains(snap.Flags, apiv1.SnapshotFlagSuccessful):
		return "", "snapshot " + decl.Snapshot + " of " + decl.Source + " is being taken", nil
	}

	err = spaceNotLost(ctx, shared, snap.SharedSpaceID)
	if err != nil {
		return "", "", err
	}

	err = targetInSpace(ctx, st, definition, snap.SharedSpaceID)
	if err != nil {
		return "", "", err
	}

	idx := slices.IndexFunc(snap.SharedLayers, func(l apiv1.SnapshotSharedLayer) bool { return l.VolumeNumber == decl.VolumeNumber })
	if idx < 0 {
		return "", "", fmt.Errorf("%w: snapshot %s names no layer of volume %d", ErrRestoreRefused, decl.Snapshot, decl.VolumeNumber)
	}

	return snap.SharedLayers[idx].Layer, "", nil
}

// targetInSpace refuses a restore into a definition whose replicas are
// not in a qcow2 shared pool of space: its volume would reference layers
// of a LUN its replicas do not read. A definition with no replica yet
// passes; a door places its replicas in the space's pools once restored.
func targetInSpace(ctx context.Context, st store.Store, definition, space string) error {
	replicas, err := st.Resources().ListByDefinition(ctx, definition)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("list the replicas of %s: %w", definition, err)
	}

	if len(replicas) == 0 {
		return nil
	}

	pools, err := st.StoragePools().List(ctx)
	if err != nil {
		return fmt.Errorf("list storage pools: %w", err)
	}

	pool, ok := validate.DefinitionSharedPool(replicas, pools)

	switch {
	case !ok || pool.ProviderKind != apiv1.StoragePoolKindSharedLVMQcow2:
		return fmt.Errorf("%w: the replicas of %s are not in a %s pool", ErrRestoreRefused, definition,
			apiv1.StoragePoolKindSharedLVMQcow2)
	case pool.SharedSpaceID != space:
		return fmt.Errorf("%w: the replicas of %s are in shared space %s, the snapshot in %s", ErrRestoreRefused,
			definition, pool.SharedSpaceID, space)
	}

	return nil
}

// spaceNotLost refuses a restore from a lost space (S43): nothing reads
// its LUN.
func spaceNotLost(ctx context.Context, shared store.SharedStore, space string) error {
	obj, err := shared.SharedSpaces().Get(ctx, space)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("read shared space %s: %w", space, err)
	}

	if obj.Spec.Lost != nil {
		return fmt.Errorf("%w: shared space %s is lost", ErrRestoreRefused, space)
	}

	return nil
}
