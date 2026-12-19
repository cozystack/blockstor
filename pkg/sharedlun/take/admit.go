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
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
)

// The checks of a shared snapshot before its take's first write
// (docs/shared-lun-snapshots.md S47): what REST checked when a request
// came in, made by the controller on the objects alone, so a Snapshot
// written by any door passes them.

var (
	// ErrVolumeMissing: the definition's volume has no SharedVolume yet.
	ErrVolumeMissing = errors.New("the shared volume is not created yet")
	// ErrChainChange: another take of the volume asked for its next top.
	ErrChainChange = errors.New("another chain change of the shared volume is pending")
	// ErrGroupAcrossNodes: the cut would span running qcow2 volumes that
	// the suspend of one node cannot hold together (S24).
	ErrGroupAcrossNodes = errors.New("a snapshot of several running qcow2 volumes at one instant is served only " +
		"when one node writes them all")
	// ErrMixedRunning: a batch has a running qcow2 volume beside entries
	// of other pools, whose suspend group would freeze them while the
	// volume goes on writing (S24). Every door answers it with this text.
	ErrMixedRunning = fmt.Errorf("%w; a running qcow2 volume is not cut beside the suspend group of other pools",
		ErrGroupAcrossNodes)
	// ErrMixedBatch: a group written with the generic group fields mixes
	// definitions in a qcow2 shared pool with definitions in other pools;
	// the doors take such a request as two, a kubectl group cannot be.
	ErrMixedBatch = errors.New("a snapshot group mixes definitions in a qcow2 shared pool with definitions " +
		"in other pools: write the qcow2 snapshots as a batch of their own " +
		"(annotation " + crdv1alpha1.SnapshotAnnotationSharedBatch + ") and the others as a group")
)

// RefusalError is a take refused before its first write: Reason is the
// reason of the snapshot's SnapshotComplete condition
// (crdv1alpha1.SnapshotReason*), which tells a door how to answer it.
type RefusalError struct {
	Reason string
	Err    error
}

func (r *RefusalError) Error() string { return r.Err.Error() }

func (r *RefusalError) Unwrap() error { return r.Err }

// RefusalOf returns the refusal err carries, if any.
func RefusalOf(err error) (*RefusalError, bool) {
	var refusal *RefusalError
	if errors.As(err, &refusal) {
		return refusal, true
	}

	return nil, false
}

func refuse(reason string, err error) error {
	return &RefusalError{Reason: reason, Err: err}
}

// Admit checks the volumes numbered volumes of definition for a take:
// every one has its SharedVolume, none is being deleted, attached on two
// nodes (S7), at a full chain (S28) or with another take's next top
// pending (S23). A merge is no refusal: the take cancels it. A refusal
// is a *RefusalError; any other error is one of reading.
func Admit(ctx context.Context, shared store.SharedStore, definition string, volumes []int32) error {
	for _, vn := range volumes {
		name := store.SharedVolumeName(definition, vn)

		// A direct read: a volume a lagging cache does not show yet would
		// be refused as missing.
		vol, err := shared.SharedVolumes().GetDirect(ctx, name)
		if errors.Is(err, store.ErrNotFound) {
			return refuse(crdv1alpha1.SnapshotReasonInUse, fmt.Errorf("%w: %s", ErrVolumeMissing, name))
		}

		if err != nil {
			return fmt.Errorf("read shared volume %s: %w", name, err)
		}

		err = sealedChain(ctx, shared, &vol)
		if errors.Is(err, ErrChainSealed) {
			return refuse(crdv1alpha1.SnapshotReasonChainSealed, err)
		}

		if err != nil {
			return err
		}

		err = Shaped(&vol)
		if err == nil && vol.Spec.NextTop != nil {
			err = fmt.Errorf("%w: %s", ErrChainChange, name)
		}

		if err != nil {
			return refuse(crdv1alpha1.SnapshotReasonInUse, err)
		}
	}

	return nil
}

// sealedChain is Sealed on the snapshots' layers, read only for a chain
// at its bound.
func sealedChain(ctx context.Context, shared store.SharedStore, vol *crdv1alpha1.SharedVolume) error {
	if !chainFull(vol) {
		return nil
	}

	refs, err := shared.SnapshotLayers().List(ctx)
	if err != nil {
		return fmt.Errorf("list the layers of the snapshots: %w", err)
	}

	err = Sealed(vol, refs)
	if err != nil {
		return fmt.Errorf("snapshot of shared volume %s: %w", vol.Name, err)
	}

	return nil
}

// cutIDBytes is the size of a cut's random id.
const cutIDBytes = 8

// CutOf is the cut of a snapshot of the shared definitions rds (S24):
// their running qcow2 volumes, sorted, when more than one runs; nil
// when at most one does, whose own switch is its cut. Volumes written on
// several nodes, with no writer, or more than a cut holds, are a
// *RefusalError with the reason GroupAcrossNodes; any other error is one of
// reading. The id is read from random (nil: crypto/rand) and the
// deadline is CutDeadline from now.
func CutOf(ctx context.Context, shared store.SharedStore, rds []string, now time.Time, random io.Reader) (*Cut, error) {
	if len(rds) == 0 {
		return nil, nil //nolint:nilnil // no cut is a nil one
	}

	vols, err := shared.SharedVolumes().List(ctx)
	if err != nil {
		return nil, fmt.Errorf("list the shared volumes: %w", err)
	}

	var names []string

	writers := map[string]string{}

	for i := range vols {
		vol := &vols[i]
		if vol.Spec.Format != crdv1alpha1.SharedVolumeFormatQcow2 || len(vol.Spec.Attach.Nodes) == 0 ||
			!slices.ContainsFunc(rds, func(rd string) bool { return naming.Same(rd, vol.Spec.ResourceDefinition) }) {
			continue
		}

		names = append(names, vol.Name)
		writers[naming.Key(vol.Spec.Attach.WriterNode)] = vol.Spec.Attach.WriterNode
	}

	if len(names) < 2 {
		return nil, nil //nolint:nilnil // no cut is a nil one
	}

	if _, none := writers[""]; none || len(writers) > 1 {
		return nil, refuse(crdv1alpha1.SnapshotReasonGroupAcrossNodes,
			fmt.Errorf("%w: they run on %q", ErrGroupAcrossNodes, slices.Sorted(maps.Values(writers))))
	}

	if len(names) > crdv1alpha1.MaxCutVolumes {
		return nil, refuse(crdv1alpha1.SnapshotReasonGroupAcrossNodes,
			fmt.Errorf("%w: %d volumes run, a cut holds at most %d", ErrGroupAcrossNodes, len(names), crdv1alpha1.MaxCutVolumes))
	}

	cutID := make([]byte, cutIDBytes)

	_, err = io.ReadFull(randomOr(random), cutID)
	if err != nil {
		return nil, fmt.Errorf("make the id of a cut: %w", err)
	}

	slices.Sort(names)

	return &Cut{
		ID: hex.EncodeToString(cutID), Node: slices.Collect(maps.Values(writers))[0], Volumes: names,
		Deadline: now.Add(CutDeadline).UTC().Truncate(time.Second),
	}, nil
}

// RunningVolumes counts the attached qcow2 volumes of the definitions
// rds. A multi-snapshot request with one of them beside entries of
// other pools is refused before anything of it is written: the suspend
// group of the others would cut while the volume goes on writing (S24).
func RunningVolumes(ctx context.Context, shared store.SharedStore, rds []string) (int, error) {
	vols, err := shared.SharedVolumes().List(ctx)
	if err != nil {
		return 0, fmt.Errorf("list shared volumes: %w", err)
	}

	running := 0

	for i := range vols {
		if len(vols[i].Spec.Attach.Nodes) > 0 &&
			slices.ContainsFunc(rds, func(rd string) bool { return naming.Same(rd, vols[i].Spec.ResourceDefinition) }) {
			running++
		}
	}

	return running, nil
}

func randomOr(random io.Reader) io.Reader {
	if random == nil {
		return rand.Reader
	}

	return random
}
