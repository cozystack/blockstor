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
	"fmt"
	"maps"
	"net/http"
	"slices"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
)

// cutIDBytes is the size of a cut's random id.
const cutIDBytes = 8

// sharedCutOf is the cut of a snapshot of the shared definitions rds
// (docs/shared-lun-snapshots.md S24): their running qcow2 volumes,
// sorted, when more than one runs; nil when at most one does, whose own
// switch is its cut. Volumes written on several nodes, or with no
// writer, or more than a cut holds, are refused with a
// volumeRefusalError wrapping errSharedGroupOnline; any other error is
// one of reading.
func (s *Server) sharedCutOf(ctx context.Context, rds []string) (*take.Cut, error) {
	shared, ok := s.Store.(store.SharedStore)
	if !ok || len(rds) == 0 {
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
		return nil, volumeRefusalError{fmt.Errorf("%w: they run on %q", errSharedGroupOnline,
			slices.Sorted(maps.Values(writers)))}
	}

	if len(names) > crdv1alpha1.MaxCutVolumes {
		return nil, volumeRefusalError{fmt.Errorf("%w: %d volumes run, a cut holds at most %d", errSharedGroupOnline,
			len(names), crdv1alpha1.MaxCutVolumes)}
	}

	var random [cutIDBytes]byte

	_, err = rand.Read(random[:])
	if err != nil {
		return nil, fmt.Errorf("make the id of a cut: %w", err)
	}

	slices.Sort(names)

	return &take.Cut{
		ID: hex.EncodeToString(random[:]), Node: slices.Collect(maps.Values(writers))[0], Volumes: names,
		Deadline: time.Now().Add(take.CutDeadline).UTC().Truncate(time.Second),
	}, nil
}

// answerSharedCut answers a cut that cannot be served with 501, and an
// error of reading as such; false when an answer has been written.
func (s *Server) answerSharedCut(w http.ResponseWriter, rd string, err error) bool {
	refusal, readErr := splitRefusal(err)
	if readErr != nil {
		writeStoreError(w, readErr)

		return false
	}

	if refusal == nil {
		return true
	}

	what := "snapshot"
	if rd != "" {
		what = "snapshot of resource definition '" + rd + "'"
	}

	writeError(w, http.StatusNotImplemented, what+" refused: "+refusal.Error())

	return false
}

// setSharedCut records cut on snap, and takes off one the request
// carried: the cut is the server's to decide.
func setSharedCut(snap *apiv1.Snapshot, cut *take.Cut) {
	delete(snap.Annotations, crdv1alpha1.SnapshotAnnotationSharedCut)

	if cut == nil {
		return
	}

	if snap.Annotations == nil {
		snap.Annotations = map[string]string{}
	}

	snap.Annotations[crdv1alpha1.SnapshotAnnotationSharedCut] = cut.String()
}
