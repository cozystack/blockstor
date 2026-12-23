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

package k8s

import (
	"context"
	"slices"

	"github.com/cockroachdb/errors"
	"k8s.io/client-go/util/retry"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/store"
)

// SharedLayers implements store.SharedStore.
func (s *Store) SharedLayers() store.SharedLayerStore {
	return &sharedLayers{c: s.c, apiReader: s.apiReader}
}

// SnapshotLayers implements store.SharedStore.
func (s *Store) SnapshotLayers() store.SnapshotLayerStore {
	return &snapshotLayers{c: s.c, apiReader: s.apiReader}
}

type snapshotLayers struct {
	c         ctrlclient.Client
	apiReader ctrlclient.Reader
}

type sharedLayers struct {
	c ctrlclient.Client
	// apiReader is the manager's direct reader, when the store has one;
	// the Direct reads use it.
	apiReader ctrlclient.Reader
}

// direct is the reader of the reads S22 decides on.
func direct(c ctrlclient.Client, apiReader ctrlclient.Reader) ctrlclient.Reader {
	if apiReader != nil {
		return apiReader
	}

	return c
}

func (s *sharedLayers) Get(ctx context.Context, name string) (crdv1alpha1.SharedLayer, error) {
	return s.get(ctx, s.c, name)
}

func (s *sharedLayers) GetDirect(ctx context.Context, name string) (crdv1alpha1.SharedLayer, error) {
	return s.get(ctx, direct(s.c, s.apiReader), name)
}

func (s *sharedLayers) List(ctx context.Context) ([]crdv1alpha1.SharedLayer, error) {
	return s.list(ctx, s.c)
}

func (s *sharedLayers) ListDirect(ctx context.Context) ([]crdv1alpha1.SharedLayer, error) {
	return s.list(ctx, direct(s.c, s.apiReader))
}

func (s *sharedLayers) Create(ctx context.Context, layer *crdv1alpha1.SharedLayer) error {
	obj := layer.DeepCopy()
	if !slices.Contains(obj.Finalizers, crdv1alpha1.SharedLayerFinalizer) {
		obj.Finalizers = append(obj.Finalizers, crdv1alpha1.SharedLayerFinalizer)
	}

	err := s.c.Create(ctx, obj)
	if err != nil {
		return sharedErr(err, "shared layer", layer.Name)
	}

	return nil
}

// Update reads through the direct reader, so the compare-and-swap of S25
// never starts from a copy the cache has not caught up with; the API
// server refuses the write if the object changed since.
func (s *sharedLayers) Update(ctx context.Context, name string, mutate store.LayerMutation) (crdv1alpha1.SharedLayer, error) {
	var out crdv1alpha1.SharedLayer

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		layer, err := s.get(ctx, direct(s.c, s.apiReader), name)
		if err != nil {
			return &decided{err: err}
		}

		out = layer
		next := *layer.DeepCopy()

		changed, err := mutate(&next)
		if err != nil {
			return &decided{err: err}
		}

		if !changed {
			return nil
		}

		err = store.CheckLayerWrite(&layer, &next)
		if err != nil {
			return &decided{err: err}
		}

		err = s.c.Update(ctx, &next)
		if err == nil {
			out = next
		}

		return err //nolint:wrapcheck // wrapped below
	})

	var stop *decided
	if errors.As(err, &stop) {
		return out, stop.err
	}

	if err != nil {
		return out, sharedErr(err, "shared layer", name)
	}

	return out, nil
}

func (s *sharedLayers) PatchStatus(ctx context.Context, name string, mutate func(*crdv1alpha1.SharedLayerStatus)) error {
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var layer crdv1alpha1.SharedLayer

		err := s.c.Get(ctx, ctrlclient.ObjectKey{Name: name}, &layer)
		if err != nil {
			return err //nolint:wrapcheck // wrapped below
		}

		mutate(&layer.Status)

		return s.c.Status().Update(ctx, &layer)
	})
	if err != nil {
		return sharedErr(err, "shared layer", name)
	}

	return nil
}

func (s *sharedLayers) Delete(ctx context.Context, name string) error {
	layer := &crdv1alpha1.SharedLayer{}
	layer.Name = name

	err := s.c.Delete(ctx, layer)
	if err != nil {
		return sharedErr(err, "shared layer", name)
	}

	return nil
}

func (s *snapshotLayers) List(ctx context.Context) ([]store.SnapshotLayerRef, error) {
	return s.list(ctx, s.c)
}

func (s *snapshotLayers) ListDirect(ctx context.Context) ([]store.SnapshotLayerRef, error) {
	return s.list(ctx, direct(s.c, s.apiReader))
}

func (s *snapshotLayers) Unresolved(ctx context.Context) ([]store.SnapshotLayerRef, error) {
	return s.unresolved(ctx, s.c)
}

func (s *snapshotLayers) UnresolvedDirect(ctx context.Context) ([]store.SnapshotLayerRef, error) {
	return s.unresolved(ctx, direct(s.c, s.apiReader))
}

func (s *snapshotLayers) Set(
	ctx context.Context, definition, snapshot string, layers []crdv1alpha1.SnapshotSharedLayer,
) error {
	name := snapshotCRDName(definition, snapshot)

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var snap crdv1alpha1.Snapshot

		err := direct(s.c, s.apiReader).Get(ctx, ctrlclient.ObjectKey{Name: name}, &snap)
		if err != nil {
			return err //nolint:wrapcheck // wrapped below
		}

		snap.Spec.SharedLayers = layers

		return s.c.Update(ctx, &snap)
	})
	if err != nil {
		return sharedErr(err, "snapshot", name)
	}

	return nil
}

// unresolved lists the snapshots taken that name no layer, by definition
// and snapshot, with an empty Layer.
func (s *snapshotLayers) unresolved(ctx context.Context, reader ctrlclient.Reader) ([]store.SnapshotLayerRef, error) {
	var list crdv1alpha1.SnapshotList

	err := reader.List(ctx, &list)
	if err != nil {
		return nil, errors.Wrap(err, "list snapshots")
	}

	var out []store.SnapshotLayerRef

	for i := range list.Items {
		snap := &list.Items[i]
		if len(snap.Spec.SharedLayers) > 0 || !slices.Contains(snap.Status.Flags, crdv1alpha1.SnapshotStatusFlagSuccessful) {
			continue
		}

		out = append(out, store.SnapshotLayerRef{Definition: snap.Spec.ResourceDefinitionName, Snapshot: snap.Spec.SnapshotName})
	}

	return out, nil
}

func (s *sharedLayers) get(ctx context.Context, reader ctrlclient.Reader, name string) (crdv1alpha1.SharedLayer, error) {
	var layer crdv1alpha1.SharedLayer

	err := reader.Get(ctx, ctrlclient.ObjectKey{Name: name}, &layer)
	if err != nil {
		return layer, sharedErr(err, "shared layer", name)
	}

	return layer, nil
}

func (s *sharedLayers) list(ctx context.Context, reader ctrlclient.Reader) ([]crdv1alpha1.SharedLayer, error) {
	var list crdv1alpha1.SharedLayerList

	err := reader.List(ctx, &list)
	if err != nil {
		return nil, errors.Wrap(err, "list shared layers")
	}

	return list.Items, nil
}

func (s *snapshotLayers) list(ctx context.Context, reader ctrlclient.Reader) ([]store.SnapshotLayerRef, error) {
	var list crdv1alpha1.SnapshotList

	err := reader.List(ctx, &list)
	if err != nil {
		return nil, errors.Wrap(err, "list snapshots")
	}

	var out []store.SnapshotLayerRef

	for i := range list.Items {
		snap := &list.Items[i]
		for _, l := range snap.Spec.SharedLayers {
			out = append(out, store.SnapshotLayerRef{
				Definition: snap.Spec.ResourceDefinitionName, Snapshot: snap.Spec.SnapshotName,
				VolumeNumber: l.VolumeNumber, Layer: l.Layer,
			})
		}
	}

	return out, nil
}
