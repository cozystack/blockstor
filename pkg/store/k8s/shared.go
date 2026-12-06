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

	"github.com/cockroachdb/errors"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/util/retry"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/store"
)

var _ store.SharedStore = (*Store)(nil)

// SharedSpaces implements store.SharedStore.
func (s *Store) SharedSpaces() store.SharedSpaceStore {
	return &sharedSpaces{c: s.c, apiReader: s.apiReader}
}

// SharedVolumes implements store.SharedStore.
func (s *Store) SharedVolumes() store.SharedVolumeStore {
	return &sharedVolumes{c: s.c, apiReader: s.apiReader}
}

type sharedSpaces struct {
	c ctrlclient.Client
	// apiReader is the manager's direct reader, when the store has one;
	// only GetDirect uses it.
	apiReader ctrlclient.Reader
}

// GetDirect implements store.SharedSpaceStore.
func (s *sharedSpaces) GetDirect(ctx context.Context, spaceID string) (crdv1alpha1.SharedSpace, error) {
	var reader ctrlclient.Reader = s.c
	if s.apiReader != nil {
		reader = s.apiReader
	}

	var space crdv1alpha1.SharedSpace

	err := reader.Get(ctx, ctrlclient.ObjectKey{Name: spaceID}, &space)
	if err != nil {
		return space, sharedErr(err, "shared space", spaceID)
	}

	return space, nil
}

func (s *sharedSpaces) Get(ctx context.Context, id string) (crdv1alpha1.SharedSpace, error) {
	var space crdv1alpha1.SharedSpace

	err := s.c.Get(ctx, ctrlclient.ObjectKey{Name: id}, &space)
	if err != nil {
		return space, sharedErr(err, "shared space", id)
	}

	return space, nil
}

func (s *sharedSpaces) List(ctx context.Context) ([]crdv1alpha1.SharedSpace, error) {
	var list crdv1alpha1.SharedSpaceList

	err := s.c.List(ctx, &list)
	if err != nil {
		return nil, errors.Wrap(err, "list shared spaces")
	}

	return list.Items, nil
}

func (s *sharedSpaces) Create(ctx context.Context, space *crdv1alpha1.SharedSpace) error {
	status := space.Status
	obj := space.DeepCopy()

	err := s.c.Create(ctx, obj)
	if err != nil {
		return sharedErr(err, "shared space", space.Name)
	}

	if status.VGUUID == "" && len(status.PVUUIDs) == 0 {
		return nil
	}

	obj.Status = status

	return errors.Wrapf(s.c.Status().Update(ctx, obj), "write the status of shared space %q", space.Name)
}

func (s *sharedSpaces) PatchStatus(ctx context.Context, spaceID string, mutate func(*crdv1alpha1.SharedSpaceStatus)) error {
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var space crdv1alpha1.SharedSpace

		err := s.c.Get(ctx, ctrlclient.ObjectKey{Name: spaceID}, &space)
		if err != nil {
			return err //nolint:wrapcheck // wrapped below
		}

		mutate(&space.Status)

		return s.c.Status().Update(ctx, &space)
	})
	if err != nil {
		return sharedErr(err, "shared space", spaceID)
	}

	return nil
}

type sharedVolumes struct {
	c ctrlclient.Client
	// apiReader is the manager's direct reader, when the store has one;
	// only ListDirect and GetDirect use it.
	apiReader ctrlclient.Reader
}

// ListDirect implements store.SharedVolumeStore.
func (s *sharedVolumes) ListDirect(ctx context.Context) ([]crdv1alpha1.SharedVolume, error) {
	var list crdv1alpha1.SharedVolumeList

	err := direct(s.c, s.apiReader).List(ctx, &list)
	if err != nil {
		return nil, errors.Wrap(err, "list shared volumes")
	}

	return list.Items, nil
}

// GetDirect implements store.SharedVolumeStore.
func (s *sharedVolumes) GetDirect(ctx context.Context, name string) (crdv1alpha1.SharedVolume, error) {
	var vol crdv1alpha1.SharedVolume

	err := direct(s.c, s.apiReader).Get(ctx, ctrlclient.ObjectKey{Name: name}, &vol)
	if err != nil {
		return vol, sharedErr(err, "shared volume", name)
	}

	return vol, nil
}

// UpdateChain implements store.SharedVolumeStore.
func (s *sharedVolumes) UpdateChain(ctx context.Context, name string, decide store.ChainDecision) (crdv1alpha1.SharedVolume, error) {
	var out crdv1alpha1.SharedVolume

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var vol crdv1alpha1.SharedVolume

		err := s.c.Get(ctx, ctrlclient.ObjectKey{Name: name}, &vol)
		if err != nil {
			return err //nolint:wrapcheck // wrapped below
		}

		out = vol

		next, changed, err := decide(vol.DeepCopy())
		if err != nil {
			return &decided{err: err}
		}

		if !changed {
			return nil
		}

		written, err := store.CheckChainWrite(&vol, &next)
		if err != nil {
			return &decided{err: err}
		}

		err = s.c.Update(ctx, &written)
		if err == nil {
			out = written
		}

		return err //nolint:wrapcheck // wrapped below
	})

	var stop *decided
	if errors.As(err, &stop) {
		return out, stop.err
	}

	if err != nil {
		return out, sharedErr(err, "shared volume", name)
	}

	return out, nil
}

func (s *sharedVolumes) Get(ctx context.Context, name string) (crdv1alpha1.SharedVolume, error) {
	var vol crdv1alpha1.SharedVolume

	err := s.c.Get(ctx, ctrlclient.ObjectKey{Name: name}, &vol)
	if err != nil {
		return vol, sharedErr(err, "shared volume", name)
	}

	return vol, nil
}

func (s *sharedVolumes) List(ctx context.Context) ([]crdv1alpha1.SharedVolume, error) {
	var list crdv1alpha1.SharedVolumeList

	err := s.c.List(ctx, &list)
	if err != nil {
		return nil, errors.Wrap(err, "list shared volumes")
	}

	return list.Items, nil
}

func (s *sharedVolumes) Create(ctx context.Context, vol *crdv1alpha1.SharedVolume) error {
	err := s.c.Create(ctx, vol.DeepCopy())
	if err != nil {
		return sharedErr(err, "shared volume", vol.Name)
	}

	return nil
}

func (s *sharedVolumes) Delete(ctx context.Context, name string) error {
	vol := &crdv1alpha1.SharedVolume{}
	vol.Name = name

	err := s.c.Delete(ctx, vol)
	if err != nil {
		return sharedErr(err, "shared volume", name)
	}

	return nil
}

// DeleteUnchanged deletes the volume under the UID and the resource
// version of seen: a write since refuses the delete.
func (s *sharedVolumes) DeleteUnchanged(ctx context.Context, seen *crdv1alpha1.SharedVolume) error {
	vol := &crdv1alpha1.SharedVolume{}
	vol.Name = seen.Name
	uid, resourceVersion := seen.UID, seen.ResourceVersion

	err := s.c.Delete(ctx, vol, ctrlclient.Preconditions{UID: &uid, ResourceVersion: &resourceVersion})
	if apierrors.IsConflict(err) {
		return errors.Wrapf(store.ErrChanged, "shared volume %q", seen.Name)
	}

	if err != nil {
		return sharedErr(err, "shared volume", seen.Name)
	}

	return nil
}

func (s *sharedVolumes) PatchStatus(ctx context.Context, name string, mutate func(*crdv1alpha1.SharedVolumeStatus)) error {
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var vol crdv1alpha1.SharedVolume

		err := s.c.Get(ctx, ctrlclient.ObjectKey{Name: name}, &vol)
		if err != nil {
			return err //nolint:wrapcheck // wrapped below
		}

		mutate(&vol.Status)

		return s.c.Status().Update(ctx, &vol)
	})
	if err != nil {
		return sharedErr(err, "shared volume", name)
	}

	return nil
}

func (s *sharedVolumes) UpdateAttach(ctx context.Context, name string, decide store.AttachDecision) (crdv1alpha1.SharedVolume, error) {
	var out crdv1alpha1.SharedVolume

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var vol crdv1alpha1.SharedVolume

		err := s.c.Get(ctx, ctrlclient.ObjectKey{Name: name}, &vol)
		if err != nil {
			return err //nolint:wrapcheck // wrapped below
		}

		out = vol

		next, changed, err := decide(vol.DeepCopy())
		if err != nil {
			return &decided{err: err}
		}

		if !changed {
			return nil
		}

		vol, err = store.ApplyAttach(&vol, &next)
		if err != nil {
			return &decided{err: err}
		}

		err = s.c.Update(ctx, &vol)
		if err == nil {
			out = vol
		}

		return err //nolint:wrapcheck // wrapped below
	})

	var stop *decided
	if errors.As(err, &stop) {
		return out, stop.err
	}

	if err != nil {
		return out, sharedErr(err, "shared volume", name)
	}

	return out, nil
}

// decided carries an error of the decision, or of the rules, out of the
// conflict retry, which retries only conflicts and returns it as is.
type decided struct{ err error }

func (d *decided) Error() string { return d.err.Error() }

func (d *decided) Unwrap() error { return d.err }

func sharedErr(err error, kind, name string) error {
	switch {
	case apierrors.IsNotFound(err):
		return errors.Wrapf(store.ErrNotFound, "%s %q", kind, name)
	case apierrors.IsAlreadyExists(err):
		return errors.Wrapf(store.ErrAlreadyExists, "%s %q", kind, name)
	default:
		return errors.Wrapf(err, "%s %q", kind, name)
	}
}
