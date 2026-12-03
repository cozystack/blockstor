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

package satellite

import (
	"context"
	"strconv"
	"sync"

	"github.com/cockroachdb/errors"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/cozystack/blockstor/pkg/clonetransform"
	"github.com/cozystack/blockstor/pkg/luksabove"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/storage"
)

// cloneTransformState is the node's share of clone transforms: the keys
// delivered to it, and the slots copies take.
type cloneTransformState struct {
	once  sync.Once
	vault *clonetransform.Vault
	slots chan struct{}
}

func (r *Reconciler) cloneTransform() *cloneTransformState {
	r.transform.once.Do(func() {
		r.transform.vault = clonetransform.NewVault(r.cfg.CloneTransformMaxKeyAge)
		r.transform.slots = make(chan struct{}, max(r.cfg.CloneTransformConcurrency, 1))
	})

	return &r.transform
}

// CloneTransformVault is where this node keeps the clone transform keys
// delivered to it, in memory.
func (r *Reconciler) CloneTransformVault() *clonetransform.Vault {
	return r.cloneTransform().vault
}

// TryCloneTransformSlot takes one of the node's copy slots, and reports
// whether one was free; release gives it back.
func (r *Reconciler) TryCloneTransformSlot() (func(), bool) {
	slots := r.cloneTransform().slots

	select {
	case slots <- struct{}{}:
		return func() { <-slots }, true
	default:
		return nil, false
	}
}

// CloneTransformVolume is one volume of a transform clone, as the copying
// node sees it.
type CloneTransformVolume struct {
	Number int32

	// Pool is the storage pool both the source snapshot and the target
	// replica are in on this node.
	Pool string

	// SourceSizeKib and TargetSizeKib are the DRBD device sizes of the
	// source and target volume definitions.
	SourceSizeKib int64
	TargetSizeKib int64

	// TargetDevice is the target replica's DRBD device on this node.
	TargetDevice string
}

// CloneTransformJob is a copy of a source snapshot into a target
// definition that changes its encryption on the way
// (docs/clone-transform.md). It runs on the node the Spec names, once the
// target's replica there is up to date.
type CloneTransformJob struct {
	Spec   clonetransform.Spec
	Target string
	Volume []CloneTransformVolume
	Keys   clonetransform.Keys
}

// RunCloneTransform copies every volume of job. For each it restores the
// source snapshot into a scratch volume beside it, opens the source's LUKS2
// header above DRBD on it read-only when the source has one, writes a fresh
// LUKS2 header on the target's DRBD device when the target is to have one,
// and copies the payload mapper to mapper (or raw where a side is plain)
// through the target's DRBD device as Primary, so its peers receive it as
// ordinary writes. Mappers, the role and the scratch volume are released
// whatever happens. The keys are the caller's to clear.
//
// A copy that fails part-way leaves the target half written; it is run
// again from the start, which formats the target's header again.
func (r *Reconciler) RunCloneTransform(ctx context.Context, job *CloneTransformJob) error {
	if r.cfg.Exec == nil {
		return errors.New("clone transform needs an executor")
	}

	luks := &luksabove.Cryptsetup{Exec: r.cfg.Exec}

	err := r.cfg.Adm.Primary(ctx, job.Target)
	if err != nil {
		return errors.Wrapf(err, "make %s primary for the copy", job.Target)
	}

	defer func() {
		secondaryErr := r.cfg.Adm.Secondary(context.WithoutCancel(ctx), job.Target)
		if secondaryErr != nil {
			log.FromContext(ctx).Error(secondaryErr, "clone transform: demote the target", "resource", job.Target)
		}
	}()

	for i := range job.Volume {
		err = r.transformVolume(ctx, luks, job, &job.Volume[i])
		if err != nil {
			return errors.Wrapf(err, "volume %d", job.Volume[i].Number)
		}
	}

	return nil
}

// cloneTransformScratch names the scratch volume the source snapshot is
// restored into, on the storage pool beside the target.
func cloneTransformScratch(job *CloneTransformJob) string {
	return "bsxf-" + naming.Key(job.Spec.Job)
}

func (r *Reconciler) transformVolume(
	ctx context.Context, luks *luksabove.Cryptsetup, job *CloneTransformJob, vol *CloneTransformVolume,
) error {
	src, release, err := r.transformSource(ctx, luks, job, vol)
	defer release()

	if err != nil {
		return err
	}

	srcBytes := vol.SourceSizeKib * bytesPerKib
	dstBytes := vol.TargetSizeKib * bytesPerKib

	if job.Spec.SourceLUKS {
		srcBytes -= clonetransform.HeaderBytes
	}

	dst := vol.TargetDevice
	mapperPrefix := cloneTransformScratch(job) + "-" + strconv.Itoa(int(vol.Number))

	if job.Spec.TargetLUKS {
		err = luks.Format(ctx, vol.TargetDevice, job.Keys.Target, luksabove.FormatParams{
			PBKDFMemoryKiB: job.Spec.PBKDFMemoryKiB, IterTimeMs: job.Spec.PBKDFIterTimeMs,
		})
		if err != nil {
			return errors.Wrap(err, "format the target")
		}

		dst, err = luks.Open(ctx, vol.TargetDevice, mapperPrefix+"-dst", job.Keys.Target, false)
		if err != nil {
			return errors.Wrap(err, "open the target")
		}

		defer closeMapper(ctx, luks, mapperPrefix+"-dst")

		dstBytes -= clonetransform.HeaderBytes
	}

	if srcBytes <= 0 || srcBytes > dstBytes {
		return errors.Errorf("the source holds %d bytes and the target takes %d", srcBytes, dstBytes)
	}

	err = luks.Copy(ctx, src, dst, srcBytes)
	if err != nil {
		return err //nolint:wrapcheck // names the devices
	}

	log.FromContext(ctx).Info("clone transform: volume copied",
		"resource", job.Target, "volume", vol.Number, "bytes", srcBytes)

	return nil
}

// transformSource restores the source snapshot into the scratch volume and
// returns the device its payload is read from: the scratch volume, or the
// read-only mapper over it. release undoes what was set up, in reverse.
func (r *Reconciler) transformSource(
	ctx context.Context, luks *luksabove.Cryptsetup, job *CloneTransformJob, vol *CloneTransformVolume,
) (string, func(), error) {
	var undo []func()

	release := func() {
		for i := len(undo) - 1; i >= 0; i-- {
			undo[i]()
		}
	}

	provider, ok := r.provider(vol.Pool)
	if !ok {
		return "", release, errors.Errorf("unknown storage pool %q", vol.Pool)
	}

	srcRD, snapName, _ := job.Spec.SnapshotParts()
	scratch := storage.Volume{ResourceName: cloneTransformScratch(job), VolumeNumber: vol.Number, SizeKib: vol.SourceSizeKib}

	err := provider.RestoreVolumeFromSnapshot(ctx, scratch, storage.Snapshot{
		ResourceName: naming.Key(srcRD), SnapshotName: snapName, PoolName: vol.Pool,
	})
	if err != nil {
		return "", release, errors.Wrapf(err, "restore %s into a scratch volume", job.Spec.Snapshot)
	}

	undo = append(undo, func() {
		deleteErr := provider.DeleteVolume(context.WithoutCancel(ctx), scratch)
		if deleteErr != nil {
			log.FromContext(ctx).Error(deleteErr, "clone transform: delete the scratch volume", "volume", scratch.ResourceName)
		}
	})

	status, err := provider.VolumeStatus(ctx, scratch)
	if err != nil {
		return "", release, errors.Wrap(err, "scratch volume status")
	}

	err = r.waitForBlockDevice(ctx, status.DevicePath)
	if err != nil {
		return "", release, errors.Wrap(err, "scratch volume device")
	}

	if !job.Spec.SourceLUKS {
		return status.DevicePath, release, nil
	}

	name := cloneTransformScratch(job) + "-" + strconv.Itoa(int(vol.Number)) + "-src"

	mapper, err := luks.Open(ctx, status.DevicePath, name, job.Keys.Source, true)
	if err != nil {
		return "", release, errors.Wrap(err, "open the source")
	}

	undo = append(undo, func() { closeMapper(ctx, luks, name) })

	return mapper, release, nil
}

func closeMapper(ctx context.Context, luks *luksabove.Cryptsetup, name string) {
	err := luks.Close(context.WithoutCancel(ctx), name)
	if err != nil {
		log.FromContext(ctx).Error(err, "clone transform: close a mapper", "mapper", name)
	}
}
