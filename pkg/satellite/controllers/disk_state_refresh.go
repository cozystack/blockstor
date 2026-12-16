// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"context"

	"sigs.k8s.io/controller-runtime/pkg/log"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/drbd"
)

// refreshMissingDiskStates fills a gap in the events2 device view on a
// periodic resync. The desired-volume annotation bounds the work to an
// already-applied volume, and reported disk states remain authoritative.
func (o *ObserverRunnable) refreshMissingDiskStates(ctx context.Context, name string, replica *blockstoriov1alpha1.Resource) {
	if !replica.DeletionTimestamp.IsZero() {
		return
	}

	nums := parseVolumeNumbers(replica.Annotations[blockstoriov1alpha1.ResourceAnnotationVolumeNumbers])

	o.volMu.Lock()
	version := o.volumePruneVersion
	cache := o.volCache[name]
	missing := map[int32]struct{}{}

	for _, n := range nums {
		state := cache[n]
		if state.DiskState == "" || state.diskStateNeedsRefresh {
			missing[n] = struct{}{}
		}
	}

	o.volMu.Unlock()

	if len(missing) == 0 || o.Exec == nil {
		return
	}

	resources, err := drbd.NewAdm(o.Exec).KernelResourceStatus(ctx, name)
	if err != nil {
		log.FromContext(ctx).V(1).Info("cannot refresh missing disk states", "resource", name, "error", err.Error())

		return
	}

	for _, resource := range resources {
		if resource.Name == name {
			o.mergeSampledDiskStates(name, resource.Devices, missing, version)
		}
	}
}

func (o *ObserverRunnable) mergeSampledDiskStates(
	name string, devices []drbd.KernelDevice, missing map[int32]struct{}, version uint64,
) {
	o.volMu.Lock()
	defer o.volMu.Unlock()

	if version != o.volumePruneVersion || o.volCache[name] == nil {
		return
	}

	cache := o.volCache[name]

	for _, device := range devices {
		if _, needed := missing[device.Volume]; !needed || device.DiskState == "" {
			continue
		}

		// A device event may have arrived after we selected this volume.
		current := cache[device.Volume]
		if current.DiskState != "" && !current.diskStateNeedsRefresh {
			continue
		}

		state := drbd.DiskState(device.DiskState)
		mergeVolumeInto(cache, &volumeObservation{
			VolumeNumber: device.Volume,
			DiskState:    device.DiskState,
			diskStateNeedsRefresh: state.IsTransient() ||
				state == drbd.DiskStateInconsistent || state == drbd.DiskStateConsistent,
		})
	}
}
