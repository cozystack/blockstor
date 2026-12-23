// SPDX-License-Identifier: Apache-2.0

package rest

import (
	"context"
	"fmt"
	"net/http"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
)

// rejectVDGrowCapacity checks the pools before the definition is changed or
// any replica is marked for resize. CSI uses this path for snapshot restores
// whose requested size exceeds the snapshot size.
func (s *Server) rejectVDGrowCapacity(
	ctx context.Context, w http.ResponseWriter, rd string, vd *apiv1.VolumeDefinition, targetKib *int64,
) bool {
	if targetKib == nil || *targetKib <= vd.SizeKib {
		return false
	}

	replicas, err := s.Store.Resources().ListByDefinition(ctx, rd)
	if err != nil {
		writeStoreError(w, err)

		return true
	}

	ctrlProps := s.readCtrlPropsOrEmpty(ctx)

	for i := range replicas {
		replica := &replicas[i]
		if isDisklessReplica(replica) {
			continue
		}

		poolName, existingKib := s.vdGrowReplicaPool(ctx, rd, vd, replica)
		if poolName == "" {
			continue
		}

		// A transient pool read error must not block a CSI expansion.
		pool, err := s.Store.StoragePools().Get(ctx, replica.NodeName, poolName)
		if err != nil || pool.PoolMissing || pool.ProviderKind == apiv1.StoragePoolKindDiskless ||
			(pool.TotalCapacity <= 0 && pool.FreeCapacity <= 0) {
			continue
		}

		capKib := poolMaxVolumeWithExistingKib(&pool, ctrlProps, existingKib)
		if *targetKib > capKib {
			writeVDGrowCapacityConflict(w, &pool, vd.VolumeNumber, *targetKib, capKib)

			return true
		}
	}

	return false
}

// Use the observed pool for an existing volume and the configured pool
// before the satellite first reports it. Only credit space observed for the
// target volume, since another resize may still be pending on this replica.
func (s *Server) vdGrowReplicaPool(
	ctx context.Context, rd string, vd *apiv1.VolumeDefinition, replica *apiv1.Resource,
) (string, int64) {
	var existingKib int64

	for i := range replica.Volumes {
		vol := &replica.Volumes[i]
		if vol.VolumeNumber != vd.VolumeNumber {
			continue
		}

		existingKib = min(vd.SizeKib, max(vol.AppliedSizeKib, vol.UsableKib, 0))
		if vol.StoragePool != "" {
			return vol.StoragePool, existingKib
		}

		break
	}

	if poolName := vd.Props[storPoolPropKey]; poolName != "" {
		return poolName, existingKib
	}

	return s.resolveGatePoolName(ctx, rd, replica), existingKib
}

func writeVDGrowCapacityConflict(w http.ResponseWriter, pool *apiv1.StoragePool, vn int32, targetKib, capKib int64) {
	writeError(w, http.StatusConflict, fmt.Sprintf(
		"over-subscription gate: volume %d requested size %d KiB exceeds MaxVolumeSize %d KiB on storage pool %q on node %q "+
			"(for thin pools, adjust MaxFreeCapacityOversubscriptionRatio / MaxTotalCapacityOversubscriptionRatio / MaxOversubscriptionRatio on the storage pool or controller)",
		vn, targetKib, capKib, pool.StoragePoolName, pool.NodeName,
	))
}
