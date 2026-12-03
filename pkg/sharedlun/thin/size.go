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

package thin

// The qcow2 layout every blockstor image is created with
// (pkg/qsd/server.QemuImg): 64 KiB clusters, 16-bit refcounts.
const (
	ClusterSize   = int64(64) << 10
	refcountBits  = 16
	entryBytes    = 8
	bitsPerByte   = 8
	defaultExtent = int64(4) << 20
	// minHeadroom and headroomPercent bound the room left for clusters
	// a killed daemon leaks (docs/shared-lun-qcow2.md 4.3).
	minHeadroom     = int64(256) << 20
	headroomPercent = 100
)

// Measure is the size of an image of virtualBytes with every cluster
// allocated, as qemu-img measure reports it for the layout above. It is
// computed here rather than by running qemu-img because the controller,
// which needs it, has no QEMU; the count is QEMU's: header, L1 and L2
// tables, data, and the refcount blocks and table that cover all of
// them including themselves.
func Measure(virtualBytes int64) int64 {
	dataClusters := ceilDiv(virtualBytes, ClusterSize)
	l2Clusters := ceilDiv(dataClusters*entryBytes, ClusterSize)
	l1Clusters := ceilDiv(l2Clusters*entryBytes, ClusterSize)

	const header = 1

	meta := header + l1Clusters + l2Clusters
	perRefblock := ClusterSize * bitsPerByte / refcountBits

	var refblocks, reftable int64

	// The refcount structures count themselves: iterate to the fixed
	// point, which takes two or three rounds.
	for {
		total := dataClusters + meta + refblocks + reftable
		nextBlocks := ceilDiv(total, perRefblock)
		nextTable := ceilDiv(nextBlocks*entryBytes, ClusterSize)

		if nextBlocks == refblocks && nextTable == reftable {
			break
		}

		refblocks, reftable = nextBlocks, nextTable
	}

	return (dataClusters + meta + refblocks + reftable) * ClusterSize
}

// Cap is maxPhysicalSizeKib in bytes (Q3): the fully allocated image
// plus headroom for leaked clusters, max(1 % of the virtual size,
// 256 MiB), rounded up to an extent. The LV never needs to be larger.
func Cap(virtualBytes, extentBytes int64) int64 {
	if extentBytes <= 0 {
		extentBytes = defaultExtent
	}

	headroom := max(virtualBytes/headroomPercent, minHeadroom)

	return ceilDiv(Measure(virtualBytes)+headroom, extentBytes) * extentBytes
}

func ceilDiv(a, b int64) int64 { return (a + b - 1) / b }
