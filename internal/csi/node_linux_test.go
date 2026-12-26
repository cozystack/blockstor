// SPDX-License-Identifier: Apache-2.0

package csi

import (
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNodeRejectsReadOnlyBlockBeforePublishing(t *testing.T) {
	t.Parallel()

	// No Kubernetes client or mount state is needed to reject the request.
	var node Node

	reply, err := node.NodePublishVolume(t.Context(), &csipb.NodePublishVolumeRequest{
		Readonly: true,
		VolumeCapability: &csipb.VolumeCapability{
			AccessType: &csipb.VolumeCapability_Block{Block: &csipb.VolumeCapability_BlockVolume{}},
			AccessMode: &csipb.VolumeCapability_AccessMode{
				Mode: csipb.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
		},
	})
	if reply != nil || status.Code(err) != codes.InvalidArgument {
		t.Fatalf("read-only raw block publish returned %v, %v", reply, err)
	}
}
