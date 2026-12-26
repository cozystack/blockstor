// SPDX-License-Identifier: Apache-2.0

package csi

import (
	"context"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"sigs.k8s.io/controller-runtime/pkg/client"

	blockstor "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/storage"
	"github.com/cozystack/blockstor/pkg/storage/lvm"
)

// Node publishes block devices materialized by the local blockstor satellite.
type Node struct {
	csipb.UnimplementedNodeServer

	client   client.Reader
	nodeName string
	mounts   *blockMounts
}

// NewNode configures a node service for the kubelet on nodeName.
func NewNode(reader client.Reader, nodeName, kubeletRoot, stateDir string) (*Node, error) {
	mounts, err := newBlockMounts(kubeletRoot, stateDir)
	if err != nil {
		return nil, err
	}

	return &Node{client: reader, nodeName: nodeName, mounts: mounts}, nil
}

// NodeGetInfo returns the topology segment registered with kubelet.
func (s *Node) NodeGetInfo(context.Context, *csipb.NodeGetInfoRequest) (*csipb.NodeGetInfoResponse, error) {
	return &csipb.NodeGetInfoResponse{NodeId: s.nodeName, AccessibleTopology: topology(s.nodeName)}, nil
}

// NodeGetCapabilities uses the direct NodePublishVolume path.
func (*Node) NodeGetCapabilities(
	context.Context, *csipb.NodeGetCapabilitiesRequest,
) (*csipb.NodeGetCapabilitiesResponse, error) {
	return &csipb.NodeGetCapabilitiesResponse{}, nil
}

// NodePublishVolume bind-mounts the local block device at kubelet's target.
func (s *Node) NodePublishVolume(ctx context.Context, req *csipb.NodePublishVolumeRequest) (*csipb.NodePublishVolumeResponse, error) {
	if !supportedCapabilities([]*csipb.VolumeCapability{req.GetVolumeCapability()}) {
		return nil, rpcError(codes.InvalidArgument, "expected a raw-block SINGLE_NODE_WRITER capability")
	}

	// A read-only filesystem mount does not protect a block device from
	// writes. Reject the request before touching the target or device.
	if req.GetReadonly() {
		return nil, rpcError(codes.InvalidArgument, "read-only raw block publication is unsupported")
	}

	target, err := s.mounts.target(req.GetTargetPath())
	if err != nil {
		return nil, err
	}

	definition, err := getVolume(ctx, s.client, req.GetVolumeId())
	if err != nil {
		return nil, err
	}

	source, err := s.blockPath(ctx, definition)
	if err != nil {
		return nil, err
	}

	err = s.mounts.publish(req.GetVolumeId(), source, target)
	if err != nil {
		return nil, err
	}

	return &csipb.NodePublishVolumeResponse{}, nil
}

// NodeUnpublishVolume unmounts only a device this driver published.
func (s *Node) NodeUnpublishVolume(
	_ context.Context, req *csipb.NodeUnpublishVolumeRequest,
) (*csipb.NodeUnpublishVolumeResponse, error) {
	_, _, err := volumeKey(req.GetVolumeId())
	if err != nil {
		return nil, err
	}

	target, err := s.mounts.target(req.GetTargetPath())
	if err != nil {
		return nil, err
	}

	err = s.mounts.unpublish(req.GetVolumeId(), target)
	if err != nil {
		return nil, err
	}

	return &csipb.NodeUnpublishVolumeResponse{}, nil
}

func (s *Node) blockPath(ctx context.Context, definition *blockstor.ResourceDefinition) (string, error) {
	location := placementOf(definition)
	if location.node != s.nodeName {
		return "", rpcError(codes.FailedPrecondition, "the volume belongs to a different node")
	}

	err := checkNode(ctx, s.client, s.nodeName)
	if err != nil {
		return "", err
	}

	var replica blockstor.Resource

	err = s.client.Get(ctx, replicaKey(definition), &replica)
	if err != nil {
		return "", apiStatus("read local replica", err)
	}

	if !ownsReplica(definition, &replica) || !replica.DeletionTimestamp.IsZero() {
		return "", rpcError(codes.FailedPrecondition, "the local replica is incompatible or being deleted")
	}

	reported := observedBlockPath(&replica, definition.Spec.VolumeDefinitions[0].SizeKib)
	// STORAGE-only volumes have no DRBD observer. The node plugin
	// verifies the actual block device at the expected LVM path.
	if reported == "" {
		return "", rpcError(codes.Unavailable, "waiting for the block device status")
	}

	pool, err := localPool(ctx, s.client, location)
	if err != nil {
		return "", err
	}

	if reported != lvm.VolumeDevicePath(pool.volumeGroup, storage.Volume{ResourceName: definition.Name}) {
		return "", rpcError(codes.FailedPrecondition, "the satellite did not report the expected LVM device")
	}

	return reported, nil
}
