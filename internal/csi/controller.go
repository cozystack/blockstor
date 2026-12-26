// SPDX-License-Identifier: Apache-2.0

package csi

import (
	"context"
	"errors"
	"path/filepath"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"

	blockstor "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/storage/lvm"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

const (
	pollInterval = time.Second
	waitBudget   = 20 * time.Second
	thinProvider = "LVM_THIN"
)

// Controller provisions a single STORAGE replica through the Kubernetes API.
type Controller struct {
	csipb.UnimplementedControllerServer

	Client client.Client
}

// ControllerGetCapabilities advertises dynamic provisioning and deletion.
func (*Controller) ControllerGetCapabilities(
	context.Context, *csipb.ControllerGetCapabilitiesRequest,
) (*csipb.ControllerGetCapabilitiesResponse, error) {
	return &csipb.ControllerGetCapabilitiesResponse{Capabilities: []*csipb.ControllerServiceCapability{
		{Type: &csipb.ControllerServiceCapability_Rpc{Rpc: &csipb.ControllerServiceCapability_RPC{
			Type: csipb.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		}}},
	}}, nil
}

// CreateVolume reserves the request name and waits for its single replica.
func (s *Controller) CreateVolume(ctx context.Context, req *csipb.CreateVolumeRequest) (*csipb.CreateVolumeResponse, error) {
	request, err := parseRequest(req)
	if err != nil {
		return nil, err
	}

	definition, err := s.reserveDefinition(ctx, request)
	if err != nil {
		return nil, err
	}

	replica, err := s.ensureReplica(ctx, definition)
	if err != nil {
		return nil, err
	}

	sizeKib := definition.Spec.VolumeDefinitions[0].SizeKib

	err = s.waitForReplica(ctx, replica, sizeKib)
	if err != nil {
		return nil, err
	}

	err = s.recordProvisioned(ctx, definition)
	if err != nil {
		return nil, err
	}

	return &csipb.CreateVolumeResponse{Volume: &csipb.Volume{
		VolumeId: volumeID(definition), CapacityBytes: sizeKib * kib,
		AccessibleTopology: []*csipb.Topology{topology(request.node)},
	}}, nil
}

// DeleteVolume waits for foreground deletion of the owned replica and definition.
func (s *Controller) DeleteVolume(ctx context.Context, req *csipb.DeleteVolumeRequest) (*csipb.DeleteVolumeResponse, error) {
	name, uid, err := volumeKey(req.GetVolumeId())
	if err != nil {
		return nil, err
	}

	var definition blockstor.ResourceDefinition

	err = s.Client.Get(ctx, client.ObjectKey{Name: name}, &definition)
	if apierrors.IsNotFound(err) || (err == nil && definition.UID != uid) {
		return &csipb.DeleteVolumeResponse{}, nil
	}

	if err != nil {
		return nil, apiStatus("read volume for deletion", err)
	}

	if !ownedDefinition(&definition) {
		return nil, rpcError(codes.FailedPrecondition, "the resource definition is not owned by this CSI driver")
	}

	if definition.DeletionTimestamp.IsZero() {
		err = s.requestDeletion(ctx, &definition)
		if err != nil {
			return nil, err
		}
	}

	err = wait.PollUntilContextTimeout(ctx, pollInterval, waitBudget, true, func(ctx context.Context) (bool, error) {
		var current blockstor.ResourceDefinition

		err := s.Client.Get(ctx, client.ObjectKey{Name: name}, &current)
		if apierrors.IsNotFound(err) || (err == nil && current.UID != uid) {
			return true, nil
		}

		if err != nil {
			return false, apiStatus("check that the volume was removed", err)
		}

		return false, nil
	})
	if wait.Interrupted(err) {
		return nil, rpcError(codes.Aborted, "waiting for blockstor to remove the volume")
	}

	return &csipb.DeleteVolumeResponse{}, err //nolint:wrapcheck // preserve the CSI status from the poll callback
}

// ValidateVolumeCapabilities confirms the request against an existing local volume.
func (s *Controller) ValidateVolumeCapabilities(
	ctx context.Context, req *csipb.ValidateVolumeCapabilitiesRequest,
) (*csipb.ValidateVolumeCapabilitiesResponse, error) {
	definition, err := getVolume(ctx, s.Client, req.GetVolumeId())
	if err != nil {
		return nil, err
	}

	if len(req.GetVolumeCapabilities()) == 0 {
		return nil, rpcError(codes.InvalidArgument, "volume capabilities are required")
	}

	if !supportedCapabilities(req.GetVolumeCapabilities()) ||
		(len(req.GetParameters()) != 0 && (len(req.GetParameters()) != 1 || req.GetParameters()[poolParameter] != definition.Annotations[poolKey])) {
		return &csipb.ValidateVolumeCapabilitiesResponse{Message: "expected raw-block single-node access on the provisioned pool"}, nil
	}

	return &csipb.ValidateVolumeCapabilitiesResponse{Confirmed: &csipb.ValidateVolumeCapabilitiesResponse_Confirmed{
		VolumeCapabilities: req.GetVolumeCapabilities(), Parameters: req.GetParameters(), VolumeContext: req.GetVolumeContext(),
	}}, nil
}

func (s *Controller) reserveDefinition(ctx context.Context, req volumeRequest) (*blockstor.ResourceDefinition, error) {
	key := client.ObjectKey{Name: definitionName(req.name)}

	var definition blockstor.ResourceDefinition

	err := s.Client.Get(ctx, key, &definition)
	if apierrors.IsNotFound(err) {
		err = s.checkPlacement(ctx, req)
		if err != nil {
			return nil, err
		}

		definition = blockstor.ResourceDefinition{
			ObjectMeta: metav1.ObjectMeta{
				Name: key.Name, Annotations: map[string]string{
					requestKey: req.name, nodeKey: req.node, poolKey: req.pool,
				},
			},
			Spec: blockstor.ResourceDefinitionSpec{
				LayerStack:        []string{apiv1.LayerKindStorage},
				VolumeDefinitions: []blockstor.ResourceDefinitionVolume{{VolumeNumber: 0, SizeKib: req.sizeKib}},
			},
		}

		err = s.Client.Create(ctx, &definition)
		if apierrors.IsAlreadyExists(err) {
			err = s.Client.Get(ctx, key, &definition)
		}
	}

	if err != nil {
		return nil, apiStatus("reserve resource definition", err)
	}

	if !ownedDefinition(&definition) || definition.Annotations[requestKey] != req.name ||
		definition.Annotations[nodeKey] != req.node || definition.Annotations[poolKey] != req.pool ||
		!localVolume(&definition) || definition.Spec.VolumeDefinitions[0].SizeKib < req.sizeKib {
		return nil, rpcError(codes.AlreadyExists, "volume name already belongs to an incompatible definition")
	}

	if terminating(&definition) {
		return nil, rpcError(codes.Aborted, "volume is being deleted")
	}

	return &definition, nil
}

func (s *Controller) checkPlacement(ctx context.Context, req volumeRequest) error {
	err := checkNode(ctx, s.Client, req.node)
	if err != nil {
		return err
	}

	pool, err := localPool(ctx, s.Client, req.placement)
	if err != nil {
		return err
	}

	if pool.freeKib < req.sizeKib {
		return rpcError(codes.ResourceExhausted, "the selected node's thin pool has insufficient capacity")
	}

	return nil
}

func checkNode(ctx context.Context, reader client.Reader, name string) error {
	var node blockstor.Node

	err := reader.Get(ctx, client.ObjectKey{Name: name}, &node)
	if err != nil {
		return apiStatus("read blockstor node", err)
	}

	if !node.DeletionTimestamp.IsZero() || node.Status.ConnectionStatus != blockstor.NodeConnectionStatusOnline {
		return rpcError(codes.Unavailable, "the selected blockstor node is not online")
	}

	return nil
}

type thinPool struct {
	volumeGroup string
	freeKib     int64
}

func localPool(ctx context.Context, reader client.Reader, location placement) (thinPool, error) {
	var pool blockstor.StoragePool

	err := reader.Get(ctx, client.ObjectKey{Name: location.pool + "." + location.node}, &pool)
	if err != nil {
		return thinPool{}, apiStatus("read storage pool", err)
	}

	if !pool.DeletionTimestamp.IsZero() || pool.Status.PoolMissing || pool.Status.TotalCapacity <= 0 {
		return thinPool{}, rpcError(codes.Unavailable, "the selected storage pool is not ready")
	}

	if pool.Spec.ProviderKind != thinProvider || pool.Spec.SharedSpaceID != "" ||
		pool.Spec.NodeName != location.node || pool.Spec.PoolName != location.pool {
		return thinPool{}, rpcError(codes.FailedPrecondition, "the selected pool must be local LVM_THIN")
	}

	config, err := lvm.ThinConfigFromProps(pool.Spec.Props)
	if err != nil {
		return thinPool{}, status.Errorf(codes.FailedPrecondition, "invalid LVM-thin pool: %v", err)
	}

	vg := config.VolumeGroup
	if filepath.Base(vg) != vg || vg == "." || vg == ".." {
		return thinPool{}, rpcError(codes.FailedPrecondition, "LVM volume group must be a device path component")
	}

	return thinPool{volumeGroup: vg, freeKib: pool.Status.FreeCapacity}, nil
}

func placementOf(definition *blockstor.ResourceDefinition) placement {
	return placement{node: definition.Annotations[nodeKey], pool: definition.Annotations[poolKey]}
}

func replicaKey(definition *blockstor.ResourceDefinition) client.ObjectKey {
	return client.ObjectKey{Name: definition.Name + "." + definition.Annotations[nodeKey]}
}

func ownsReplica(definition *blockstor.ResourceDefinition, replica *blockstor.Resource) bool {
	location := placementOf(definition)

	return metav1.IsControlledBy(replica, definition) &&
		naming.Same(replica.Spec.ResourceDefinitionName, definition.Name) &&
		naming.Same(replica.Spec.NodeName, location.node) &&
		replica.Spec.StoragePool == location.pool && len(replica.Spec.Flags) == 0
}

func (s *Controller) ensureReplica(ctx context.Context, definition *blockstor.ResourceDefinition) (*blockstor.Resource, error) {
	key := replicaKey(definition)

	var replica blockstor.Resource

	err := s.Client.Get(ctx, key, &replica)
	if apierrors.IsNotFound(err) {
		if definition.Annotations[provisionedKey] == provisionedValue {
			return nil, rpcError(codes.FailedPrecondition, "the provisioned replica is missing")
		}

		location := placementOf(definition)
		replica = blockstor.Resource{
			ObjectMeta: metav1.ObjectMeta{
				Name: key.Name,
				Labels: map[string]string{
					storek8s.LabelResourceDefinition: definition.Name,
					storek8s.LabelNodeName:           location.node,
				},
				OwnerReferences: []metav1.OwnerReference{
					*metav1.NewControllerRef(definition, blockstor.GroupVersion.WithKind("ResourceDefinition")),
				},
			},
			Spec: blockstor.ResourceSpec{ResourceDefinitionName: definition.Name, NodeName: location.node, StoragePool: location.pool},
		}

		err = s.Client.Create(ctx, &replica)
		if apierrors.IsAlreadyExists(err) {
			err = s.Client.Get(ctx, key, &replica)
		}
	}

	if err != nil {
		return nil, apiStatus("ensure local replica", err)
	}

	if !ownsReplica(definition, &replica) || !replica.DeletionTimestamp.IsZero() {
		return nil, rpcError(codes.FailedPrecondition, "the local replica is incompatible or being deleted")
	}

	return &replica, nil
}

func (s *Controller) waitForReplica(ctx context.Context, replica *blockstor.Resource, sizeKib int64) error {
	err := wait.PollUntilContextTimeout(ctx, pollInterval, waitBudget, true, func(ctx context.Context) (bool, error) {
		var current blockstor.Resource

		err := s.Client.Get(ctx, client.ObjectKeyFromObject(replica), &current)
		if err != nil {
			return false, apiStatus("read local replica status", err)
		}

		if current.UID != replica.UID || !current.DeletionTimestamp.IsZero() ||
			!naming.Same(current.Spec.ResourceDefinitionName, replica.Spec.ResourceDefinitionName) ||
			!naming.Same(current.Spec.NodeName, replica.Spec.NodeName) || current.Spec.StoragePool != replica.Spec.StoragePool {
			return false, rpcError(codes.Aborted, "local replica was removed or replaced")
		}

		return observedBlockPath(&current, sizeKib) != "", nil
	})
	if wait.Interrupted(err) {
		return rpcError(codes.Unavailable, "waiting for the satellite to create the block device")
	}

	return err //nolint:wrapcheck // preserve the CSI status from the poll callback
}

func observedBlockPath(replica *blockstor.Resource, sizeKib int64) string {
	for i := range replica.Status.Volumes {
		volume := &replica.Status.Volumes[i]
		if volume.VolumeNumber == 0 && volume.AppliedSizeKib >= sizeKib && volume.StoragePool == replica.Spec.StoragePool {
			return volume.DevicePath
		}
	}

	return ""
}

func (s *Controller) recordProvisioned(ctx context.Context, definition *blockstor.ResourceDefinition) error {
	var current blockstor.ResourceDefinition

	err := s.Client.Get(ctx, client.ObjectKeyFromObject(definition), &current)
	if err != nil {
		return apiStatus("read volume before reporting creation", err)
	}

	if current.UID != definition.UID || terminating(&current) || !ownedDefinition(&current) ||
		!localVolume(&current) || placementOf(&current) != placementOf(definition) ||
		current.Spec.VolumeDefinitions[0].SizeKib != definition.Spec.VolumeDefinitions[0].SizeKib {
		return rpcError(codes.Aborted, "the volume changed while it was provisioning")
	}

	if current.Annotations[provisionedKey] == provisionedValue {
		return nil
	}

	patch := client.MergeFromWithOptions(current.DeepCopy(), client.MergeFromWithOptimisticLock{})
	current.Annotations[provisionedKey] = provisionedValue

	err = s.Client.Patch(ctx, &current, patch)
	if err != nil {
		return apiStatus("record successful provisioning", err)
	}

	return nil
}

func (s *Controller) requestDeletion(ctx context.Context, definition *blockstor.ResourceDefinition) error {
	var snapshots blockstor.SnapshotList

	err := s.Client.List(ctx, &snapshots, client.MatchingFields{storek8s.FieldSnapshotDefinitionName: definition.Name})
	if err != nil {
		return apiStatus("check for snapshots before deleting the volume", err)
	}

	if len(snapshots.Items) != 0 {
		return rpcError(codes.FailedPrecondition, "delete the volume's snapshots before deleting the volume")
	}

	err = s.Client.Delete(ctx, definition, client.Preconditions{
		UID: &definition.UID, ResourceVersion: &definition.ResourceVersion,
	}, client.PropagationPolicy(metav1.DeletePropagationForeground))
	if err != nil && !apierrors.IsNotFound(err) {
		return apiStatus("start foreground volume deletion", err)
	}

	return nil
}

func getVolume(ctx context.Context, reader client.Reader, volumeHandle string) (*blockstor.ResourceDefinition, error) {
	name, uid, err := volumeKey(volumeHandle)
	if err != nil {
		return nil, err
	}

	var definition blockstor.ResourceDefinition

	err = reader.Get(ctx, client.ObjectKey{Name: name}, &definition)
	if err != nil {
		return nil, apiStatus("read volume", err)
	}

	if definition.UID != uid || !ownedDefinition(&definition) {
		return nil, rpcError(codes.NotFound, "blockstor CSI volume not found")
	}

	if terminating(&definition) || !localVolume(&definition) || definition.Annotations[provisionedKey] != provisionedValue {
		return nil, rpcError(codes.FailedPrecondition, "blockstor CSI volume is not provisioned or is being deleted")
	}

	return &definition, nil
}

func apiStatus(action string, err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return rpcError(codes.Canceled, action)
	case errors.Is(err, context.DeadlineExceeded):
		return rpcError(codes.DeadlineExceeded, action)
	case apierrors.IsNotFound(err):
		return status.Errorf(codes.NotFound, "%s: %v", action, err)
	case apierrors.IsConflict(err):
		return status.Errorf(codes.Aborted, "%s: %v", action, err)
	case apierrors.IsForbidden(err):
		return status.Errorf(codes.PermissionDenied, "%s: %v", action, err)
	default:
		return status.Errorf(codes.Unavailable, "%s: %v", action, err)
	}
}
