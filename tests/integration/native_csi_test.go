// SPDX-License-Identifier: Apache-2.0
//go:build integration

package integration

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"

	blockstor "github.com/cozystack/blockstor/api/v1alpha1"
	driver "github.com/cozystack/blockstor/internal/csi"
	"github.com/cozystack/blockstor/tests/integration/harness"
)

const (
	csiTestNode = "csi-worker"
	csiTestPool = "local-thin"
	csiTestSize = 1 << 30
)

var errReplicaOwner = errors.New("replica lacks a blocking resource definition owner")

func TestNativeCSIRepeatCreateAndDelete(t *testing.T) {
	env := harness.Start(t)
	ctx := t.Context()
	seedNativeCSIPool(t, ctx, env.Client)

	controller := &driver.Controller{Client: env.Client}
	req := nativeVolumeRequest("pvc-controller-restart")
	volume := provisionNativeVolume(t, ctx, controller, req, env.Client)
	restarted := &driver.Controller{Client: env.Client}

	got, err := restarted.CreateVolume(ctx, req)
	if err != nil || got.GetVolume().GetVolumeId() != volume.GetVolumeId() {
		t.Fatalf("retry after controller restart got %v, %v", got, err)
	}

	name, _, _ := strings.Cut(volume.GetVolumeId(), ":")
	conflict := nativeVolumeRequest(req.GetName())
	conflict.CapacityRange.RequiredBytes *= 2
	if _, err := restarted.CreateVolume(ctx, conflict); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("incompatible retry got %v", err)
	}

	deleteNativeVolume(t, ctx, restarted, env.Client, name, volume.GetVolumeId())

	response, err := restarted.DeleteVolume(ctx, &csipb.DeleteVolumeRequest{VolumeId: volume.GetVolumeId()})
	if err != nil || response == nil {
		t.Fatalf("idempotent delete got %v, %v", response, err)
	}
}

func TestNativeCSIProtectsVolumeOwnership(t *testing.T) {
	env := harness.Start(t)
	ctx := t.Context()
	seedNativeCSIPool(t, ctx, env.Client)
	controller := &driver.Controller{Client: env.Client}
	req := nativeVolumeRequest("pvc-no-recreate")
	volume := provisionNativeVolume(t, ctx, controller, req, env.Client)
	name, _, _ := strings.Cut(volume.GetVolumeId(), ":")

	replica := &blockstor.Resource{ObjectMeta: metav1.ObjectMeta{Name: name + "." + csiTestNode}}
	if err := env.Client.Delete(ctx, replica); err != nil {
		t.Fatal(err)
	}

	if _, err := controller.CreateVolume(ctx, req); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("create after removing provisioned replica got %v", err)
	}

	var definition blockstor.ResourceDefinition

	if err := env.Client.Get(ctx, client.ObjectKey{Name: name}, &definition); err != nil {
		t.Fatal(err)
	}

	delete(definition.Annotations, driver.Name+"/request")
	if err := env.Client.Update(ctx, &definition); err != nil {
		t.Fatal(err)
	}

	if _, err := controller.DeleteVolume(ctx, &csipb.DeleteVolumeRequest{VolumeId: volume.GetVolumeId()}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("delete on a definition without ownership got %v", err)
	}
}

func seedNativeCSIPool(t *testing.T, ctx context.Context, kube client.Client) {
	t.Helper()

	node := &blockstor.Node{
		ObjectMeta: metav1.ObjectMeta{Name: csiTestNode},
		Spec:       blockstor.NodeSpec{Type: "SATELLITE"},
	}

	pool := &blockstor.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: csiTestPool + "." + csiTestNode},
		Spec: blockstor.StoragePoolSpec{
			PoolName: csiTestPool, NodeName: csiTestNode, ProviderKind: "LVM_THIN",
			Props: map[string]string{"StorDriver/LvmVg": "vg_data", "StorDriver/ThinPool": "thin"},
		},
	}

	for _, obj := range []client.Object{node, pool} {
		if err := kube.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}

	node.Status.ConnectionStatus = blockstor.NodeConnectionStatusOnline
	pool.Status.FreeCapacity, pool.Status.TotalCapacity = 8*csiTestSize/1024, 8*csiTestSize/1024

	for _, obj := range []client.Object{node, pool} {
		if err := kube.Status().Update(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
}

func nativeVolumeRequest(name string) *csipb.CreateVolumeRequest {
	return &csipb.CreateVolumeRequest{
		Name: name,
		CapacityRange: &csipb.CapacityRange{
			RequiredBytes: csiTestSize,
		},
		VolumeCapabilities: []*csipb.VolumeCapability{{
			AccessType: &csipb.VolumeCapability_Block{Block: &csipb.VolumeCapability_BlockVolume{}},
			AccessMode: &csipb.VolumeCapability_AccessMode{Mode: csipb.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
		}},
		Parameters: map[string]string{"storagePool": csiTestPool},
		AccessibilityRequirements: &csipb.TopologyRequirement{
			Requisite: []*csipb.Topology{{Segments: map[string]string{driver.NodeTopologyKey: csiTestNode}}},
		},
	}
}

func provisionNativeVolume(
	t *testing.T, ctx context.Context, controller *driver.Controller,
	req *csipb.CreateVolumeRequest, kube client.Client,
) *csipb.Volume {
	t.Helper()

	var (
		response *csipb.CreateVolumeResponse
		err      error
	)

	done := make(chan struct{})
	go func() {
		defer close(done)

		response, err = controller.CreateVolume(ctx, req)
	}()

	if err := wait.PollUntilContextTimeout(ctx, 20*time.Millisecond, 5*time.Second, true, func(ctx context.Context) (bool, error) {
		return reportNativeBlockDevice(ctx, kube)
	}); err != nil {
		t.Fatalf("report simulated block device: %v", err)
	}

	<-done

	if err != nil || response.GetVolume().GetCapacityBytes() != csiTestSize ||
		len(response.GetVolume().GetAccessibleTopology()) != 1 ||
		response.GetVolume().GetAccessibleTopology()[0].GetSegments()[driver.NodeTopologyKey] != csiTestNode {
		t.Fatalf("CreateVolume got %v, %v", response, err)
	}

	return response.GetVolume()
}

// reportNativeBlockDevice stands in for the satellite's status writer.
func reportNativeBlockDevice(ctx context.Context, kube client.Client) (bool, error) {
	var replicas blockstor.ResourceList

	if err := kube.List(ctx, &replicas); err != nil {
		return false, err //nolint:wrapcheck // integration helper
	}

	if len(replicas.Items) == 0 {
		return false, nil
	}

	replica := &replicas.Items[0]
	owner := metav1.GetControllerOf(replica)
	if owner == nil || owner.Kind != "ResourceDefinition" || owner.BlockOwnerDeletion == nil || !*owner.BlockOwnerDeletion {
		return false, errReplicaOwner
	}

	replica.Status.Volumes = []blockstor.ResourceVolumeStatus{{
		VolumeNumber: 0, AppliedSizeKib: csiTestSize / 1024, StoragePool: csiTestPool,
		DevicePath: "/dev/vg_data/" + replica.Spec.ResourceDefinitionName + "_00000",
	}}

	return true, kube.Status().Update(ctx, replica) //nolint:wrapcheck // integration helper
}

func deleteNativeVolume(t *testing.T, ctx context.Context, controller *driver.Controller, kube client.Client, name, id string) {
	t.Helper()

	result := make(chan error, 1)
	go func() {
		_, err := controller.DeleteVolume(ctx, &csipb.DeleteVolumeRequest{VolumeId: id})
		result <- err
	}()

	var definition blockstor.ResourceDefinition

	err := wait.PollUntilContextTimeout(ctx, 20*time.Millisecond, 5*time.Second, true, func(ctx context.Context) (bool, error) {
		err := kube.Get(ctx, client.ObjectKey{Name: name}, &definition)

		return err == nil && !definition.DeletionTimestamp.IsZero(), err //nolint:wrapcheck // integration helper
	})
	if err != nil {
		t.Fatalf("wait for foreground deletion: %v", err)
	}

	select {
	case err := <-result:
		t.Fatalf("DeleteVolume returned before foreground garbage collection: %v", err)
	default:
	}

	// envtest has no garbage collector. Simulate it removing the replica
	// and finally releasing the owner's Kubernetes foreground finalizer.
	replica := &blockstor.Resource{ObjectMeta: metav1.ObjectMeta{Name: name + "." + csiTestNode}}
	if err := kube.Delete(ctx, replica); err != nil && !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}

	definition.Finalizers = nil
	if err := kube.Update(ctx, &definition); err != nil {
		t.Fatal(err)
	}

	if err := <-result; err != nil {
		t.Fatal(err)
	}
}
