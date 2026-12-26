// SPDX-License-Identifier: Apache-2.0

package csi

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"

	blockstor "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
)

const (
	poolParameter    = "storagePool"
	requestKey       = Name + "/request"
	nodeKey          = Name + "/node"
	poolKey          = Name + "/pool"
	provisionedKey   = Name + "/provisioned"
	provisionedValue = "true"
	definitionPrefix = "csi-local-"
	digestBytes      = 16
	kib              = 1 << 10
	minimumKib       = 4 << 10
	maximumKib       = 1 << 40
)

type placement struct {
	node string
	pool string
}

type volumeRequest struct {
	placement

	name    string
	sizeKib int64
}

func parseRequest(req *csipb.CreateVolumeRequest) (volumeRequest, error) {
	if req.GetName() == "" || len(req.GetName()) > 128 {
		return volumeRequest{}, rpcError(codes.InvalidArgument, "expected a CSI volume name of 1–128 bytes")
	}

	if req.GetVolumeContentSource() != nil {
		return volumeRequest{}, rpcError(codes.InvalidArgument, "local block volumes cannot be created from a data source")
	}

	if !supportedCapabilities(req.GetVolumeCapabilities()) {
		return volumeRequest{}, rpcError(codes.InvalidArgument, "expected a raw-block SINGLE_NODE_WRITER capability")
	}

	pool := req.GetParameters()[poolParameter]
	if len(req.GetParameters()) != 1 || len(validation.IsDNS1123Label(pool)) != 0 {
		return volumeRequest{}, rpcError(codes.InvalidArgument, "expected a single storagePool parameter with a DNS label")
	}

	node, err := selectedNode(req.GetAccessibilityRequirements())
	if err != nil {
		return volumeRequest{}, err
	}

	sizeKib, err := requestedSize(req.GetCapacityRange())
	if err != nil {
		return volumeRequest{}, err
	}

	return volumeRequest{
		name: req.GetName(), placement: placement{node: node, pool: pool}, sizeKib: sizeKib,
	}, nil
}

func selectedNode(req *csipb.TopologyRequirement) (string, error) {
	choices := req.GetRequisite()
	if len(choices) != 1 || len(choices[0].GetSegments()) != 1 {
		return "", rpcError(codes.InvalidArgument, "expected exactly one requisite node from strict topology provisioning")
	}

	node := choices[0].GetSegments()[NodeTopologyKey]
	if len(validation.IsDNS1123Subdomain(node)) != 0 || len(validation.IsValidLabelValue(node)) != 0 {
		return "", rpcError(codes.InvalidArgument, "invalid node name in volume topology")
	}

	return node, nil
}

func requestedSize(capacity *csipb.CapacityRange) (int64, error) {
	required, limit := capacity.GetRequiredBytes(), capacity.GetLimitBytes()
	if required < 0 || limit < 0 || (limit != 0 && required > limit) {
		return 0, rpcError(codes.InvalidArgument, "invalid capacity range")
	}

	// LVM can round a thin LV up to a VG-specific extent size. The driver
	// cannot guarantee a finite upper bound from blockstor's CRD state.
	if limit != 0 || required > maximumKib*kib {
		return 0, rpcError(codes.OutOfRange, "capacity exceeds the supported range or has a finite upper limit")
	}

	return max(minimumKib, (required+kib-1)/kib), nil
}

func supportedCapabilities(capabilities []*csipb.VolumeCapability) bool {
	if len(capabilities) == 0 {
		return false
	}

	return !slices.ContainsFunc(capabilities, func(capability *csipb.VolumeCapability) bool {
		return capability.GetBlock() == nil || capability.GetAccessMode().GetMode() != csipb.VolumeCapability_AccessMode_SINGLE_NODE_WRITER
	})
}

func definitionName(request string) string {
	digest := sha256.Sum256([]byte(request))

	return definitionPrefix + hex.EncodeToString(digest[:digestBytes])
}

func volumeID(definition *blockstor.ResourceDefinition) string {
	return definition.Name + ":" + string(definition.UID)
}

func volumeKey(id string) (string, types.UID, error) {
	name, identifier, ok := strings.Cut(id, ":")
	parsed, err := uuid.Parse(identifier)

	if !ok || err != nil || parsed.String() != identifier || !validDefinitionName(name) {
		return "", "", rpcError(codes.InvalidArgument, "invalid blockstor CSI volume ID")
	}

	return name, types.UID(identifier), nil
}

func validDefinitionName(name string) bool {
	digest, ok := strings.CutPrefix(name, definitionPrefix)
	if !ok || len(digest) != 2*digestBytes || digest != strings.ToLower(digest) {
		return false
	}

	_, err := hex.DecodeString(digest)

	return err == nil
}

func ownedDefinition(definition *blockstor.ResourceDefinition) bool {
	request := definition.Annotations[requestKey]

	return request != "" && definition.Name == definitionName(request)
}

func localVolume(definition *blockstor.ResourceDefinition) bool {
	return slices.Equal(definition.Spec.LayerStack, []string{apiv1.LayerKindStorage}) &&
		len(definition.Spec.VolumeDefinitions) == 1 &&
		definition.Spec.VolumeDefinitions[0].VolumeNumber == 0 &&
		!definition.Spec.VolumeDefinitions[0].Deleting()
}

func terminating(definition *blockstor.ResourceDefinition) bool {
	return !definition.DeletionTimestamp.IsZero() || slices.Contains(definition.Spec.Flags, apiv1.ResourceFlagDelete)
}

func topology(node string) *csipb.Topology {
	return &csipb.Topology{Segments: map[string]string{NodeTopologyKey: node}}
}
