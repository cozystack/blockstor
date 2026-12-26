// SPDX-License-Identifier: Apache-2.0

// Package csi implements blockstor's local raw-block CSI driver.
package csi

import (
	"context"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	// Name identifies this driver in the Kubernetes CSIDriver and StorageClass.
	Name = "csi.blockstor.org"
	// NodeTopologyKey identifies the only worker with access to a local volume.
	NodeTopologyKey = Name + "/node"
)

// Identity is the common CSI identity service.
type Identity struct {
	csipb.UnimplementedIdentityServer

	Version string
}

// GetPluginInfo identifies the driver and its build.
func (s Identity) GetPluginInfo(context.Context, *csipb.GetPluginInfoRequest) (*csipb.GetPluginInfoResponse, error) {
	return &csipb.GetPluginInfoResponse{Name: Name, VendorVersion: s.Version}, nil
}

// GetPluginCapabilities declares controller provisioning and volume topology.
func (Identity) GetPluginCapabilities(
	context.Context, *csipb.GetPluginCapabilitiesRequest,
) (*csipb.GetPluginCapabilitiesResponse, error) {
	return &csipb.GetPluginCapabilitiesResponse{Capabilities: []*csipb.PluginCapability{
		{Type: &csipb.PluginCapability_Service_{Service: &csipb.PluginCapability_Service{
			Type: csipb.PluginCapability_Service_CONTROLLER_SERVICE,
		}}},
		{Type: &csipb.PluginCapability_Service_{Service: &csipb.PluginCapability_Service{
			Type: csipb.PluginCapability_Service_VOLUME_ACCESSIBILITY_CONSTRAINTS,
		}}},
	}}, nil
}

// Probe reports that the gRPC service has started.
func (Identity) Probe(context.Context, *csipb.ProbeRequest) (*csipb.ProbeResponse, error) {
	return &csipb.ProbeResponse{Ready: wrapperspb.Bool(true)}, nil
}
