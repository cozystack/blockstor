// SPDX-License-Identifier: Apache-2.0

package csi

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Keep the specified gRPC status at the CSI service boundary.
func rpcError(code codes.Code, message string) error {
	return status.Error(code, message) //nolint:wrapcheck // Return a typed CSI status.
}
