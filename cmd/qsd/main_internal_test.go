// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"testing"
)

// A test-only fault takes effect only with its acknowledgement in the
// environment: the flag alone, copied into a manifest by mistake, stops
// the pod instead of breaking volumes.
func TestATestFaultNeedsItsAcknowledgement(t *testing.T) {
	t.Parallel()

	env := func(value string) func(string) string {
		return func(key string) string {
			if key == testFaultsEnv {
				return value
			}

			return ""
		}
	}

	for name, tc := range map[string]struct {
		flag, env string
		want      error
	}{
		"no fault":            {"", "", nil},
		"fault without ack":   {"bsq-v", "", errUnacknowledgedFault},
		"fault with a typo":   {"bsq-v", "yes", errUnacknowledgedFault},
		"fault with its ack":  {"bsq-v", testFaultsAck, nil},
		"ack without a fault": {"", testFaultsAck, nil},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if err := checkTestFaults(tc.flag, env(tc.env)); !errors.Is(err, tc.want) {
				t.Fatalf("err %v, want %v", err, tc.want)
			}
		})
	}
}
