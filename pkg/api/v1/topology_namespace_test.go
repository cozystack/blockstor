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

package v1

import (
	"errors"
	"testing"
)

// linstor-csi strips `<namespace>/` from a node property and uses the
// rest as the topology key, so only a plain property path can make
// `shared-space.blockstor.org/<id>` the key.
func TestValidateSharedSpaceTopologyNamespace(t *testing.T) {
	t.Parallel()

	for _, ns := range []string{"Aux/topology", "Aux", "Aux/my-csi.v2"} {
		err := ValidateSharedSpaceTopologyNamespace(ns)
		if err != nil {
			t.Errorf("%q: %v", ns, err)
		}
	}

	for _, ns := range []string{"", "/", "Aux/", "/Aux", "Aux//topology", "Aux/topo logy", "Aux/top:ology"} {
		err := ValidateSharedSpaceTopologyNamespace(ns)
		if !errors.Is(err, ErrSharedSpaceTopologyNamespace) {
			t.Errorf("%q: %v, want a refusal", ns, err)
		}
	}
}

// Any namespace's property keeps a node in its space until the property
// is rewritten, and only the exact space id matches.
func TestNodeInSharedSpaceUnderAnyNamespace(t *testing.T) {
	t.Parallel()

	for props, want := range map[string]bool{
		"Aux/topology/shared-space.blockstor.org/san-a":  true,
		"Aux/shared-space.blockstor.org/san-a":           true,
		"Aux/topology/shared-space.blockstor.org/san-ab": false,
		"Aux/topology/other.blockstor.org/san-a":         false,
	} {
		if got := NodeInSharedSpace(map[string]string{props: "true"}, "san-a"); got != want {
			t.Errorf("%s: %v, want %v", props, got, want)
		}
	}
}
