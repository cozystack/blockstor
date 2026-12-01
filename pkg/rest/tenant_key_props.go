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

package rest

import (
	"net/http"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/tenantkey"
)

// refuseRetiredTenantKeyProp refuses a write that sets
// tenantkey.RetiredPropKey on a group or a definition. True means the
// refusal has been written.
//
// A definition naming its key that way is refused when it is created, but
// linstor-csi sets a StorageClass's properties on the group first, and the
// REST layer serves the old name redacted: every later CreateVolume on the
// class then failed with linstor-csi's "cannot change existing property
// value: existing = <redacted>" instead of the refusal. Refused here, the
// property never lands, and every attempt gets the same answer.
func refuseRetiredTenantKeyProp(w http.ResponseWriter, what string, bags ...map[string]string) bool {
	for _, bag := range bags {
		if _, ok := bag[tenantkey.RetiredPropKey]; !ok {
			continue
		}

		writeJSON(w, http.StatusBadRequest, []apiv1.APICallRc{{
			RetCode: apiCallRcError | apiCallRcFailInvldProp,
			Message: what + " sets " + tenantkey.RetiredPropKey + ", which is no longer read",
			Cause:   "the tenant key is named with " + tenantkey.PropKey + "; the old name is refused so no volume lands under the cluster master key instead",
			Correc:  "set " + tenantkey.PropKey + " to <namespace>/<secret name> (in a StorageClass: property.linstor.csi.linbit.com/" + tenantkey.PropKey + ")",
		}})

		return true
	}

	return false
}
