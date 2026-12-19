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

package manifests

import (
	"slices"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
)

func grantsLeaseDelete(rules []rbacv1.PolicyRule) bool {
	return slices.ContainsFunc(rules, func(rule rbacv1.PolicyRule) bool {
		return slices.Contains(rule.APIGroups, "coordination.k8s.io") &&
			slices.Contains(rule.Resources, "leases") &&
			slices.Contains(rule.Verbs, "delete")
	})
}

// The removal of a shared space deletes its coordinator's Lease (D61).
// The controller's own role grants that, in its namespace only and apart
// from the leader-election Role, which a controller run without leader
// election does not have bound.
func TestControllerRoleDeletesCoordinatorLeases(t *testing.T) {
	t.Parallel()

	roles, cluster, _ := secretsManifests(t, "config/rbac/role.yaml")
	_, _, bindings := secretsManifests(t, "config/rbac/role_binding.yaml")

	for _, role := range cluster {
		for _, rule := range role.Rules {
			if slices.Contains(rule.Resources, "leases") {
				t.Errorf("ClusterRole %s grants %v on Leases cluster-wide", role.Name, rule.Verbs)
			}
		}
	}

	i := slices.IndexFunc(roles, func(role rbacv1.Role) bool { return grantsLeaseDelete(role.Rules) })
	if i < 0 {
		t.Fatal("config/rbac/role.yaml: no Role grants delete on coordination.k8s.io leases")
	}

	role := roles[i]

	bound := slices.ContainsFunc(bindings, func(b rbacv1.RoleBinding) bool {
		return b.RoleRef.Kind == "Role" && b.RoleRef.Name == role.Name &&
			b.Namespace == role.Namespace &&
			slices.ContainsFunc(b.Subjects, func(s rbacv1.Subject) bool {
				return s.Kind == "ServiceAccount" && s.Name == "controller-manager"
			})
	})
	if !bound {
		t.Errorf("config/rbac/role_binding.yaml: Role %s/%s is not bound to the controller", role.Namespace, role.Name)
	}
}
