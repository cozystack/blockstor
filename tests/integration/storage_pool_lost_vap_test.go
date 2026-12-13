//go:build integration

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

package integration

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/tests/integration/harness"
)

const (
	controllerSA = "system:serviceaccount:blockstor-system:blockstor-controller"
	apiserverSA  = "system:serviceaccount:blockstor-system:blockstor-apiserver"
)

// docs/storage-pool-lost.md 4.6: the admission policy shipped with the
// controller admits setting spec.lost only from the controller, and a
// lostRequest only in the writer's own name, except from a REST server
// (the apiserver, or the controller with its REST API), which writes the
// caller of the REST call; status.lostRequest only from the controller. The policy is the one in
// stand/blockstor-deploy.yaml, applied to a real API server.
func TestStorageLostPolicy(t *testing.T) {
	env := harness.Start(t)
	ctx := context.Background()

	applyStorageLostPolicy(ctx, t, env.Client)

	pool := &blockstoriov1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: "lvm.n1"},
		Spec:       blockstoriov1alpha1.StoragePoolSpec{NodeName: "n1", PoolName: "lvm", ProviderKind: "LVM"},
	}
	if err := env.Client.Create(ctx, pool); err != nil {
		t.Fatal(err)
	}

	alice := impersonating(t, env, "alice")
	lost := &blockstoriov1alpha1.StorageLost{At: metav1.Now(), Requester: "alice", Pool: "n1/lvm"}

	// The policy loads asynchronously: wait for its first refusal.
	harness.Eventually(t, 30*time.Second, func() bool {
		err := patchPool(ctx, alice, func(sp *blockstoriov1alpha1.StoragePool) { sp.Spec.Lost = lost })

		return err != nil && strings.Contains(err.Error(), "spec.lost is set only by the blockstor controller")
	}, "the policy refusing spec.lost from a user")

	at := metav1.NewTime(time.Now().Truncate(time.Second))

	for _, tc := range []struct {
		name   string
		writer client.Client
		mutate func(*blockstoriov1alpha1.StoragePool)
		refuse string
	}{
		{"a request in another's name", alice, func(sp *blockstoriov1alpha1.StoragePool) {
			sp.Spec.LostRequest = &blockstoriov1alpha1.StorageLostRequest{Requester: "bob", At: at}
		}, "must be your own username"},
		{"a request in one's own name", alice, func(sp *blockstoriov1alpha1.StoragePool) {
			sp.Spec.LostRequest = &blockstoriov1alpha1.StorageLostRequest{Requester: "alice", At: at}
		}, ""},
		{"the apiserver writing the REST caller", impersonating(t, env, apiserverSA), func(sp *blockstoriov1alpha1.StoragePool) {
			sp.Spec.LostRequest = &blockstoriov1alpha1.StorageLostRequest{Requester: "CN=ops", At: metav1.NewTime(at.Add(time.Second))}
		}, ""},
		{"the controller's REST API writing the REST caller", impersonating(t, env, controllerSA), func(sp *blockstoriov1alpha1.StoragePool) {
			sp.Spec.LostRequest = &blockstoriov1alpha1.StorageLostRequest{Requester: "CN=ops", At: metav1.NewTime(at.Add(2 * time.Second))}
		}, ""},
		{"another write that leaves the request alone", alice, func(sp *blockstoriov1alpha1.StoragePool) {
			sp.Spec.Props = map[string]string{"Aux/note": "x"}
		}, ""},
		{"the apiserver setting the record", impersonating(t, env, apiserverSA), func(sp *blockstoriov1alpha1.StoragePool) {
			sp.Spec.Lost = lost
		}, "spec.lost is set only by the blockstor controller"},
		{"the controller setting the record", impersonating(t, env, controllerSA), func(sp *blockstoriov1alpha1.StoragePool) {
			sp.Spec.Lost = lost
		}, ""},
	} {
		err := patchPool(ctx, tc.writer, tc.mutate)

		switch {
		case tc.refuse == "" && err != nil:
			t.Errorf("%s: refused: %v", tc.name, err)
		case tc.refuse != "" && (err == nil || !strings.Contains(err.Error(), tc.refuse)):
			t.Errorf("%s: want a refusal saying %q, got %v", tc.name, tc.refuse, err)
		}
	}

	// status.lostRequest is the controller's answer: no one else sets
	// or changes it, and a status write that leaves it alone passes.
	answer := &blockstoriov1alpha1.StorageLostAnswer{
		Requester: "CN=ops", At: metav1.NewTime(at.Add(2 * time.Second)), Result: blockstoriov1alpha1.StorageLostDeclared,
		DecidedAt: metav1.Now(),
	}

	for _, tc := range []struct {
		name   string
		writer client.Client
		mutate func(*blockstoriov1alpha1.StoragePool)
		refuse bool
	}{
		{"a forged answer", alice, func(sp *blockstoriov1alpha1.StoragePool) { sp.Status.LostRequest = answer }, true},
		{"the controller's answer", impersonating(t, env, controllerSA), func(sp *blockstoriov1alpha1.StoragePool) {
			sp.Status.LostRequest = answer
		}, false},
		{"a satellite's status write", impersonating(t, env, "system:serviceaccount:blockstor-system:blockstor-satellite"),
			func(sp *blockstoriov1alpha1.StoragePool) { sp.Status.FreeCapacity = 42 }, false},
		{"an answer changed", alice, func(sp *blockstoriov1alpha1.StoragePool) { sp.Status.LostRequest.Result = "Refused" }, true},
		{"an answer removed", alice, func(sp *blockstoriov1alpha1.StoragePool) { sp.Status.LostRequest = nil }, true},
	} {
		err := patchPoolStatus(ctx, tc.writer, tc.mutate)

		switch {
		case !tc.refuse && err != nil:
			t.Errorf("%s: refused: %v", tc.name, err)
		case tc.refuse && (err == nil || !strings.Contains(err.Error(), "written only by it")):
			t.Errorf("%s: want a refusal, got %v", tc.name, err)
		}
	}

	harness.MustGet(t, env.Client, "lvm.n1", pool)

	if pool.Spec.Lost == nil || pool.Spec.LostRequest == nil || pool.Spec.LostRequest.Requester != "CN=ops" ||
		pool.Status.LostRequest == nil || pool.Status.LostRequest.Result != blockstoriov1alpha1.StorageLostDeclared {
		t.Fatalf("pool %+v", pool.Spec)
	}
}

// applyStorageLostPolicy creates the policy and its binding as the
// controller's manifest ships them.
func applyStorageLostPolicy(ctx context.Context, t *testing.T, cli client.Client) {
	t.Helper()

	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}

	raw, err := os.ReadFile(filepath.Join(filepath.Dir(thisFile), "..", "..", "stand", "blockstor-deploy.yaml"))
	if err != nil {
		t.Fatal(err)
	}

	var found int

	for _, doc := range bytes.Split(raw, []byte("\n---\n")) {
		var meta metav1.TypeMeta
		if err := yaml.Unmarshal(doc, &meta); err != nil {
			t.Fatal(err)
		}

		var obj client.Object

		switch meta.Kind {
		case "ValidatingAdmissionPolicy":
			obj = &admissionregistrationv1.ValidatingAdmissionPolicy{}
		case "ValidatingAdmissionPolicyBinding":
			obj = &admissionregistrationv1.ValidatingAdmissionPolicyBinding{}
		default:
			continue
		}

		if err := yaml.UnmarshalStrict(doc, obj); err != nil {
			t.Fatal(err)
		}

		if obj.GetName() != "blockstor-storage-lost" {
			continue
		}

		if err := cli.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}

		found++
	}

	if found != 2 {
		t.Fatalf("found %d of the policy's two objects in stand/blockstor-deploy.yaml", found)
	}
}

// impersonating is a client that acts as user, with every right RBAC
// can give, so that only admission stands in its way.
func impersonating(t *testing.T, env *harness.Env, user string) client.Client {
	t.Helper()

	as := rest.CopyConfig(env.Cfg)
	as.Impersonate = rest.ImpersonationConfig{UserName: user, Groups: []string{"system:masters"}}

	cli, err := client.New(as, client.Options{Scheme: env.Client.Scheme()})
	if err != nil {
		t.Fatal(err)
	}

	return cli
}

// patchPool applies mutate to the pool lvm.n1 as writer.
func patchPool(ctx context.Context, writer client.Client, mutate func(*blockstoriov1alpha1.StoragePool)) error {
	var pool blockstoriov1alpha1.StoragePool

	err := writer.Get(ctx, client.ObjectKey{Name: "lvm.n1"}, &pool)
	if err != nil {
		return err //nolint:wrapcheck // the test reads the API's own message
	}

	base := pool.DeepCopy()
	mutate(&pool)

	return writer.Patch(ctx, &pool, client.MergeFrom(base)) //nolint:wrapcheck // as above
}

// patchPoolStatus applies mutate to the status of the pool lvm.n1 as writer.
func patchPoolStatus(ctx context.Context, writer client.Client, mutate func(*blockstoriov1alpha1.StoragePool)) error {
	var pool blockstoriov1alpha1.StoragePool

	err := writer.Get(ctx, client.ObjectKey{Name: "lvm.n1"}, &pool)
	if err != nil {
		return err //nolint:wrapcheck // the test reads the API's own message
	}

	base := pool.DeepCopy()
	mutate(&pool)

	return writer.Status().Patch(ctx, &pool, client.MergeFrom(base)) //nolint:wrapcheck // as above
}
