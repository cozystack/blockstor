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
	"context"
	"crypto/rand"
	"fmt"
	"net/http"
	"slices"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store/k8s"
)

// snapshotWriteHook stands in for the API server's answer to the write of
// the snapshot of one definition.
type snapshotWriteHook func(ctx context.Context, c ctrlclient.WithWatch, snap *crdv1alpha1.Snapshot) error

// postMultiOverAPIServer posts a batch to a server whose store talks to a
// fake API server, with hook answering the snapshot writes of failRD, and
// answers the names of the snapshots the API server holds afterwards.
func postMultiOverAPIServer(t *testing.T, rds []string, failRD string, hook snapshotWriteHook, body string) []string {
	t.Helper()

	base := fake.NewClientBuilder().WithScheme(crScheme(t)).Build()

	cli := interceptor.NewClient(base, interceptor.Funcs{
		Create: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.CreateOption) error {
			// The fake gives an object no UID; the API server does.
			if obj.GetUID() == "" {
				obj.SetUID(types.UID(rand.Text()))
			}

			if snap, ok := obj.(*crdv1alpha1.Snapshot); ok && snap.Spec.ResourceDefinitionName == failRD {
				return hook(ctx, c, snap)
			}

			return c.Create(ctx, obj, opts...)
		},
	})

	st := k8s.New(cli)

	for _, rd := range rds {
		if err := st.ResourceDefinitions().Create(t.Context(), &apiv1.ResourceDefinition{Name: rd}); err != nil {
			t.Fatalf("seed definition %s: %v", rd, err)
		}
	}

	addr, stop := startServerWithStore(t, st)
	defer stop()

	resp := httpPost(t, addr+"/v1/actions/snapshot/multi", []byte(body))
	_ = resp.Body.Close()

	if resp.StatusCode < http.StatusBadRequest {
		t.Fatalf("a batch with a failed write answered %d", resp.StatusCode)
	}

	var left crdv1alpha1.SnapshotList
	if err := base.List(t.Context(), &left); err != nil {
		t.Fatal(err)
	}

	names := make([]string, 0, len(left.Items))
	for i := range left.Items {
		names = append(names, left.Items[i].Spec.ResourceDefinitionName+"/"+left.Items[i].Spec.SnapshotName)
	}

	return names
}

// A write the API server committed but whose answer was lost is undone
// with the rest of the batch: the batch leaves no snapshot.
func TestSnapshotCreateMultiUndoesAWriteWhoseAnswerWasLost(t *testing.T) {
	t.Parallel()

	lost := func(ctx context.Context, c ctrlclient.WithWatch, snap *crdv1alpha1.Snapshot) error {
		if err := c.Create(ctx, snap); err != nil {
			return err //nolint:wrapcheck // the fake API server's own answer
		}

		return apierrors.NewTimeoutError("the write's answer was lost", 1)
	}

	left := postMultiOverAPIServer(t, []string{"pvc-a", "pvc-b"}, "pvc-b", lost, `{"snapshots":[
		{"resource_name":"pvc-a","name":"s1"},
		{"resource_name":"pvc-b","name":"s1"}
	]}`)

	if len(left) != 0 {
		t.Fatalf("the refused batch left %v", left)
	}
}

// A write refused because another request took the name meanwhile leaves
// that request's snapshot alone, and still undoes the batch's own.
func TestSnapshotCreateMultiKeepsASnapshotCreatedMeanwhile(t *testing.T) {
	t.Parallel()

	taken := func(ctx context.Context, c ctrlclient.WithWatch, snap *crdv1alpha1.Snapshot) error {
		other := snap.DeepCopy()
		other.Spec.GroupID = ""

		if err := c.Create(ctx, other); err != nil {
			return err //nolint:wrapcheck // the fake API server's own answer
		}

		return c.Create(ctx, snap)
	}

	left := postMultiOverAPIServer(t, []string{"pvc-a", "pvc-b"}, "pvc-b", taken, `{"snapshots":[
		{"resource_name":"pvc-a","name":"s1"},
		{"resource_name":"pvc-b","name":"s1"}
	]}`)

	if !slices.Equal(left, []string{"pvc-b/s1"}) {
		t.Fatalf("want only the other request's snapshot left, got %v", left)
	}
}

// A snapshot of the batch deleted and created again under its name by
// another request before the batch is refused is the other request's, and
// the undo leaves it.
func TestSnapshotCreateMultiKeepsASnapshotReplacedBeforeTheUndo(t *testing.T) {
	t.Parallel()

	replace := func(ctx context.Context, c ctrlclient.WithWatch, _ *crdv1alpha1.Snapshot) error {
		var written crdv1alpha1.SnapshotList
		if err := c.List(ctx, &written); err != nil || len(written.Items) != 1 {
			return fmt.Errorf("want the batch's first snapshot alone, got %d: %w", len(written.Items), err)
		}

		theirs := written.Items[0].DeepCopy()
		if err := c.Delete(ctx, &written.Items[0]); err != nil {
			return err //nolint:wrapcheck // the fake API server's own answer
		}

		// Even a replacement that carries the batch's group id is not the
		// snapshot the batch wrote.
		theirs.ResourceVersion = ""
		theirs.UID = ""

		if err := c.Create(ctx, theirs); err != nil {
			return err //nolint:wrapcheck // the fake API server's own answer
		}

		return apierrors.NewTimeoutError("refused", 1)
	}

	left := postMultiOverAPIServer(t, []string{"pvc-a", "pvc-b"}, "pvc-b", replace, `{"snapshots":[
		{"resource_name":"pvc-a","name":"s1"},
		{"resource_name":"pvc-b","name":"s1"}
	]}`)

	if !slices.Equal(left, []string{"pvc-a/s1"}) {
		t.Fatalf("want the other request's snapshot left, got %v", left)
	}
}

// A batch that names a definition by its CR name undoes the snapshot the
// store wrote under the registered spelling, not under the name it was
// given.
func TestSnapshotCreateMultiUndoesUnderTheRegisteredSpelling(t *testing.T) {
	t.Parallel()

	refuse := func(context.Context, ctrlclient.WithWatch, *crdv1alpha1.Snapshot) error {
		return apierrors.NewTimeoutError("refused", 1)
	}

	left := postMultiOverAPIServer(t, []string{"Foo_Bar", "pvc-b"}, "pvc-b", refuse, `{"snapshots":[
		{"resource_name":"`+naming.Key("Foo_Bar")+`","name":"s1"},
		{"resource_name":"pvc-b","name":"s1"}
	]}`)

	if len(left) != 0 {
		t.Fatalf("the refused batch left %v", left)
	}
}

// Only an answer that turns the write down counts as nothing written.
func TestSnapshotWriteRefused(t *testing.T) {
	t.Parallel()

	snapshots := schema.GroupResource{Group: "blockstor.org", Resource: "snapshots"}

	for name, tc := range map[string]struct {
		err  error
		want bool
	}{
		"exists":         {err: apierrors.NewAlreadyExists(snapshots, "s1"), want: true},
		"invalid":        {err: apierrors.NewInvalid(schema.GroupKind{Kind: "Snapshot"}, "s1", nil), want: true},
		"forbidden":      {err: apierrors.NewForbidden(snapshots, "s1", context.Canceled), want: true},
		"timeout":        {err: apierrors.NewTimeoutError("lost", 1), want: false},
		"server timeout": {err: apierrors.NewServerTimeout(snapshots, "create", 1), want: false},
		"throttled":      {err: apierrors.NewTooManyRequests("busy", 1), want: false},
		"internal":       {err: apierrors.NewInternalError(context.DeadlineExceeded), want: false},
		"transport":      {err: context.DeadlineExceeded, want: false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if got := snapshotWriteRefused(tc.err); got != tc.want {
				t.Fatalf("snapshotWriteRefused(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}
