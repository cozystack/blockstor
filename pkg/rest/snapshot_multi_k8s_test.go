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
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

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

// satelliteFinalizer stands in for the satellite's hold on a snapshot.
const satelliteFinalizer = "test.blockstor.org/satellite"

// postMultiHeldBySatellite posts a batch whose second write is refused,
// over a fake API server where the satellite holds the first snapshot.
// With release, the satellite lets go of it once its delete is issued.
// It answers the batch's rcs and whether the snapshot was there when the
// answer came.
func postMultiHeldBySatellite(t *testing.T, release bool) ([]apiv1.APICallRc, bool) {
	t.Helper()

	// The test's own stand-in for the shutdown-bounded budget.
	const undoBudget = time.Second

	base := fake.NewClientBuilder().WithScheme(crScheme(t)).Build()

	cli := interceptor.NewClient(base, interceptor.Funcs{
		Create: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.CreateOption) error {
			snap, ok := obj.(*crdv1alpha1.Snapshot)
			if !ok {
				return c.Create(ctx, obj, opts...)
			}

			if snap.Spec.ResourceDefinitionName == "pvc-b" {
				return apierrors.NewAlreadyExists(schema.GroupResource{Resource: "snapshots"}, snap.Name)
			}

			snap.UID = types.UID(rand.Text())
			snap.Finalizers = append(snap.Finalizers, satelliteFinalizer)

			return c.Create(ctx, obj, opts...)
		},
	})

	st := k8s.New(cli)

	for _, rd := range []string{"pvc-a", "pvc-b"} {
		if err := st.ResourceDefinitions().Create(t.Context(), &apiv1.ResourceDefinition{Name: rd}); err != nil {
			t.Fatalf("seed definition %s: %v", rd, err)
		}
	}

	if release {
		go letGoOnceDeleted(t, base)
	}

	addr, stop := startServerCustom(t, &Server{
		Addr:               pickFreeAddr(t),
		Store:              st,
		Client:             newFakeRESTClient(t),
		Namespace:          testRESTNamespace,
		snapshotUndoBudget: undoBudget,
	})
	defer stop()

	resp := httpPost(t, addr+"/v1/actions/snapshot/multi", []byte(`{"snapshots":[
		{"resource_name":"pvc-a","name":"s1"},
		{"resource_name":"pvc-b","name":"s1"}
	]}`))
	defer func() { _ = resp.Body.Close() }()

	var left crdv1alpha1.SnapshotList
	if err := base.List(t.Context(), &left); err != nil {
		t.Fatal(err)
	}

	var rcs []apiv1.APICallRc
	if err := json.NewDecoder(resp.Body).Decode(&rcs); err != nil {
		t.Fatal(err)
	}

	return rcs, len(left.Items) > 0
}

// letGoOnceDeleted removes the satellite's finalizer from every snapshot
// whose delete was issued, as the satellite does once the snapshot is gone
// from disk, until none is left.
func letGoOnceDeleted(t *testing.T, c ctrlclient.Client) {
	t.Helper()

	for range 100 {
		time.Sleep(20 * time.Millisecond)

		var snaps crdv1alpha1.SnapshotList
		if err := c.List(context.Background(), &snaps); err != nil {
			return
		}

		for i := range snaps.Items {
			if snaps.Items[i].DeletionTimestamp.IsZero() {
				continue
			}

			snaps.Items[i].Finalizers = nil
			_ = c.Update(context.Background(), &snaps.Items[i])

			return
		}
	}
}

// The undo of a refused batch answers once the satellite has let go of
// the snapshots it deleted, so a retry under the same names is not
// refused; one the satellite still holds when the budget runs out is
// named in the answer.
func TestSnapshotCreateMultiUndoWaitsForTheSatellite(t *testing.T) {
	t.Parallel()

	rcs, left := postMultiHeldBySatellite(t, true)
	if left || len(rcs) != 1 {
		t.Fatalf("released: the answer came with the snapshot still there (%v), rcs %#v", left, rcs)
	}

	rcs, left = postMultiHeldBySatellite(t, false)
	if !left || len(rcs) != 2 || !strings.Contains(rcs[1].Message, "pvc-a/s1") ||
		!strings.Contains(rcs[1].Message, "has not finished") {
		t.Fatalf("held: want the snapshot still being deleted named, got left=%v rcs %#v", left, rcs)
	}
}

// postMultiOverHeldSnapshots posts a batch of pvc-a, pvc-b and pvc-c whose
// last write is refused, over a fake API server where the satellite holds
// every snapshot written; it lets go of the one of released as soon as its
// delete is issued. It answers the batch's rcs and the snapshots left.
func postMultiOverHeldSnapshots(t *testing.T, released string) ([]apiv1.APICallRc, []crdv1alpha1.Snapshot) {
	t.Helper()

	base := fake.NewClientBuilder().WithScheme(crScheme(t)).Build()

	cli := interceptor.NewClient(base, interceptor.Funcs{
		Create: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.CreateOption) error {
			snap, ok := obj.(*crdv1alpha1.Snapshot)
			if !ok {
				return c.Create(ctx, obj, opts...)
			}

			if snap.Spec.ResourceDefinitionName == "pvc-c" {
				return apierrors.NewAlreadyExists(schema.GroupResource{Resource: "snapshots"}, snap.Name)
			}

			snap.UID = types.UID(rand.Text())
			snap.Finalizers = append(snap.Finalizers, satelliteFinalizer)

			return c.Create(ctx, obj, opts...)
		},
		// The fake ignores its context; an API server does not.
		Get: func(ctx context.Context, c ctrlclient.WithWatch, key ctrlclient.ObjectKey, obj ctrlclient.Object,
			opts ...ctrlclient.GetOption,
		) error {
			if err := ctx.Err(); err != nil {
				return err //nolint:wrapcheck // the API server answers the context error as is
			}

			return c.Get(ctx, key, obj, opts...)
		},
		Delete: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, opts ...ctrlclient.DeleteOption) error {
			if err := ctx.Err(); err != nil {
				return err //nolint:wrapcheck // the API server answers the context error as is
			}

			err := c.Delete(ctx, obj, opts...)

			snap, ok := obj.(*crdv1alpha1.Snapshot)
			if err != nil || !ok || snap.Spec.ResourceDefinitionName != released {
				return err //nolint:wrapcheck // pass-through test double
			}

			var held crdv1alpha1.Snapshot
			if err := c.Get(ctx, ctrlclient.ObjectKeyFromObject(snap), &held); err != nil {
				return nil //nolint:nilerr // gone already
			}

			held.Finalizers = nil

			return c.Update(ctx, &held)
		},
	})

	st := k8s.New(cli)

	for _, rd := range []string{"pvc-a", "pvc-b", "pvc-c"} {
		if err := st.ResourceDefinitions().Create(t.Context(), &apiv1.ResourceDefinition{Name: rd}); err != nil {
			t.Fatalf("seed definition %s: %v", rd, err)
		}
	}

	addr, stop := startServerCustom(t, &Server{
		Addr:               pickFreeAddr(t),
		Store:              st,
		Client:             newFakeRESTClient(t),
		Namespace:          testRESTNamespace,
		snapshotUndoBudget: 300 * time.Millisecond,
	})
	defer stop()

	resp := httpPost(t, addr+"/v1/actions/snapshot/multi", []byte(`{"snapshots":[
		{"resource_name":"pvc-a","name":"s1"},
		{"resource_name":"pvc-b","name":"s1"},
		{"resource_name":"pvc-c","name":"s1"}
	]}`))
	defer func() { _ = resp.Body.Close() }()

	var rcs []apiv1.APICallRc
	if err := json.NewDecoder(resp.Body).Decode(&rcs); err != nil {
		t.Fatal(err)
	}

	var left crdv1alpha1.SnapshotList
	if err := base.List(t.Context(), &left); err != nil {
		t.Fatal(err)
	}

	return rcs, left.Items
}

// pendingIn reports whether rcs answer rd/s1 as still being deleted.
func pendingIn(rcs []apiv1.APICallRc, rd string) bool {
	for i := range rcs {
		if strings.Contains(rcs[i].Message, rd+"/s1") && strings.Contains(rcs[i].Message, "has not finished") {
			return true
		}
	}

	return false
}

// The undo of a refused batch issues the delete of every snapshot it wrote
// before it waits for any: one the satellite holds past the budget does not
// leave the next one without a delete at all, and both are answered as
// still being deleted.
func TestSnapshotCreateMultiUndoIssuesEveryDeleteFirst(t *testing.T) {
	t.Parallel()

	rcs, left := postMultiOverHeldSnapshots(t, "")

	for i := range left {
		if left[i].DeletionTimestamp.IsZero() {
			t.Errorf("%s was left without a delete", left[i].Spec.ResourceDefinitionName)
		}
	}

	for _, rd := range []string{"pvc-a", "pvc-b"} {
		if !pendingIn(rcs, rd) {
			t.Errorf("%s/s1 is not answered as still being deleted: rcs %#v", rd, rcs)
		}
	}
}

// The undo waits for its deletes side by side: the satellite holding one
// past the budget does not have the next, gone in time, answered as still
// being deleted.
func TestSnapshotCreateMultiUndoWaitsForEveryDeleteAtOnce(t *testing.T) {
	t.Parallel()

	rcs, left := postMultiOverHeldSnapshots(t, "pvc-b")

	if len(left) != 1 || left[0].Spec.ResourceDefinitionName != "pvc-a" {
		t.Fatalf("want only pvc-a held, got %#v", left)
	}

	if !pendingIn(rcs, "pvc-a") {
		t.Errorf("pvc-a/s1, still held, is not answered as being deleted: rcs %#v", rcs)
	}

	if pendingIn(rcs, "pvc-b") {
		t.Errorf("pvc-b/s1 is gone but answered as still being deleted: rcs %#v", rcs)
	}
}
