// SPDX-License-Identifier: Apache-2.0

package attacher_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/attacher"
)

// apiLatency is the round trip of one API call in the chain test: a
// busy API server answers in tens of milliseconds.
const apiLatency = 20 * time.Millisecond

// slowAPI makes every call to the API server take apiLatency and counts
// the calls.
func slowAPI(cli client.Client, calls *atomic.Int64) client.Client {
	wait := func() {
		calls.Add(1)
		time.Sleep(apiLatency)
	}

	return interceptor.NewClient(cli.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			wait()

			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			wait()

			return c.List(ctx, list, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			wait()

			return c.Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			wait()

			return c.Patch(ctx, obj, patch, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object,
			opts ...client.SubResourceUpdateOption,
		) error {
			wait()

			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch,
			opts ...client.SubResourcePatchOption,
		) error {
			wait()

			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	})
}

// step is one link of the chain and what it cost.
type step struct {
	name  string
	took  time.Duration
	calls int64
}

// docs/shared-lun-qcow2.md 9.3: the whole takeover, from a request
// waiting on B to B's image daemon, driven the way the watches drive it
// (each party acts on the write before, not on a period), with every
// API call taking apiLatency. The test records each link and fails if
// the chain grows past its budget of round trips.
func TestHandoverChainWithAPILatency(t *testing.T) {
	t.Parallel()

	e, fa := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self, other}, WriterNode: self})

	err := e.cli.Create(t.Context(), &crdv1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: "san." + other},
		Spec: crdv1alpha1.StoragePoolSpec{
			NodeName: other, PoolName: "san", ProviderKind: "SHARED_LVM", SharedSpaceID: "san-a",
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	fb := &fakeThin{e: e, node: other}
	attB := &attacher.Attacher{Node: other, Client: e.cli, Reader: e.cli, LVM: e.lvm, Devices: devices{}, Thin: fb, Log: logr.Discard()}
	syncNode := func(att *attacher.Attacher, node string) {
		t.Helper()

		_, err := att.Sync(t.Context(), e.replica(t, node))
		if err != nil {
			t.Fatalf("sync %s: %v", node, err)
		}
	}

	// A serves, B stands by.
	syncNode(e.att, self)
	syncNode(attB, other)

	if fa.imageOpen == nil || !fb.standby {
		t.Fatalf("start: A image %v, B standby %v", fa.imageOpen, fb.standby)
	}

	var calls atomic.Int64

	slow := slowAPI(e.cli, &calls)
	e.att.Client, e.att.Reader = slow, slow
	attB.Client, attB.Reader = slow, slow

	var steps []step

	link := func(name string, do func()) {
		t.Helper()

		before, start := calls.Load(), time.Now()

		do()
		steps = append(steps, step{name: name, took: time.Since(start), calls: calls.Load() - before})
	}

	start := time.Now()

	// The guest's request waits on B; the qsd pod says so at once.
	fb.waiting = true

	link("B reports waiting", func() { syncNode(attB, other) })
	link("A gives the image up", func() { syncNode(e.att, self) })
	link("the controller moves the writer", func() { moveWriter(t, slow) })
	link("B takes the image", func() { syncNode(attB, other) })

	total := time.Since(start)

	repA, repB := sharedOf(e.replica(t, self)), sharedOf(e.replica(t, other))
	if repA.ImageOpenEpoch != nil || repB.ImageOpenEpoch == nil || *repB.ImageOpenEpoch != 4 || fb.standby {
		t.Fatalf("end: A %+v, B %+v", repA, repB)
	}

	var all int64

	for _, s := range steps {
		all += s.calls
		t.Logf("%-32s %3d calls %8s", s.name, s.calls, s.took.Round(time.Millisecond))
	}

	t.Logf("%-32s %3d calls %8s (API %s per call)", "total", all, total.Round(time.Millisecond), apiLatency)

	// The budget: the round trips the chain makes today, the read of
	// the space's registration before a mapping (D50) included. More is
	// a regression of T; fewer, update the budget and 9.3.
	const budget = 26
	if all > budget {
		t.Fatalf("%d API calls on the takeover path, budget %d", all, budget)
	}
}

// moveWriter is the controller's pass: read the volume and the reports,
// write the move.
func moveWriter(t *testing.T, cli client.Client) {
	t.Helper()

	ctx := t.Context()

	var vol crdv1alpha1.SharedVolume

	err := cli.Get(ctx, client.ObjectKey{Name: volKey}, &vol)
	if err != nil {
		t.Fatal(err)
	}

	var list crdv1alpha1.ResourceList

	err = cli.List(ctx, &list)
	if err != nil {
		t.Fatal(err)
	}

	reports := attach.Reports{}

	for i := range list.Items {
		res := &list.Items[i]
		rep := attach.Report{Node: res.Spec.NodeName, Online: true, Present: true, NodeExists: true}

		if len(res.Status.Shared) > 0 {
			rep.Shared = &res.Status.Shared[0]
		}

		reports[res.Spec.NodeName] = rep
	}

	change := attach.MoveWriter(&vol, reports)
	if !change.Changed {
		t.Fatalf("no move: attach %+v, reports %+v", vol.Spec.Attach, list.Items)
	}

	vol.Spec.Attach = change.Attach

	err = cli.Update(ctx, &vol)
	if err != nil {
		t.Fatal(err)
	}
}
