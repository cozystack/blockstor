// SPDX-License-Identifier: Apache-2.0

package controllers_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/satellite/controllers"
)

var errPodDown = errors.New("qsd pod down")

// feed answers each Changes call from its queue: a counter, or an error.
type feed struct {
	answers chan any
}

func (f *feed) Changes(ctx context.Context, _ uint64) (uint64, error) {
	select {
	case <-ctx.Done():
		return 0, fmt.Errorf("feed: %w", ctx.Err())
	case a := <-f.answers:
		if err, ok := a.(error); ok {
			return 0, err
		}

		n, _ := a.(uint64)

		return n, nil
	}
}

// docs/shared-lun-qcow2.md 9.3: a change in the qsd pod wakes this
// node's replicas of shared pools at once, and nothing else; the feed
// survives the pod not answering.
func TestFollowQSDWakesTheSharedReplicas(t *testing.T) {
	t.Parallel()

	pool := func(node, name, kind string) *blockstoriov1alpha1.StoragePool {
		return &blockstoriov1alpha1.StoragePool{
			ObjectMeta: metav1.ObjectMeta{Name: name + "." + node},
			Spec:       blockstoriov1alpha1.StoragePoolSpec{NodeName: node, PoolName: name, ProviderKind: kind},
		}
	}
	replica := func(rd, node, sp string) *blockstoriov1alpha1.Resource {
		return &blockstoriov1alpha1.Resource{
			ObjectMeta: metav1.ObjectMeta{Name: rd + "." + node},
			Spec:       blockstoriov1alpha1.ResourceSpec{ResourceDefinitionName: rd, NodeName: node, StoragePool: sp},
		}
	}

	cli := fake.NewClientBuilder().WithScheme(newStoragePoolScheme(t)).WithObjects(
		pool("n1", "san", "SHARED_LVM_QCOW2"), pool("n1", "local", "LVM"), pool("n2", "san", "SHARED_LVM_QCOW2"),
		replica("pvc-q", "n1", "san"), replica("pvc-l", "n1", "local"), replica("pvc-q", "n2", "san"),
	).Build()

	rec := &controllers.ResourceReconciler{Client: cli, Config: controllers.Config{NodeName: "n1"}}
	src := &feed{answers: make(chan any, 4)}
	trigger := make(chan event.GenericEvent, 8)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	go rec.FollowQSD(ctx, src, trigger)

	src.answers <- errPodDown

	src.answers <- uint64(1)

	select {
	case ev := <-trigger:
		if ev.Object.GetName() != "pvc-q.n1" {
			t.Fatalf("woke %s", ev.Object.GetName())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no wake after a change")
	}

	// The same counter again is the poll's bound, not a change.
	src.answers <- uint64(1)

	select {
	case ev := <-trigger:
		t.Fatalf("woke %s without a change", ev.Object.GetName())
	case <-time.After(200 * time.Millisecond):
	}
}
