// SPDX-License-Identifier: Apache-2.0

package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// takeCloneSnapshot plays the controller's shared take of the internal
// snapshot of clone: once it appears it names the Ready layer of
// seedTakenSnapshot and is marked SUCCESSFUL.
func takeCloneSnapshot(ctx context.Context, st *store.InMemory, clone, layerName string) {
	for ctx.Err() == nil {
		snap, err := st.Snapshots().Get(ctx, "pvc-q", cloneSnapshotName(clone))
		if err == nil {
			snap.Flags = append(snap.Flags, apiv1.SnapshotFlagSuccessful)
			snap.SharedLayers = []apiv1.SnapshotSharedLayer{{VolumeNumber: 0, Layer: layerName}}
			_ = st.Snapshots().Update(ctx, &snap)

			return
		}

		time.Sleep(5 * time.Millisecond)
	}
}

// S11: `rd clone` of a definition in a shared qcow2 pool takes a shared
// internal snapshot, restores the clone from its layer on the nodes of
// the source's replicas, and deletes the snapshot once the clone is
// made; the layer is the clone's dependency, not the snapshot.
func TestSharedClone(t *testing.T) {
	st := seedQcow2Definition(t, nil)
	layerName := seedTakenSnapshot(t, st, false)

	base, stop := startServerCustom(t, &Server{
		Addr: pickFreeAddr(t), Store: st, Client: newFakeRESTClient(t), Namespace: testRESTNamespace,
		SnapshotTakeWait: 5 * time.Second,
	})
	defer stop()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	go takeCloneSnapshot(ctx, st, "pvc-c", layerName)

	code, body := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/clone", `{"name":"pvc-c"}`)
	if code != http.StatusCreated {
		t.Fatalf("clone: %d %s", code, body)
	}

	vol, err := st.SharedVolumes().Get(t.Context(), store.SharedVolumeName("pvc-c", 0))
	if err != nil || len(vol.Spec.Chain) == 0 {
		t.Fatalf("clone volume: %+v, %v", vol.Spec, err)
	}

	if _, err := st.Resources().Get(t.Context(), "pvc-c", "n1"); err != nil {
		t.Fatalf("clone replica on the source's node: %v", err)
	}

	if _, err := st.Resources().Get(t.Context(), "pvc-c", "n2"); err == nil {
		t.Fatal("the clone was placed on a node the source has no replica on")
	}

	if _, err := st.Snapshots().Get(t.Context(), "pvc-q", cloneSnapshotName("pvc-c")); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("the internal snapshot outlived the clone: %v", err)
	}

	// linstor-csi's replay of a clone that is done answers it complete
	// and takes nothing again.
	code, body = sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/clone", `{"name":"pvc-c"}`)
	if code != http.StatusCreated || !strings.Contains(body, "completed on retry") {
		t.Fatalf("replay: %d %s", code, body)
	}

	if _, err := st.Snapshots().Get(t.Context(), "pvc-q", cloneSnapshotName("pvc-c")); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("the replay took a snapshot: %v", err)
	}
}

// S22, review r1 minor 9: a clone whose reference to the layer does not
// stand, the layer being removed, is rolled back and answered
// FAIL_IN_USE, as the restore door answers it, not 500.
func TestASharedCloneOfALayerBeingRemovedIsInUse(t *testing.T) {
	st := seedQcow2Definition(t, nil)
	layerName := seedTakenSnapshot(t, st, true)

	base, stop := startServerCustom(t, &Server{
		Addr: pickFreeAddr(t), Store: st, Client: newFakeRESTClient(t), Namespace: testRESTNamespace,
		SnapshotTakeWait: 5 * time.Second,
	})
	defer stop()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	go takeCloneSnapshot(ctx, st, "pvc-c", layerName)

	code, body := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/clone", `{"name":"pvc-c"}`)
	if code != http.StatusConflict || !hasInUse(body) {
		t.Fatalf("clone: %d %s", code, body)
	}

	if _, err := st.SharedVolumes().Get(t.Context(), store.SharedVolumeName("pvc-c", 0)); err == nil {
		t.Fatal("the refused clone kept its volume")
	}
}

// S11, S7: a clone of a shared volume attached on two nodes is refused
// FAIL_IN_USE and takes no snapshot; one whose take does not end in time
// is refused FAIL_IN_USE and keeps the snapshot for the retry.
func TestSharedCloneRefusals(t *testing.T) {
	attached := seedQcow2Definition(t, func(v *crdv1alpha1.SharedVolume) bool {
		v.Spec.Attach.Nodes = []string{"n1", "n2"}

		return true
	})

	base, stop := startServerWithStore(t, attached)
	defer stop()

	code, body := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/clone", `{"name":"pvc-c"}`)
	if code != http.StatusConflict || !strings.Contains(body, "live migration") || !hasInUse(body) {
		t.Fatalf("attached: %d %s", code, body)
	}

	if _, err := attached.Snapshots().Get(t.Context(), "pvc-q", cloneSnapshotName("pvc-c")); err == nil {
		t.Fatal("a refused clone took a snapshot")
	}

	detached := seedQcow2Definition(t, nil)

	base2, stop2 := startServerWithStore(t, detached)
	defer stop2()

	code, body = sharedCall(t, http.MethodPost, base2+"/v1/resource-definitions/pvc-q/clone", `{"name":"pvc-c"}`)
	if code != http.StatusConflict || !strings.Contains(body, "not taken yet") || !hasInUse(body) {
		t.Fatalf("not taken: %d %s", code, body)
	}

	snap, err := detached.Snapshots().Get(t.Context(), "pvc-q", cloneSnapshotName("pvc-c"))
	if err != nil || snap.SharedSpaceID != "san-a" || len(snap.Nodes) != 0 {
		t.Fatalf("the internal snapshot: %+v, %v", snap, err)
	}

	// The take ends; the retry reuses the snapshot, which records no
	// nodes by design, and makes the clone.
	layerName := seedTakenSnapshot(t, detached, false)
	takeCloneSnapshot(t.Context(), detached, "pvc-c", layerName)

	code, body = sharedCall(t, http.MethodPost, base2+"/v1/resource-definitions/pvc-q/clone", `{"name":"pvc-c"}`)
	if code != http.StatusCreated {
		t.Fatalf("retry: %d %s", code, body)
	}
}

// hasInUse reports whether a clone answer carries FAIL_IN_USE, in either
// of the clone's envelopes.
func hasInUse(body string) bool {
	var rcs []apiv1.APICallRc
	if json.Unmarshal([]byte(body), &rcs) == nil {
		for _, rc := range rcs {
			if rc.RetCode&apiCallRcFailInUse == apiCallRcFailInUse {
				return true
			}
		}
	}

	var started struct {
		Messages []apiv1.APICallRc `json:"messages"`
	}

	if json.Unmarshal([]byte(body), &started) == nil {
		for _, rc := range started.Messages {
			if rc.RetCode&apiCallRcFailInUse == apiCallRcFailInUse {
				return true
			}
		}
	}

	return false
}
