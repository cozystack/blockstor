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
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/poollost"
	"github.com/cozystack/blockstor/pkg/poollost/poollosttest"
	"github.com/cozystack/blockstor/pkg/store"
)

// lostFixture is a store with node n1 and its LVM pool lvm, a replica in
// it, and a satellite that answers probes with answer.
type lostFixture struct {
	st     *store.InMemory
	events *eventLog
	srv    *Server
}

// recordedEvent is one Event an eventLog was given.
type recordedEvent struct {
	regarding               runtime.Object
	eventtype, reason, note string
}

// eventLog is an EventRecorder that keeps every Event.
type eventLog struct {
	mu     sync.Mutex
	events []recordedEvent
}

func (l *eventLog) Eventf(regarding, _ runtime.Object, eventtype, reason, _, note string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.events = append(l.events, recordedEvent{
		regarding: regarding, eventtype: eventtype, reason: reason, note: fmt.Sprintf(note, args...),
	})
}

func (l *eventLog) all() []recordedEvent {
	l.mu.Lock()
	defer l.mu.Unlock()

	return slices.Clone(l.events)
}

func newLostFixture(t *testing.T, online bool, answer func(apiv1.StoragePool) *apiv1.PoolProbe) *lostFixture {
	t.Helper()

	st := store.NewInMemory()
	ctx := t.Context()

	for _, node := range []string{"n1", "n2", "n3"} {
		if err := st.Nodes().Create(ctx, &apiv1.Node{Name: node}); err != nil {
			t.Fatal(err)
		}

		if online || node != "n1" {
			if err := st.Nodes().SetConnectionStatus(ctx, node, apiv1.NodeTypeOnline); err != nil {
				t.Fatal(err)
			}
		}
	}

	err := st.StoragePools().Create(ctx, &apiv1.StoragePool{
		NodeName: "n1", StoragePoolName: "lvm", ProviderKind: apiv1.StoragePoolKindLVM,
		Props: map[string]string{"StorDriver/LvmVg": "vg"},
	})
	if err != nil {
		t.Fatal(err)
	}

	if answer != nil {
		st.SetPoolProber(func(pool apiv1.StoragePool, token string) *apiv1.PoolProbe {
			probe := answer(pool)
			if probe != nil {
				probe.Token, probe.ObservedAt = token, time.Now()
			}

			return probe
		})
	}

	scheme := runtime.NewScheme()
	if err := crdv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	// The pool's object in the API, which the Event regards.
	cli := fake.NewClientBuilder().WithScheme(scheme).WithObjects(&crdv1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: poollost.ObjectName("n1", "lvm"), UID: "uid-n1-lvm"},
	}).Build()
	events := &eventLog{}

	// The controller decides the requests the call writes.
	poollosttest.Serve(t, &poollost.Decider{Store: st, Client: cli, Events: events, ProbeWait: 300 * time.Millisecond})

	return &lostFixture{st: st, events: events, srv: &Server{Store: st, Client: cli, LostAnswerWait: 10 * time.Second}}
}

func (f *lostFixture) call(t *testing.T, method, node, pool string) (int, []apiv1.APICallRc) {
	t.Helper()

	req := httptest.NewRequestWithContext(t.Context(), method, "/v1/nodes/"+node+"/storage-pools/"+pool+"/lost", nil)
	req.SetPathValue("node", node)
	req.SetPathValue("pool", pool)

	rec := httptest.NewRecorder()
	f.srv.handleStoragePoolLost(rec, req)

	var rcs []apiv1.APICallRc
	if err := json.Unmarshal(rec.Body.Bytes(), &rcs); err != nil || len(rcs) == 0 {
		t.Fatalf("answer %d %q: %v", rec.Code, rec.Body.String(), err)
	}

	return rec.Code, rcs
}

func (f *lostFixture) pool(t *testing.T, node, pool string) apiv1.StoragePool {
	t.Helper()

	sp, err := f.st.StoragePools().Get(t.Context(), node, pool)
	if err != nil {
		t.Fatal(err)
	}

	return sp
}

func (f *lostFixture) eventCount(t *testing.T) int {
	t.Helper()

	list := f.events.all()
	for _, ev := range list {
		if ev.reason != poollost.EventReason || ev.eventtype != "Warning" {
			t.Fatalf("event %+v", ev)
		}
	}

	return len(list)
}

func gone(apiv1.StoragePool) *apiv1.PoolProbe { return &apiv1.PoolProbe{} }

// docs/storage-pool-lost.md 4.4: every refusal of a local pool leaves
// the pool as it is, and the answer says why.
func TestSPLostRefusesALocalPool(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		online bool
		answer func(apiv1.StoragePool) *apiv1.PoolProbe
		want   string
	}{
		"node not online": {false, gone, "not ONLINE"},
		"no answer":       {true, nil, "no probe answer"},
		"backing present": {true, func(apiv1.StoragePool) *apiv1.PoolProbe {
			return &apiv1.PoolProbe{BackingPresent: true}
		}, "is there"},
		"disk attached": {true, func(apiv1.StoragePool) *apiv1.PoolProbe {
			return &apiv1.PoolProbe{Active: []string{"DRBD volume r1/0 is UpToDate"}}
		}, "r1/0 is UpToDate"},
		"device left": {true, func(apiv1.StoragePool) *apiv1.PoolProbe {
			return &apiv1.PoolProbe{Active: []string{"device-mapper device vg-r1_00000"}}
		}, "vg-r1_00000"},
		"unknown": {true, func(apiv1.StoragePool) *apiv1.PoolProbe {
			return &apiv1.PoolProbe{Unknown: "vgs did not return"}
		}, "vgs did not return"},
		"a read hangs": {true, func(apiv1.StoragePool) *apiv1.PoolProbe {
			return &apiv1.PoolProbe{Unknown: crdv1alpha1.ProbeHangs + "the probe has not returned within 25s"}
		}, "a read of the storage hangs on n1/lvm"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newLostFixture(t, tc.online, tc.answer)

			code, rcs := f.call(t, http.MethodDelete, "n1", "lvm")
			if code != http.StatusConflict || rcs[0].RetCode&apiCallRcError == 0 {
				t.Fatalf("answer %d %+v", code, rcs)
			}

			if text := rcs[0].Message + " " + rcs[0].Cause; !strings.Contains(text, tc.want) {
				t.Fatalf("answer %q does not say %q", text, tc.want)
			}

			if sp := f.pool(t, "n1", "lvm"); sp.Lost != nil || sp.State == "Faulty" {
				t.Fatalf("a refused call marked the pool: %+v", sp.Lost)
			}

			if n := f.eventCount(t); n != 0 {
				t.Fatalf("%d events for a refused call", n)
			}
		})
	}
}

// A device-mapper device left behind, as after DRBD detached by itself,
// refuses the call with the exact command and the node to run it on;
// nothing removes it for the operator.
func TestSPLostNamesTheCommandForALeftoverDevice(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		active []string
		want   []string
	}{
		"device alone": {
			[]string{"device-mapper device vg_lloc-lt1_00000"},
			[]string{"on node n1 run `dmsetup remove vg_lloc-lt1_00000`"},
		},
		"two devices": {
			[]string{"device-mapper device vg-a_00000", "device-mapper device vg-b_00000"},
			[]string{"`dmsetup remove vg-a_00000`, then `dmsetup remove vg-b_00000`"},
		},
		"with a disk attached": {
			[]string{"DRBD volume r1/0 is UpToDate", "device-mapper device vg-r1_00000"},
			[]string{"detach the DRBD volumes", "on node n1 run `dmsetup remove vg-r1_00000`"},
		},
		"disk only": {
			[]string{"DRBD volume r1/0 is UpToDate"},
			[]string{"detach the DRBD volumes and remove the devices of the pool on node n1"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newLostFixture(t, true, func(apiv1.StoragePool) *apiv1.PoolProbe {
				return &apiv1.PoolProbe{Active: tc.active}
			})

			code, rcs := f.call(t, http.MethodDelete, "n1", "lvm")
			if code != http.StatusConflict {
				t.Fatalf("answer %d %+v", code, rcs)
			}

			for _, want := range tc.want {
				if !strings.Contains(rcs[0].Correc, want) {
					t.Fatalf("correction %q does not say %q", rcs[0].Correc, want)
				}
			}

			if tc.active[0] == "DRBD volume r1/0 is UpToDate" && len(tc.active) == 1 && strings.Contains(rcs[0].Correc, "dmsetup") {
				t.Fatalf("correction %q names a command for no device", rcs[0].Correc)
			}

			if sp := f.pool(t, "n1", "lvm"); sp.Lost != nil {
				t.Fatalf("a refused call marked the pool: %+v", sp.Lost)
			}
		})
	}
}

// 4.1, 4.5: a pool whose backing is gone and of which nothing is active
// is marked lost, with one Warning Event, and nothing else changes: the
// replica in it stays for the normal deletion. A second call answers
// success with an info entry and keeps the first record.
func TestSPLostMarksALocalPoolAndIsIdempotent(t *testing.T) {
	t.Parallel()

	f := newLostFixture(t, true, gone)
	ctx := t.Context()

	if err := f.st.Resources().Create(ctx, &apiv1.Resource{
		Name: "r1", NodeName: "n1", Props: map[string]string{"StorPoolName": "lvm"},
	}); err != nil {
		t.Fatal(err)
	}

	code, rcs := f.call(t, http.MethodDelete, "n1", "lvm")
	if code != http.StatusOK || rcs[0].RetCode&maskInfo == 0 || !strings.Contains(rcs[0].Message, "declared lost") {
		t.Fatalf("answer %d %+v", code, rcs)
	}

	sp := f.pool(t, "n1", "lvm")
	if sp.Lost == nil || sp.Lost.Pool != "n1/lvm" || sp.Lost.Requester == "" || sp.State != "Faulty" {
		t.Fatalf("pool %+v %q", sp.Lost, sp.State)
	}

	if _, err := f.st.Resources().Get(ctx, "r1", "n1"); err != nil {
		t.Fatalf("the call touched the replica: %v", err)
	}

	if n := f.eventCount(t); n != 1 {
		t.Fatalf("%d events, want 1", n)
	}

	if strings.Contains(rcs[0].Correc, "StorageClass") || strings.Contains(f.events.all()[0].note, "StorageClass") {
		t.Fatalf("a local pool's answer speaks of storage classes: %q", rcs[0].Correc)
	}

	// The Event regards the pool's object in the API, UID included, as
	// every blockstor Event does.
	if obj, ok := f.events.all()[0].regarding.(*crdv1alpha1.StoragePool); !ok || obj.UID != "uid-n1-lvm" {
		t.Fatalf("regarding %+v", f.events.all()[0].regarding)
	}

	first := sp.Lost.At

	code, rcs = f.call(t, http.MethodPost, "n1", "lvm")
	if code != http.StatusOK || rcs[0].RetCode&maskInfo == 0 || !strings.Contains(rcs[0].Message, "lost already") {
		t.Fatalf("second answer %d %+v", code, rcs)
	}

	if sp = f.pool(t, "n1", "lvm"); !sp.Lost.At.Equal(first) {
		t.Fatalf("the second call changed the record: %v != %v", sp.Lost.At, first)
	}

	if n := f.eventCount(t); n != 1 {
		t.Fatalf("%d events after the second call, want 1", n)
	}
}

// sharedLostFixture is a space san-a of three members, n1 to n3, each
// with a pool san of it.
func sharedLostFixture(t *testing.T, answer func(apiv1.StoragePool) *apiv1.PoolProbe, fenced string) *lostFixture {
	t.Helper()

	f := newLostFixture(t, true, answer)
	ctx := t.Context()

	var members []crdv1alpha1.SharedSpaceMember
	if fenced != "" {
		members = []crdv1alpha1.SharedSpaceMember{{Node: fenced, Fenced: true}}
	}

	if err := f.st.SharedSpaces().Create(ctx, &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
		Spec:       crdv1alpha1.SharedSpaceSpec{VGName: "san_a", Members: members},
		Status:     crdv1alpha1.SharedSpaceStatus{VGUUID: "vg-uuid", PVUUIDs: []string{"pv"}},
	}); err != nil {
		t.Fatal(err)
	}

	for _, node := range []string{"n1", "n2", "n3"} {
		if err := f.st.StoragePools().Create(ctx, &apiv1.StoragePool{
			NodeName: node, StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM,
			SharedSpaceID: "san-a", Props: map[string]string{"StorDriver/LvmVg": "san_a"},
		}); err != nil {
			t.Fatal(err)
		}
	}

	return f
}

// 4.2, 4.4: every refusal of a shared pool leaves the space and its
// pools as they are and names the node.
func TestSPLostRefusesASharedPool(t *testing.T) {
	t.Parallel()

	sees := func(node string) func(apiv1.StoragePool) *apiv1.PoolProbe {
		return func(pool apiv1.StoragePool) *apiv1.PoolProbe {
			return &apiv1.PoolProbe{BackingPresent: pool.NodeName == node, VGUUID: "vg-uuid"}
		}
	}

	for name, tc := range map[string]struct {
		answer  func(apiv1.StoragePool) *apiv1.PoolProbe
		offline string
		mapped  bool
		want    string
	}{
		"a member sees the VG": {answer: sees("n2"), want: "node n2 sees the volume group"},
		"a member hangs": {answer: func(pool apiv1.StoragePool) *apiv1.PoolProbe {
			if pool.NodeName == "n3" {
				return &apiv1.PoolProbe{Unknown: "the PV label read of [/dev/sdb] did not return"}
			}

			return &apiv1.PoolProbe{}
		}, want: "node n3 could not tell"},
		"a member's label read hangs": {answer: func(pool apiv1.StoragePool) *apiv1.PoolProbe {
			if pool.NodeName == "n3" {
				return &apiv1.PoolProbe{Unknown: crdv1alpha1.ProbeHangs + "the PV label read of [/dev/sdb] did not return"}
			}

			return &apiv1.PoolProbe{}
		}, want: "a read of the LUN of shared space san-a hangs on node n3"},
		"a member does not answer": {answer: func(pool apiv1.StoragePool) *apiv1.PoolProbe {
			if pool.NodeName == "n2" {
				return nil
			}

			return &apiv1.PoolProbe{}
		}, want: "n2/san"},
		"an offline member maps a volume": {answer: gone, offline: "n3", mapped: true, want: "out-of-service"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := sharedLostFixture(t, tc.answer, "")
			markOffline(t, f, tc.offline, tc.mapped)

			code, rcs := f.call(t, http.MethodDelete, "n1", "san")
			if code != http.StatusConflict {
				t.Fatalf("answer %d %+v", code, rcs)
			}

			if text := rcs[0].Message + " " + rcs[0].Correc; !strings.Contains(text, tc.want) {
				t.Fatalf("answer %q does not say %q", text, tc.want)
			}

			space, _ := f.st.SharedSpaces().Get(t.Context(), "san-a")
			if space.Spec.Lost != nil || f.pool(t, "n2", "san").Lost != nil {
				t.Fatal("a refused call marked the space")
			}
		})
	}
}

func markOffline(t *testing.T, f *lostFixture, node string, mapped bool) {
	t.Helper()

	if node == "" {
		return
	}

	ctx := t.Context()

	if err := f.st.Nodes().SetConnectionStatus(ctx, node, "OFFLINE"); err != nil {
		t.Fatal(err)
	}

	if mapped {
		if err := f.st.SharedVolumes().Create(ctx, &crdv1alpha1.SharedVolume{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc1-0"},
			Spec: crdv1alpha1.SharedVolumeSpec{
				SharedSpaceID: "san-a", ResourceDefinition: "pvc1",
				Attach: crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{node}},
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// 4.2: a space whose online members all see no VG with its UUID is
// declared lost, with every pool of it; a fenced offline member with a
// mapping does not count, and the call on another pool of the lost
// space answers success with an info entry.
func TestSPLostMarksASharedSpaceAndAllItsPools(t *testing.T) {
	t.Parallel()

	f := sharedLostFixture(t, gone, "n3")
	markOffline(t, f, "n3", true)

	code, rcs := f.call(t, http.MethodDelete, "n1", "san")
	if code != http.StatusOK || !strings.Contains(rcs[0].Message, "shared space san-a") {
		t.Fatalf("answer %d %+v", code, rcs)
	}

	// A storage class of docs/shared-lun.md D26 names the space, not the
	// pool: the answer and every Event say it is to be created again.
	const classes = "allowRemoteVolumeAccess names shared-space.blockstor.org/san-a"
	if !strings.Contains(rcs[0].Correc, classes) {
		t.Fatalf("the correction does not name the storage classes: %q", rcs[0].Correc)
	}

	for _, ev := range f.events.all() {
		if !strings.Contains(ev.note, classes) || !strings.Contains(ev.note, "probe answers:") {
			t.Fatalf("event %q", ev.note)
		}
	}

	space, err := f.st.SharedSpaces().Get(t.Context(), "san-a")
	if err != nil || space.Spec.Lost == nil || space.Spec.Lost.Pool != "n1/san" {
		t.Fatalf("space %+v %v", space.Spec.Lost, err)
	}

	for _, node := range []string{"n1", "n2", "n3"} {
		if sp := f.pool(t, node, "san"); sp.Lost == nil || sp.State != "Faulty" {
			t.Fatalf("pool %s/san %+v", node, sp.Lost)
		}
	}

	if n := f.eventCount(t); n != 3 {
		t.Fatalf("%d events, want one per pool", n)
	}

	code, rcs = f.call(t, http.MethodDelete, "n2", "san")
	if code != http.StatusOK || !strings.Contains(rcs[0].Message, "lost already") {
		t.Fatalf("second answer %d %+v", code, rcs)
	}
}

// Scenario S2 on the stand: `sp lost` called seconds into a LUN that
// hangs. One satellite answers that the label read hangs, another is
// still waiting on the same LUN when the call's wait runs out. The
// refusal says that a read of the storage hangs and what to wait for,
// and still names the pools that did not answer; it does not send the
// operator to look for satellites that do not run.
func TestSPLostSaysTheStorageHangsWhenAnswersAreLate(t *testing.T) {
	t.Parallel()

	f := sharedLostFixture(t, func(pool apiv1.StoragePool) *apiv1.PoolProbe {
		switch pool.NodeName {
		case "n1":
			return &apiv1.PoolProbe{Unknown: crdv1alpha1.ProbeHangs + "the PV label read of [/dev/sdg] did not return"}
		case "n2":
			return nil
		default:
			return &apiv1.PoolProbe{}
		}
	}, "")

	code, rcs := f.call(t, http.MethodDelete, "n1", "san")
	if code != http.StatusConflict || len(rcs) == 0 {
		t.Fatalf("answer %d %+v", code, rcs)
	}

	rc := rcs[0]
	for what, want := range map[string]string{
		"message":    "a read of the storage hangs on n1/san",
		"late pools": "no probe answer within 300ms from n2/san",
		"cause":      "the PV label read of [/dev/sdg] did not return",
		"correction": "wait until the kernel fails the I/O to the device",
	} {
		if text := rc.Message + " | " + rc.Cause + " | " + rc.Correc; !strings.Contains(text, want) {
			t.Errorf("the %s: %q does not say %q", what, text, want)
		}
	}

	if strings.Contains(rc.Correc, "satellites") || strings.Contains(rc.Cause, crdv1alpha1.ProbeHangs) {
		t.Errorf("the refusal points elsewhere: %+v", rc)
	}
}

// 4.4: only an answer to this call's token counts; an answer the pool
// kept from an earlier probe is a report taken before the call.
func TestSPLostDoesNotDecideOnAnEarlierAnswer(t *testing.T) {
	t.Parallel()

	f := newLostFixture(t, true, nil)

	err := f.st.StoragePools().PatchStoragePoolSpec(t.Context(), "n1", "lvm", func(sp *apiv1.StoragePool) error {
		sp.Probe = &apiv1.PoolProbe{Token: "earlier", ObservedAt: time.Now().Add(-time.Hour)}

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	code, rcs := f.call(t, http.MethodDelete, "n1", "lvm")
	if code != http.StatusConflict || !strings.Contains(rcs[0].Message, "no probe answer") {
		t.Fatalf("answer %d %+v", code, rcs)
	}
}

// docs/storage-pool-lost.md 4.6: without a client certificate the record
// names the connection, and a client's hint only as client-supplied and
// unverified, stripped and bounded; with a certificate the hint is ignored.
func TestSPLostRecordsTheRequesterHintAsUnverified(t *testing.T) {
	t.Parallel()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/", nil)
	req.RemoteAddr = "127.0.0.1:5000"
	req.Header.Set(apiv1.HeaderRequesterHint, "kube port-forward, kubeconfig user \"alice\"\x1b[31m"+strings.Repeat("x", 300))

	got := requester(req)

	want := "unauthenticated client at 127.0.0.1:5000 (client-supplied, unverified: kube port-forward, kubeconfig user \"alice\"[31m"
	if !strings.HasPrefix(got, want) || strings.ContainsRune(got, '\x1b') || len(got) > len(want)+maxRequesterHint {
		t.Fatalf("requester %q", got)
	}

	req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{{Subject: pkix.Name{CommonName: "ops"}}}}
	if got := requester(req); got != "CN=ops" {
		t.Fatalf("with a certificate: %q", got)
	}
}

// The answer names the pool as the store spells it, as every other
// answer of the REST layer does, whatever case the caller typed.
func TestSPLostNamesThePoolAsTheStoreSpellsIt(t *testing.T) {
	t.Parallel()

	f := newLostFixture(t, true, gone)

	code, rcs := f.call(t, http.MethodDelete, "N1", "LVM")
	if code != http.StatusOK || rcs[0].ObjRefs["Node"] != "n1" || rcs[0].ObjRefs["StorPool"] != "lvm" {
		t.Fatalf("answer %d %+v", code, rcs)
	}
}
