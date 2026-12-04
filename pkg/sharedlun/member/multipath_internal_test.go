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

package member

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/internal/lagcache"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
)

const lvName = "pvc-1_00000"

// newMultipathWorld is newRegWorld with node-b on a multipath map of the
// paths sdc and sdd, registered on both, with an LV mapped, and node-a
// registered and holding the reservation.
func newMultipathWorld(t *testing.T) *regWorld {
	t.Helper()

	w := newRegWorld(t, 1, nil)
	w.runner.Swept.Mark("san-a")
	w.target.Multipath = map[string][]string{node: {"sdc", "sdd"}}

	a, err := w.target.Opener("node-a").Open("")
	if err != nil {
		t.Fatal(err)
	}

	ka := reservation.Key("node-a", 1)

	for _, step := range []error{a.Register(0, ka), a.Reserve(ka), w.register(t)} {
		if step != nil {
			t.Fatal(step)
		}
	}

	if e := w.entry(t); e.State != crdv1alpha1.SharedSpaceNodeRegistered {
		t.Fatalf("want node-b registered, got %+v", e)
	}

	w.mapLV(t, lvName, false)

	return w
}

// lagging gives the runner a cache that lags behind the API server, and
// the API server as its direct reader.
func (w *regWorld) lagging(t *testing.T) *lagcache.Client {
	t.Helper()

	lag := lagcache.New(w.cli)
	w.runner.Client, w.runner.Reader = lag, w.cli

	return lag
}

// setDevice writes node-b's device report in the API server.
func (w *regWorld) setDevice(t *testing.T, device crdv1alpha1.SharedSpaceNodeDevice) {
	t.Helper()

	var spc crdv1alpha1.SharedSpace

	err := w.cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &spc)
	if err == nil {
		for i := range spc.Status.Reservations.Nodes {
			if spc.Status.Reservations.Nodes[i].Node == node {
				spc.Status.Reservations.Nodes[i].Device = device
			}
		}

		err = w.cli.Status().Update(t.Context(), &spc)
	}

	if err != nil {
		t.Fatal(err)
	}
}

// m1 of review r6: the device report is compared on a direct read and
// kept from the stored entry, so a stale cache neither skips the report
// nor writes an old one back.
func TestTheDeviceReportIsNotTakenFromTheCache(t *testing.T) {
	t.Parallel()

	spc := &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "san-a"}}

	// The cache still says Multipath; the API server says SinglePath.
	w := newMultipathWorld(t)
	lag := w.lagging(t)

	err := lag.Freeze(t.Context(), spc)
	if err != nil {
		t.Fatal(err)
	}

	w.setDevice(t, crdv1alpha1.SharedSpaceNodeSinglePath)

	err = w.register(t)
	if err != nil || w.entry(t).Device != crdv1alpha1.SharedSpaceNodeMultipath {
		t.Fatalf("the report must be compared on a direct read: %v %+v", err, w.entry(t))
	}

	// The cache says SinglePath; the API server says Multipath: a state
	// change keeps the stored report.
	lag.Thaw()
	w.setDevice(t, crdv1alpha1.SharedSpaceNodeSinglePath)

	err = lag.Freeze(t.Context(), spc)
	if err != nil {
		t.Fatal(err)
	}

	w.setDevice(t, crdv1alpha1.SharedSpaceNodeMultipath)

	member := crdv1alpha1.SharedSpaceMember{Node: node, KeyEpoch: 1}

	err = w.runner.writeEntry(t.Context(), "san-a", member, crdv1alpha1.SharedSpaceNodeUnregistered, "test")
	if err != nil || w.entry(t).Device != crdv1alpha1.SharedSpaceNodeMultipath {
		t.Fatalf("a state change must keep the stored report: %v %+v", err, w.entry(t))
	}
}

// M1 of review r6: a node on a multipath map reports its command bound
// with its device, and an unknown bound as none.
func TestTheCommandBoundIsReported(t *testing.T) {
	t.Parallel()

	w := newMultipathWorld(t)
	w.target.PathBound = map[string]time.Duration{node: 160 * time.Second}

	err := w.register(t)
	if err != nil || w.entry(t).PathCommandBoundSeconds != 160 {
		t.Fatalf("want the bound reported, got %v %+v", err, w.entry(t))
	}

	w.target.PathBound = nil

	err = w.register(t)
	if err != nil || w.entry(t).PathCommandBoundSeconds != 0 {
		t.Fatalf("want an unknown bound reported as none, got %v %+v", err, w.entry(t))
	}
}

// m1 of review r7: a path is added only when the bound in the entry
// covers the map as it is now. A path that joins with a longer recovery
// is reported first and added on the pass after.
func TestAPathIsAddedOnlyUnderAReportedBound(t *testing.T) {
	t.Parallel()

	w := newMultipathWorld(t)
	w.target.PathBound = map[string]time.Duration{node: 60 * time.Second}

	err := w.register(t)
	if err != nil || w.entry(t).PathCommandBoundSeconds != 60 {
		t.Fatalf("want the bound reported, got %v %+v", err, w.entry(t))
	}

	w.target.ReloginPath(node, "sdd")
	w.target.PathBound[node] = 135*time.Second + time.Millisecond

	err = w.register(t)
	if !errors.Is(err, errBoundNotReported) || w.pathKey("sdd") {
		t.Fatalf("a path must not be added under a shorter reported bound: %v", err)
	}

	if got := w.entry(t).PathCommandBoundSeconds; got != 136 {
		t.Fatalf("want the new bound reported, rounded up, got %d", got)
	}

	err = w.register(t)
	if err != nil || !w.pathKey("sdd") || !w.active(t, lvName) {
		t.Fatalf("want the path added on the pass after the report, got %v", err)
	}

	// A known bound under an unknown report, and the other way round, are
	// not covered; both unknown is (SettleUnknown).
	for _, c := range []struct {
		reported, current int32
		want              bool
	}{{0, 0, true}, {0, 60, false}, {60, 0, false}, {59, 60, false}, {60, 60, true}, {61, 60, true}} {
		if got := boundCovers(c.reported, c.current); got != c.want {
			t.Errorf("boundCovers(%d, %d) = %v, want %v", c.reported, c.current, got, c.want)
		}
	}
}

func (w *regWorld) pathKey(path string) bool {
	k, ok := w.target.RegisteredPath(node, path)

	return ok && k == reservation.Key(node, 1)
}

// D52: a path that came back without the key (a new session) gets it on
// the next pass while another path holds it; nothing is lost or killed.
func TestAPathThatCameBackIsRegistered(t *testing.T) {
	t.Parallel()

	w := newMultipathWorld(t)
	if !w.pathKey("sdc") || !w.pathKey("sdd") {
		t.Fatal("a fresh registration must register every live path")
	}

	w.target.ReloginPath(node, "sdd")

	err := w.register(t)
	if err != nil {
		t.Fatal(err)
	}

	if !w.pathKey("sdd") || w.entry(t).State != crdv1alpha1.SharedSpaceNodeRegistered || !w.active(t, lvName) {
		t.Fatalf("want the path registered and the node untouched, got %+v", w.entry(t))
	}

	// M1 of review r7: the add is the register without retries.
	if !slices.ContainsFunc(w.target.Log, func(e string) bool {
		return strings.HasPrefix(e, node+"/sdd register-once ")
	}) {
		t.Fatalf("the path must be added with the register without retries: %q", w.target.Log)
	}
}

// D52: a dead path is left out of the check; the node stays registered
// and reports nothing.
func TestADeadPathDoesNotFailTheCheck(t *testing.T) {
	t.Parallel()

	w := newMultipathWorld(t)
	w.target.DownPaths = map[string]bool{node + "/sdd": true}

	for range CheckFailingAfter {
		err := w.register(t)
		if err != nil {
			t.Fatal(err)
		}
	}

	if e := w.entry(t); e.State != crdv1alpha1.SharedSpaceNodeRegistered || e.CheckFailing != "" {
		t.Fatalf("a dead path must not touch the registration, got %+v", e)
	}
}

// D52, guard before: a member fenced in the API since the node last read
// it gets no new path, whatever the other path says.
func TestAFencedMemberRegistersNoPath(t *testing.T) {
	t.Parallel()

	w := newMultipathWorld(t)
	w.target.ReloginPath(node, "sdd")

	// The cache lags: only the direct read sees the fence (m2 of review
	// r6).
	lag := w.lagging(t)

	// The fence lands between the pass's first read and the read before
	// the path is registered.
	fenced := false
	w.target.BeforeRegister = func(_ string, oldKey, newKey uint64) {
		if fenced || oldKey != newKey {
			return
		}

		fenced = true

		var spc crdv1alpha1.SharedSpace

		err := lag.Freeze(t.Context(), &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "san-a"}})
		if err == nil {
			err = w.cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &spc)
		}

		if err == nil {
			spc.Spec.Members[1].Fenced, spc.Spec.Members[1].Evidence = true, "tainted"
			err = w.cli.Update(t.Context(), &spc)
		}

		if err != nil {
			t.Error(err)
		}
	}

	err := w.register(t)
	if !errors.Is(err, errEpochMoved) {
		t.Fatalf("want the add refused, got %v", err)
	}

	if w.pathKey("sdd") {
		t.Fatal("a fenced member must register no path")
	}
}

// D52, guard after: a preempt that lands between the check of the other
// path and the register of the new one leaves the new path registered;
// the check after it finds the conflict, takes the path back, reports
// the key lost and kills the node's mappings.
func TestAPreemptAroundAPathRegisterIsUndone(t *testing.T) {
	t.Parallel()

	w := newMultipathWorld(t)
	w.target.ReloginPath(node, "sdd")

	a, err := w.target.Opener("node-a").Open("")
	if err != nil {
		t.Fatal(err)
	}

	kb := reservation.Key(node, 1)
	w.target.BeforeRegister = func(_ string, oldKey, newKey uint64) {
		if oldKey == 0 && newKey == kb {
			w.target.BeforeRegister = nil

			err := a.PreemptAbort(reservation.Key("node-a", 1), kb)
			if err != nil {
				t.Error(err)
			}
		}
	}

	err = w.register(t)
	if err != nil {
		t.Fatal(err)
	}

	if w.pathKey("sdc") || w.pathKey("sdd") {
		t.Fatal("the path registered after the preempt must be taken back")
	}

	if e := w.entry(t); e.State != crdv1alpha1.SharedSpaceNodeUnregistered || e.Reason != reservation.ReasonRegistrationLost {
		t.Fatalf("want RegistrationLost, got %+v", e)
	}

	if w.active(t, lvName) {
		t.Fatal("the node's mappings must be killed")
	}
}

// m1 of review r8: a path register whose answer was lost may have run on
// the target. It is checked and taken back like one that succeeded: the
// path is unregistered and added again on the next pass, and a preempt
// around it is reported lost with the mappings killed.
func TestAPathRegisterWithALostAnswerIsTakenBack(t *testing.T) {
	t.Parallel()

	w := newMultipathWorld(t)
	w.target.ReloginPath(node, "sdd")
	w.target.LoseRegisterOnceAnswer = fmt.Errorf("%w: answer lost", reservation.ErrTransient)

	err := w.register(t)
	if err == nil || w.pathKey("sdd") || !w.pathKey("sdc") || !w.active(t, lvName) {
		t.Fatalf("want the path taken back and the node untouched, got %v", err)
	}

	if e := w.entry(t); e.State != crdv1alpha1.SharedSpaceNodeRegistered {
		t.Fatalf("want the node still registered, got %+v", e)
	}

	// A register that failed without running: the undo finds nothing to
	// take back, and the pass reports the register's own failure only.
	w.target.LoseRegisterOnceAnswer = nil
	w.target.FailRegisterOnce = fmt.Errorf("%w: path down", reservation.ErrTransient)

	err = w.register(t)
	if !errors.Is(err, reservation.ErrTransient) || errors.Is(err, reservation.ErrConflict) || w.pathKey("sdd") {
		t.Fatalf("want only the register's failure, got %v", err)
	}

	w.target.FailRegisterOnce = nil

	err = w.register(t)
	if err != nil || !w.pathKey("sdd") {
		t.Fatalf("want the path added on the next pass, got %v", err)
	}

	// A preempt around a register whose answer was lost.
	p := newMultipathWorld(t)
	p.target.ReloginPath(node, "sdd")
	p.target.LoseRegisterOnceAnswer = fmt.Errorf("%w: answer lost", reservation.ErrTransient)

	a, err := p.target.Opener("node-a").Open("")
	if err != nil {
		t.Fatal(err)
	}

	kb := reservation.Key(node, 1)
	p.target.BeforeRegister = func(_ string, oldKey, newKey uint64) {
		if oldKey == 0 && newKey == kb {
			p.target.BeforeRegister = nil

			err := a.PreemptAbort(reservation.Key("node-a", 1), kb)
			if err != nil {
				t.Error(err)
			}
		}
	}

	_ = p.register(t)

	if p.pathKey("sdd") || p.active(t, lvName) || p.entry(t).Reason != reservation.ReasonRegistrationLost {
		t.Fatalf("want the path taken back, the mappings killed and RegistrationLost, got %+v", p.entry(t))
	}
}

// D52: a node slower than PathAddDeadline from its read of the member
// registers nothing and tries again on the next pass.
func TestASlowPathAddRegistersNothing(t *testing.T) {
	t.Parallel()

	w := newMultipathWorld(t)
	w.target.ReloginPath(node, "sdd")

	now := time.Now()
	w.runner.now = func() time.Time {
		now = now.Add(PathAddDeadline + time.Second)

		return now
	}

	err := w.register(t)
	if !errors.Is(err, errPathAddLate) || w.pathKey("sdd") {
		t.Fatalf("want the late add refused, got %v", err)
	}

	if e := w.entry(t); e.State != crdv1alpha1.SharedSpaceNodeRegistered {
		t.Fatalf("a late add loses nothing, got %+v", e)
	}
}

// D52: the node reports how it reaches the LUN, and adds a path only on a
// pass after its entry says Multipath, so the coordinator, which waits
// only the target drain for a node reported SinglePath, settles any
// fence that could race with the add for the node's bound. A state change keeps the report.
func TestAPathIsAddedOnlyOnceTheEntrySaysMultipath(t *testing.T) {
	t.Parallel()

	single := newRegWorld(t, 1, nil)
	single.runner.Swept.Mark("san-a")

	err := single.register(t)
	if err != nil {
		t.Fatal(err)
	}

	if e := single.entry(t); e.State != crdv1alpha1.SharedSpaceNodeRegistered || e.Device != crdv1alpha1.SharedSpaceNodeSinglePath {
		t.Fatalf("want a single path reported, got %+v", e)
	}

	w := newMultipathWorld(t)
	if w.entry(t).Device != crdv1alpha1.SharedSpaceNodeMultipath {
		t.Fatalf("want the map reported, got %+v", w.entry(t))
	}

	// The device was a single path until now.
	err = w.runner.updateSpace(t.Context(), "san-a", func(s *crdv1alpha1.SharedSpaceStatus) {
		for i := range s.Reservations.Nodes {
			if s.Reservations.Nodes[i].Node == node {
				s.Reservations.Nodes[i].Device = crdv1alpha1.SharedSpaceNodeSinglePath
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}

	w.target.ReloginPath(node, "sdd")

	err = w.register(t)
	if !errors.Is(err, errNotReportedMultipath) || w.pathKey("sdd") {
		t.Fatalf("want no path added before the report, got %v", err)
	}

	if e := w.entry(t); e.Device != crdv1alpha1.SharedSpaceNodeMultipath || e.State != crdv1alpha1.SharedSpaceNodeRegistered {
		t.Fatalf("want the map reported at the end of the pass, got %+v", e)
	}

	err = w.register(t)
	if err != nil || !w.pathKey("sdd") {
		t.Fatalf("want the path added on the next pass, got %v", err)
	}

	member := crdv1alpha1.SharedSpaceMember{Node: node, KeyEpoch: 1}

	err = w.runner.writeEntry(t.Context(), "san-a", member, crdv1alpha1.SharedSpaceNodeUnregistered, "test")
	if err != nil {
		t.Fatal(err)
	}

	if e := w.entry(t); e.State != crdv1alpha1.SharedSpaceNodeUnregistered || e.Device != crdv1alpha1.SharedSpaceNodeMultipath {
		t.Fatalf("a state change must keep the device report, got %+v", e)
	}

	// The same entry again is no write.
	var before, after crdv1alpha1.SharedSpace

	err = w.cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &before)
	if err == nil {
		err = w.runner.writeEntry(t.Context(), "san-a", member, crdv1alpha1.SharedSpaceNodeUnregistered, "test")
	}

	if err == nil {
		err = w.cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &after)
	}

	if err != nil || before.ResourceVersion != after.ResourceVersion {
		t.Fatalf("an unchanged entry must not be written again: %v", err)
	}
}

// m3 of review r6: a node left out for a moment for its multipath
// configuration, whose key stayed on every path, is reported registered
// again without a kill; one whose key went meanwhile registers afresh.
func TestARefusalThatPassesKillsNothing(t *testing.T) {
	t.Parallel()

	w := newMultipathWorld(t)
	w.target.Refused = map[string]string{node: reservation.ReasonMultipathConfigUnreadable}

	err := w.register(t)
	if err != nil {
		t.Fatal(err)
	}

	if e := w.entry(t); e.State != crdv1alpha1.SharedSpaceNodeUnregistered || e.Reason != reservation.ReasonMultipathConfigUnreadable {
		t.Fatalf("want the refusal reported, got %+v", e)
	}

	w.target.Refused = nil

	err = w.register(t)
	if err != nil {
		t.Fatal(err)
	}

	if e := w.entry(t); e.State != crdv1alpha1.SharedSpaceNodeRegistered || !w.active(t, lvName) {
		t.Fatalf("want the node registered again with its mapping kept, got %+v", e)
	}

	// The key was preempted while the node was left out.
	lost := newMultipathWorld(t)
	lost.target.Refused = map[string]string{node: reservation.ReasonMultipathConfigUnreadable}

	err = lost.register(t)
	if err == nil {
		lost.target.Refused = nil
		lost.target.Restart()
		err = lost.register(t)
	}

	if err != nil {
		t.Fatal(err)
	}

	if lost.active(t, lvName) || !lost.pathKey("sdc") {
		t.Fatal("a node whose key went must kill its mappings and register afresh")
	}

	// m2 of review r7: a path came back without the key while the node was
	// left out. The key is still held on the other path, so the node is
	// registered again without a kill, and the next pass adds the path
	// under D52's guards.
	partial := newMultipathWorld(t)
	partial.target.Refused = map[string]string{node: reservation.ReasonMultipathConfigUnreadable}

	err = partial.register(t)
	if err == nil {
		partial.target.Refused = nil
		partial.target.ReloginPath(node, "sdd")
		err = partial.register(t)
	}

	if err != nil {
		t.Fatal(err)
	}

	if e := partial.entry(t); e.State != crdv1alpha1.SharedSpaceNodeRegistered || !partial.active(t, lvName) {
		t.Fatalf("a key on some paths must be reported registered with the mapping kept, got %+v", e)
	}

	err = partial.register(t)
	if err != nil {
		t.Fatal(err)
	}

	if !partial.pathKey("sdd") || !partial.active(t, lvName) || partial.entry(t).State != crdv1alpha1.SharedSpaceNodeRegistered {
		t.Fatalf("the next pass must add the path without a kill, got %+v", partial.entry(t))
	}
}

// D52: a node whose multipathd manages keys, or whose map is not a
// multipath map, takes no part, with the reason in its entry.
func TestARefusedMapIsReported(t *testing.T) {
	t.Parallel()

	for _, reason := range []string{reservation.ReasonMultipathdKeys, reservation.ReasonDeviceMapper} {
		w := newRegWorld(t, 1, nil)
		w.runner.Swept.Mark("san-a")
		w.target.Refused = map[string]string{node: reason}

		err := w.register(t)
		if err != nil {
			t.Fatal(err)
		}

		e := w.entry(t)
		if e.State != crdv1alpha1.SharedSpaceNodeUnregistered || e.Reason != reason || !reservation.DeviceUnsupported(e.Reason) {
			t.Fatalf("want the reason %q, got %+v", reason, e)
		}
	}
}
