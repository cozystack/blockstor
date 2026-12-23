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

package thin_test

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/qsd/client"
	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/permit"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
)

var (
	errDown  = errors.New("the pod is down")
	errInUse = errors.New("the device is open")
)

// pod is a fake blockstor-qsd pod that records what it was asked and
// whether the permit existed at that moment.
type pod struct {
	perms  permit.Dir
	log    []string
	specs  []supervisor.VolumeSpec
	status map[string]supervisor.Status
	fail   error
	// inUse names the volumes whose stop fails: their device is open.
	inUse map[string]bool
}

func (p *pod) Put(_ context.Context, spec *supervisor.VolumeSpec) (string, error) {
	p.log = append(p.log, "put"+p.held(spec.Name))
	p.specs = append(p.specs, *spec)

	return spec.DevicePath(), p.fail
}

func (p *pod) Standby(_ context.Context, spec *supervisor.VolumeSpec) (string, error) {
	p.log = append(p.log, "standby"+p.held(spec.Name))
	p.specs = append(p.specs, *spec)

	return spec.DevicePath(), p.fail
}

func (p *pod) Stop(_ context.Context, name string) error {
	p.log = append(p.log, "stop"+p.held(name))

	if p.inUse[name] {
		return errInUse
	}

	delete(p.status, name)

	return p.fail
}

func (p *pod) Kill(_ context.Context, name string) error {
	p.log = append(p.log, "kill"+p.held(name))

	return p.fail
}

func (p *pod) Refuse(_ context.Context, name string) error {
	p.log = append(p.log, "refuse "+name)

	return p.fail
}

func (p *pod) List(context.Context) ([]supervisor.Status, error) {
	out := make([]supervisor.Status, 0, len(p.status))
	for _, st := range p.status {
		out = append(out, st)
	}

	return out, p.fail
}

func (p *pod) Allocation(_ context.Context, path string) (int64, error) {
	p.log = append(p.log, "allocation "+path)

	return 3 * gib, p.fail
}

func (p *pod) held(name string) string {
	ok, _ := p.perms.Held(name)
	if ok {
		return " (permit)"
	}

	return " (no permit)"
}

func setup(t *testing.T) (*thin.Exporter, *pod) {
	t.Helper()

	p := &pod{perms: permit.In(t.TempDir()), status: map[string]supervisor.Status{}}

	return &thin.Exporter{QSD: p, Permits: p.perms}, p
}

var name = thin.VDUSEName("pvc-1", 0) //nolint:gochecknoglobals // the volume of every test

// 8.2: the permit exists before the pod is asked; the spec carries the
// device-mapper name, the virtual size, the policy and the allocation.
func TestAttachGrantsThePermitFirst(t *testing.T) {
	t.Parallel()

	exp, p := setup(t)
	pol := supervisor.DefaultPolicy(11*gib, 4*mib)

	path, err := exp.Attach(t.Context(), &thin.Volume{
		Definition: "pvc-1", Number: 0, Image: "/dev/san_a/pvc-1_00000", VirtualBytes: 10 * gib,
		Policy: pol, Allocated: 3 * gib,
	})
	if err != nil {
		t.Fatal(err)
	}

	if path != "/dev/mapper/bs-pvc-1_00000" || !slices.Equal(p.log, []string{"put (permit)"}) {
		t.Fatalf("path %q, log %v", path, p.log)
	}

	got := p.specs[0]
	if got.Name != name || got.DMName != "bs-pvc-1_00000" || got.Size != 10*gib || got.Allocated != 3*gib ||
		got.Policy != pol || got.Driver != daemon.DriverHostDevice {
		t.Fatalf("spec %+v", got)
	}
}

// 8.2, S25: the merge the writer runs, the seed of its base's growth
// and the layers' generations reach the pod.
func TestAttachHandsOnTheMerge(t *testing.T) {
	t.Parallel()

	exp, p := setup(t)
	merge := &supervisor.MergeSpec{Kind: supervisor.MergeCommit, Layer: "0000000a", Into: "0000000b"}

	_, err := exp.Attach(t.Context(), &thin.Volume{
		Definition: "pvc-1", Number: 0, Image: "/dev/san_a/pvc-1_00000", VirtualBytes: 10 * gib,
		Merge: merge, MergeAllocated: gib, Generations: map[string]int64{"0000000a": 2},
	})
	if err != nil {
		t.Fatal(err)
	}

	got := p.specs[0]
	if got.Merge == nil || *got.Merge != *merge || got.MergeAllocated != gib || got.Generations["0000000a"] != 2 {
		t.Fatalf("spec %+v", got)
	}
}

// 9.2, step 2: the permit is gone before the pod is asked to stand by,
// and the spec is the image's, so that the pod can give the image up or
// create the device; the status shows a standby and waiting requests.
func TestStandbyRevokesFirst(t *testing.T) {
	t.Parallel()

	exp, p := setup(t)

	if err := p.perms.Grant(name); err != nil {
		t.Fatal(err)
	}

	path, err := exp.Standby(t.Context(), &thin.Volume{
		Definition: "pvc-1", Number: 0, Image: "/dev/san_a/pvc-1_00000", VirtualBytes: 10 * gib,
		Policy: supervisor.DefaultPolicy(11*gib, 4*mib),
	})
	if err != nil {
		t.Fatal(err)
	}

	if path != "/dev/mapper/bs-pvc-1_00000" || !slices.Equal(p.log, []string{"standby (no permit)"}) {
		t.Fatalf("path %q, log %v", path, p.log)
	}

	if got := p.specs[0]; got.Name != name || got.Image != "/dev/san_a/pvc-1_00000" || got.Size != 10*gib {
		t.Fatalf("spec %+v", got)
	}

	p.status[name] = supervisor.Status{Name: name, Kind: supervisor.KindStandby, Waiting: true}

	usage, err := exp.Observe(t.Context(), "pvc-1", 0)
	if err != nil || !usage.Standby || !usage.Waiting {
		t.Fatalf("usage %+v %v", usage, err)
	}
}

// 8.3, 8.4: the permit is gone before the pod is asked to stop or kill.
func TestDetachAndKillRevokeFirst(t *testing.T) {
	t.Parallel()

	exp, p := setup(t)

	if err := p.perms.Grant(name); err != nil {
		t.Fatal(err)
	}

	if err := exp.Detach(t.Context(), "pvc-1", 0); err != nil {
		t.Fatal(err)
	}

	if err := p.perms.Grant(name); err != nil {
		t.Fatal(err)
	}

	p.status[name] = supervisor.Status{Name: name, Kind: supervisor.KindTeardown, OpenCount: 1}

	open, err := exp.Kill(t.Context(), "pvc-1", 0)
	if err != nil || !open {
		t.Fatalf("kill: open %v, %v", open, err)
	}

	if !slices.Equal(p.log, []string{"stop (no permit)", "kill (no permit)"}) {
		t.Fatalf("log %v", p.log)
	}

	delete(p.status, name)

	if open, err := exp.Kill(t.Context(), "pvc-1", 0); err != nil || open {
		t.Fatalf("a closed device: open %v, %v", open, err)
	}
}

// A pod that cannot be asked leaves the kill unfinished, and the caller
// keeps the LV; the permit is gone all the same.
func TestKillOfAnUnreachablePod(t *testing.T) {
	t.Parallel()

	exp, p := setup(t)
	p.fail = errDown

	if err := p.perms.Grant(name); err != nil {
		t.Fatal(err)
	}

	if open, err := exp.Kill(t.Context(), "pvc-1", 0); !errors.Is(err, errDown) || !open {
		t.Fatalf("open %v, %v", open, err)
	}

	if ok, _ := p.perms.Held(name); ok {
		t.Fatal("the permit survived a failed kill")
	}
}

func TestObserveAndDevice(t *testing.T) {
	t.Parallel()

	exp, p := setup(t)

	if dev, err := exp.Device(t.Context(), "pvc-1", 0); err != nil || dev.Exists {
		t.Fatalf("no volume: %+v %v", dev, err)
	}

	p.status[name] = supervisor.Status{
		Name: name, DevicePath: "/dev/mapper/bs-pvc-1_00000", OpenCount: 2,
		LVSize: 4 * gib, Highest: 3 * gib, Requested: 6 * gib,
	}

	dev, err := exp.Device(t.Context(), "pvc-1", 0)
	if err != nil || !dev.Exists || !dev.Open {
		t.Fatalf("device %+v %v", dev, err)
	}

	// M1 of the holistic review r1: a volume torn down after a kill says so.
	if dev.Killed {
		t.Fatal("a served volume reported killed")
	}

	torn := p.status[name]
	torn.Kind = supervisor.KindTeardown
	p.status[name] = torn

	if dev, _ := exp.Device(t.Context(), "pvc-1", 0); !dev.Killed || !dev.Open {
		t.Fatalf("device %+v, want killed and still open", dev)
	}

	torn.Kind = supervisor.KindImage
	p.status[name] = torn

	usage, err := exp.Observe(t.Context(), "pvc-1", 0)
	if err != nil || usage.Requested != 6*gib || usage.Allocated != 3*gib {
		t.Fatalf("usage %+v %v", usage, err)
	}

	// A request the LV already meets is not passed on.
	st := p.status[name]
	st.LVSize = 6 * gib
	p.status[name] = st

	if usage, _ := exp.Observe(t.Context(), "pvc-1", 0); usage.Requested != 0 {
		t.Fatalf("usage %+v", usage)
	}
}

// The volume is serving only while its image daemon runs under the
// permit behind a device that exists and nothing blocks it: the format
// of a filesystem volume writes through the device only then.
func TestObserveServing(t *testing.T) {
	t.Parallel()

	serving := supervisor.Status{
		Name: name, Kind: supervisor.KindImage, Running: true, Permit: true, DevicePath: "/dev/mapper/bs-pvc-1_00000",
	}

	for label, tc := range map[string]struct {
		mutate func(st *supervisor.Status)
		want   bool
	}{
		"serving":           {mutate: func(*supervisor.Status) {}, want: true},
		"standby":           {mutate: func(st *supervisor.Status) { st.Kind = supervisor.KindStandby }},
		"teardown":          {mutate: func(st *supervisor.Status) { st.Kind = supervisor.KindTeardown }},
		"daemon not up":     {mutate: func(st *supervisor.Status) { st.Running = false }},
		"no permit":         {mutate: func(st *supervisor.Status) { st.Permit = false }},
		"no device":         {mutate: func(st *supervisor.Status) { st.DevicePath = "" }},
		"blocked":           {mutate: func(st *supervisor.Status) { st.Blocked = "WaitingForSpace" }},
		"device call stuck": {mutate: func(st *supervisor.Status) { st.Stuck = "suspend since 12:00" }},
	} {
		t.Run(label, func(t *testing.T) {
			t.Parallel()

			exp, p := setup(t)
			st := serving
			tc.mutate(&st)
			p.status[name] = st

			usage, err := exp.Observe(t.Context(), "pvc-1", 0)
			if err != nil || usage.Serving != tc.want {
				t.Fatalf("usage %+v %v, want serving %v", usage, err, tc.want)
			}
		})
	}
}

// QN8: the pod's holder state and waiting time reach the satellite, and
// Refuse goes to the volume's device.
func TestObserveHolderAndRefuse(t *testing.T) {
	t.Parallel()

	exp, p := setup(t)
	since := time.Unix(1700000000, 0)
	p.status[name] = supervisor.Status{
		Name: name, Kind: supervisor.KindStandby, Waiting: true, WaitingSince: &since,
		Holder: supervisor.HolderWriteReleased,
	}

	usage, err := exp.Observe(t.Context(), "pvc-1", 0)
	if err != nil || usage.Holder != crdv1alpha1.ResourceSharedHolderWriteReleased || !usage.WaitingSince.Equal(since) {
		t.Fatalf("usage %+v %v", usage, err)
	}

	if err := exp.Refuse(t.Context(), "pvc-1", 0); err != nil || p.log[len(p.log)-1] != "refuse "+name {
		t.Fatalf("refuse: %v %v", err, p.log)
	}
}

// m2: the pod's conflict on a refuse is the device kept armed for a
// write-locked holder, not a failure.
func TestRefuseKeptArmed(t *testing.T) {
	t.Parallel()

	exp, p := setup(t)
	p.fail = &client.Error{Method: "POST", Path: "/v1/daemons/x/refuse", Status: http.StatusConflict, Message: "write lock"}

	if err := exp.Refuse(t.Context(), "pvc-1", 0); !errors.Is(err, thin.ErrNotRefused) {
		t.Fatalf("conflict: %v", err)
	}

	p.fail = &client.Error{Method: "POST", Path: "/v1/daemons/x/refuse", Status: http.StatusServiceUnavailable}

	if err := exp.Refuse(t.Context(), "pvc-1", 0); err == nil || errors.Is(err, thin.ErrNotRefused) {
		t.Fatalf("unavailable: %v", err)
	}
}

// docs/storage-pool-lost.md 4.2: Purge kills the volume without its
// permit and reports the record the pod still has, also once the
// consumer's device is gone; without a record, nothing is left.
func TestPurgeReportsTheRecord(t *testing.T) {
	t.Parallel()

	exp, p := setup(t)

	if err := p.perms.Grant(name); err != nil {
		t.Fatal(err)
	}

	p.status[name] = supervisor.Status{Name: name, Kind: supervisor.KindTeardown}

	left, err := exp.Purge(t.Context(), "pvc-1", 0)
	if err != nil || !left {
		t.Fatalf("left %v, %v with the record", left, err)
	}

	if !slices.Equal(p.log, []string{"kill (no permit)"}) {
		t.Fatalf("pod calls %v", p.log)
	}

	delete(p.status, name)

	left, err = exp.Purge(t.Context(), "pvc-1", 0)
	if err != nil || left {
		t.Fatalf("left %v, %v without the record", left, err)
	}
}

// 8.2, before the job: the pod reads the allocation of a frozen layer.
func TestAllocationAsksThePod(t *testing.T) {
	t.Parallel()

	exp, p := setup(t)

	got, err := exp.Allocation(t.Context(), "/dev/san_a/bsl_0000000b")
	if err != nil || got != 3*gib || !slices.Equal(p.log, []string{"allocation /dev/san_a/bsl_0000000b"}) {
		t.Fatalf("allocation %d, %v, log %v", got, err, p.log)
	}

	p.fail = errPodDown

	if _, err := exp.Allocation(t.Context(), "/dev/san_a/bsl_0000000b"); err == nil {
		t.Fatal("a failed read was not an error")
	}
}

var errPodDown = errors.New("the pod is down")

// C4, C5: the records name every volume and unite the layers of every
// graph the pod recorded; the pod's failure is an error.
func TestRecordsUniteThePodsGraphs(t *testing.T) {
	t.Parallel()

	exp, p := setup(t)
	p.status[name] = supervisor.Status{Name: name, Recorded: []string{"/dev/san_a/bsl_0000000a", "/dev/san_a/bsl_0000000b"}}
	p.status["Other"] = supervisor.Status{Name: "Other", Recorded: []string{"/dev/san_a/bsl_0000000d"}}

	got, err := exp.Records(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	want := map[string]bool{"/dev/san_a/bsl_0000000a": true, "/dev/san_a/bsl_0000000b": true, "/dev/san_a/bsl_0000000d": true}
	volumes := []string{name, "Other"}
	slices.Sort(volumes)
	slices.Sort(got.Volumes)

	if !maps.Equal(got.Layers, want) || !slices.Equal(got.Volumes, volumes) {
		t.Fatalf("records %+v", got)
	}

	// Review r4 MINOR 4: each volume's own, by the key of its name.
	if !maps.Equal(got.Of(name), map[string]bool{"/dev/san_a/bsl_0000000a": true, "/dev/san_a/bsl_0000000b": true}) ||
		!maps.Equal(got.Of("other"), map[string]bool{"/dev/san_a/bsl_0000000d": true}) {
		t.Fatalf("by volume %+v", got.ByVolume)
	}

	p.fail = errDown

	if _, err := exp.Records(t.Context()); !errors.Is(err, errDown) {
		t.Fatalf("err %v", err)
	}
}

// Review r5 MINOR 5: a Resource keeps the spelling of the definition's
// name its client sent, the SharedVolume the one it was created with;
// both name the same daemon.
func TestTheDaemonsNameIgnoresTheSpelling(t *testing.T) {
	t.Parallel()

	if a, b := thin.VDUSEName("PVC-Q", 3), thin.VDUSEName("pvc-q", 3); a != b {
		t.Fatalf("%s != %s", a, b)
	}
}

// docs/shared-lun.md D61: the removal of a space clears what the pod
// keeps of the space's volumes: each volume on an LV of its volume group
// loses its permit before it is stopped, one whose device is open is
// killed and reported, and a permit no volume names is revoked. Volumes
// of another space, and a permit of a volume that exists, stay.
func TestClearSpaceRemovesTheSpaceFromThePod(t *testing.T) {
	t.Parallel()

	exp, p := setup(t)
	gone, open, other := thin.VDUSEName("pvc-1", 0), thin.VDUSEName("pvc-2", 0), thin.VDUSEName("pvc-3", 0)
	stray, granted := thin.VDUSEName("pvc-4", 0), thin.VDUSEName("pvc-5", 0)

	p.status[gone] = supervisor.Status{Name: gone, Kind: supervisor.KindImage, Image: "/dev/san_a/pvc-1_00000"}
	p.status[open] = supervisor.Status{Name: open, Kind: supervisor.KindStandby, Image: "/dev/san_a/pvc-2_00000"}
	p.status[other] = supervisor.Status{Name: other, Kind: supervisor.KindImage, Image: "/dev/san_ab/pvc-3_00000"}
	p.inUse = map[string]bool{open: true}

	for _, n := range []string{gone, open, other, stray, granted} {
		if err := p.perms.Grant(n); err != nil {
			t.Fatal(err)
		}
	}

	err := exp.ClearSpace(t.Context(), "san_a", map[string]bool{naming.Key(granted): true})
	if !errors.Is(err, thin.ErrStillOpen) {
		t.Fatalf("an open device must be reported, got %v", err)
	}

	stops := 0

	for _, l := range p.log {
		switch {
		case strings.HasPrefix(l, "stop") && l != "stop (no permit)":
			t.Fatalf("a volume was stopped under its permit: %v", p.log)
		case strings.HasPrefix(l, "stop"):
			stops++
		}
	}

	if stops != 2 || !slices.Contains(p.log, "kill (no permit)") {
		t.Fatalf("want the two volumes of the space stopped and the open one killed, got %v", p.log)
	}

	for n, want := range map[string]bool{gone: false, open: false, stray: false, other: true, granted: true} {
		if held, _ := p.perms.Held(n); held != want {
			t.Fatalf("permit of %s held %v, want %v", n, held, want)
		}
	}

	if _, ok := p.status[gone]; ok {
		t.Fatal("the stopped volume must leave the pod's recorded set")
	}

	if _, ok := p.status[other]; !ok {
		t.Fatal("a volume of another space must stay")
	}
}
