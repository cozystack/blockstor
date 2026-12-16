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

package attacher_test

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/internal/cli"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
	"github.com/cozystack/blockstor/pkg/store"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

const localRD = "pvc-local"

// seedLocal adds a STORAGE-only replica on a local pool, with the status
// the satellite's apply chain stamps on it (stampVolumeStatus), and puts
// the shared definition on STORAGE alone, as 6.5 does.
func seedLocal(t *testing.T, cli client.Client) {
	t.Helper()

	ctx := t.Context()

	var rd crdv1alpha1.ResourceDefinition

	err := cli.Get(ctx, client.ObjectKey{Name: rdName}, &rd)
	if err != nil {
		t.Fatal(err)
	}

	rd.Spec.LayerStack = []string{"STORAGE"}

	err = cli.Update(ctx, &rd)
	if err != nil {
		t.Fatal(err)
	}

	err = cli.Create(ctx, &crdv1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: localRD},
		Spec: crdv1alpha1.ResourceDefinitionSpec{
			LayerStack:        []string{"STORAGE"},
			VolumeDefinitions: []crdv1alpha1.ResourceDefinitionVolume{{VolumeNumber: 0, SizeKib: 4096}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	local := &crdv1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: localRD + "." + self},
		Spec:       crdv1alpha1.ResourceSpec{ResourceDefinitionName: localRD, NodeName: self, StoragePool: "lvm"},
	}

	err = cli.Create(ctx, local)
	if err != nil {
		t.Fatal(err)
	}

	local.Status.Volumes = []crdv1alpha1.ResourceVolumeStatus{{
		VolumeNumber: 0, StoragePool: "lvm", DevicePath: "/dev/vg0/" + localRD + "_00000", AppliedSizeKib: 4096,
	}}

	err = cli.Status().Update(ctx, local)
	if err != nil {
		t.Fatal(err)
	}
}

// withoutNames blanks what differs between two replicas by name alone.
func withoutNames(res *apiv1.Resource) apiv1.Resource {
	out := *res
	out.Name, out.UUID, out.Props, out.Shared, out.State.InUse, out.CreateTimestamp = "", "", nil, nil, nil, 0
	out.Volumes = append([]apiv1.Volume(nil), res.Volumes...)

	for i := range out.Volumes {
		out.Volumes[i].DevicePath, out.Volumes[i].StoragePool = "", ""
	}

	if out.LayerObject != nil {
		layer := *out.LayerObject
		if layer.Drbd != nil {
			drbd := *layer.Drbd
			drbd.DrbdVolumes = append([]apiv1.DrbdVolume(nil), drbd.DrbdVolumes...)

			for i := range drbd.DrbdVolumes {
				drbd.DrbdVolumes[i].DevicePath = ""
			}

			layer.Drbd = &drbd
		}

		out.LayerObject = &layer
	}

	return out
}

// An attached volume of a shared pool reaches LINSTOR clients the way a
// local STORAGE-only volume does: no DRBD disk state on the wire, and
// `resource list` shows it Created; it differs only in being InUse
// while its device is open.
func TestAttachedVolumeLooksLikeALocalStorageVolume(t *testing.T) {
	t.Parallel()

	e := newEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}}, nil)
	seedLocal(t, e.cli)

	_, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	st := storek8s.New(e.cli)

	shared, err := st.Resources().Get(t.Context(), rdName, self)
	if err != nil {
		t.Fatal(err)
	}

	local, err := st.Resources().Get(t.Context(), localRD, self)
	if err != nil {
		t.Fatal(err)
	}

	if len(shared.Volumes) != 1 || shared.Volumes[0].State.DiskState != "" {
		t.Fatalf("shared volumes %+v", shared.Volumes)
	}

	// The storage leaf carries the device path too.
	got, _ := json.Marshal(withoutNames(&shared))
	got = bytes.ReplaceAll(got, []byte("/dev/"+vgName+"/"+lvName), nil)
	want, _ := json.Marshal(withoutNames(&local))
	want = bytes.ReplaceAll(want, []byte("/dev/vg0/"+localRD+"_00000"), nil)

	if !bytes.Equal(got, want) {
		t.Fatalf("on the wire the shared replica is\n%s\nand the local one\n%s", got, want)
	}

	listing := runCLI(t, st, "resource", "list")
	for _, name := range []string{rdName, localRD} {
		if row := rowOf(t, listing, name); !strings.Contains(row, "| Created ") {
			t.Errorf("%s row = %q, want State Created", name, row)
		}
	}

	e.setLV(func(lv *vg.LVInfo) { lv.Open = true })

	_, err = e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	// `| name | node | port | usage | conns | state |`
	if fields := strings.Split(rowOf(t, runCLI(t, st, "resource", "list"), rdName), "|"); strings.TrimSpace(fields[4]) != "InUse" {
		t.Errorf("an open shared volume shows Usage %q", fields[4])
	}
}

func runCLI(t *testing.T, st store.Store, args ...string) string {
	t.Helper()

	var out, errBuf bytes.Buffer

	app := &cli.App{Out: &out, Err: &errBuf, StoreFor: func(context.Context) (store.Store, error) { return st, nil }}
	if got := app.Run(t.Context(), args); got != 0 {
		t.Fatalf("%v: exit %d: %s", args, got, errBuf.String())
	}

	return out.String()
}

func rowOf(t *testing.T, out, name string) string {
	t.Helper()

	for line := range strings.SplitSeq(out, "\n") {
		if strings.Contains(line, "| "+name+" ") {
			return line
		}
	}

	t.Fatalf("no row for %s in:\n%s", name, out)

	return ""
}
