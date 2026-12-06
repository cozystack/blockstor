// SPDX-License-Identifier: Apache-2.0

package attacher_test

import (
	"context"
	"strconv"
	"strings"
	"testing"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// mappings answers blockdev --getsize64 with the size of this node's
// mapping of each LV, in KiB.
type mappings map[string]int64

func (m mappings) Run(_ context.Context, name string, args ...string) ([]byte, error) {
	if name != "blockdev" {
		return nil, nil
	}

	lv := args[len(args)-1][strings.LastIndex(args[len(args)-1], "/")+1:]

	return []byte(strconv.FormatInt(m[lv]<<10, 10) + "\n"), nil
}

// S25, growth before the release: a frozen layer this node maps already
// is refreshed before the top is mapped over it when its mapping is
// shorter than the LV in the metadata; one that is not, one a merge
// holds writable, and a killed one are left alone; a killed one is
// unmapped.
func TestAShortMappingOfAFrozenLayerIsRefreshed(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		writable bool
		killed   bool
		refresh  bool
	}{
		{name: "short", refresh: true},
		{name: "writable", writable: true},
		{name: "killed", killed: true},
	} {
		e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
		chained(t, e)

		layerB := layer.LVName(layerB)
		e.setLV(func(lv *vg.LVInfo) { lv.SizeKib, lv.Active, lv.Killed = 8192, true, tc.killed })
		e.lvm.SetLV(&vg.LVInfo{Name: layerB, SizeKib: 4096, Active: true, Tags: layer.FrozenTags("san-a", "0000000b", layerA)})

		for _, name := range []string{lvName, layerB} {
			err := e.lvm.LVPermission(t.Context(), vgName, nil, name, !tc.writable || name != lvName)
			if err != nil {
				t.Fatal(err)
			}
		}

		e.att.Exec = mappings{lvName: 4096, layerB: 4096}
		e.syncThin(t)

		top := commandIndex(e.lvm, "lvchange -ay "+layer.LVName(topC))
		refreshA := commandIndex(e.lvm, "lvchange --refresh "+lvName)

		if (refreshA >= 0) != tc.refresh || (tc.refresh && refreshA > top) || commandIndex(e.lvm, "lvchange --refresh "+layerB) >= 0 {
			t.Fatalf("%s: commands %v", tc.name, e.lvm.Commands())
		}

		// A killed layer no daemon holds open is unmapped, not left
		// mapped under the graph (review r1 B1).
		if unmapped := commandIndex(e.lvm, "lvchange -an "+lvName); (unmapped >= 0) != tc.killed {
			t.Fatalf("%s: unmapped %v: commands %v", tc.name, unmapped >= 0, e.lvm.Commands())
		}
	}
}
