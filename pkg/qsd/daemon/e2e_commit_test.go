// SPDX-License-Identifier: Apache-2.0

//go:build linux && qsde2e

package daemon_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/dm"
	"github.com/cozystack/blockstor/pkg/qsd/qmp"
)

// TestE2EIntermediateCommit: docs/shared-lun-snapshots.md 8.2 and Z2 on
// the product's graph behind VDUSE. Three frozen layers H, C and O under
// the top, each opened read-only down to its protocol node. block-commit
// of C into H fails at its start while H is read-only; after a
// blockdev-reopen of H and O read-write with the options the daemon
// opened them with (daemon.LayerNodes), it completes, the device reads
// the same before and after, H alone holds C's data, and H and O are
// reopened read-only, O over H, before C's nodes go. The supervisor runs
// the same sequence (pkg/qsd/supervisor, startCommit and sealMerge).
func TestE2EIntermediateCommit(t *testing.T) {
	s := newStand(t, "commit")
	ctx := context.Background()

	ids := []string{"0000000a", "0000000b", "0000000c"}
	patterns := []string{"write -P 0x11 0 1M", "write -P 0x22 1M 1M", "write -P 0x44 3M 1M"}

	for i, id := range ids {
		path := filepath.Join(s.dir, "commit-"+id+".qcow2")
		_ = os.Remove(path)

		t.Cleanup(func() { _ = os.Remove(path) })

		s.run("qemu-img", "create", "-q", "-f", "qcow2", "-o", "cluster_size=64k", path, "1G")
		s.run("qemu-io", "-f", "qcow2", "-c", patterns[i], path)
		s.spec.Backing = append(s.spec.Backing, daemon.Layer{ID: id, Image: path})
	}

	h, c, o := s.spec.Backing[0], s.spec.Backing[1], s.spec.Backing[2]

	d, disk := s.attach(ctx)

	if err := s.dm.Create(ctx, s.dmName, dm.LinearTable(disk, 1<<30)); err != nil {
		t.Fatal(err)
	}

	before := s.run("sh", "-c", "dd if="+s.mapper()+" bs=1M count=4 iflag=direct status=none | sha256sum")
	monitor := d.QMP()
	job := &qmp.CommitJob{
		JobID: "merge", Device: daemon.NodeFormat, TopNode: daemon.LayerFormat(c.ID),
		BaseNode: daemon.LayerFormat(h.ID), OnError: qmp.OnErrorStop,
	}

	err := monitor.BlockCommit(ctx, job)
	if err == nil || !strings.Contains(err.Error(), "read-only") {
		t.Fatalf("block-commit into a read-only base: %v, want Block node is read-only", err)
	}

	t.Logf("block-commit before the reopen: %v", err)

	reopen := func(readOnly bool, above string) {
		t.Helper()

		options := append(daemon.LayerNodes(&s.spec, h, nil, readOnly), daemon.LayerNodes(&s.spec, o, above, readOnly)...)
		if err := monitor.BlockdevReopen(ctx, options); err != nil {
			t.Fatalf("blockdev-reopen read-only %t: %v", readOnly, err)
		}
	}

	reopen(false, daemon.LayerFormat(c.ID))

	if err := monitor.BlockCommit(ctx, job); err != nil {
		t.Fatalf("block-commit after the reopen: %v", err)
	}

	waitConcluded(t, monitor)

	if err := monitor.BlockJobDismiss(ctx, "merge"); err != nil {
		t.Fatal(err)
	}

	reopen(true, daemon.LayerFormat(h.ID))

	for _, node := range []string{daemon.LayerFormat(c.ID), daemon.LayerProtocol(c.ID)} {
		if err := monitor.BlockdevDel(ctx, node); err != nil {
			t.Fatalf("blockdev-del %s: %v", node, err)
		}
	}

	nodes, err := monitor.QueryNamedBlockNodes(ctx)
	if err != nil {
		t.Fatal(err)
	}

	for _, n := range nodes {
		if (strings.HasSuffix(n.NodeName, h.ID) || strings.HasSuffix(n.NodeName, o.ID)) && !n.ReadOnly {
			t.Fatalf("%s is writable after the commit", n.NodeName)
		}
	}

	if after := s.run("sh", "-c", "dd if="+s.mapper()+" bs=1M count=4 iflag=direct status=none | sha256sum"); after != before {
		t.Fatalf("the device reads %s after the commit, %s before", after, before)
	}

	s.run("qemu-io", "-r", "-U", "-f", "qcow2", "-c", "read -P 0x22 1M 1M", h.Image)

	if err := s.dm.Remove(ctx, s.dmName); err != nil {
		t.Fatal(err)
	}

	if err := s.mgr.Detach(ctx, d); err != nil {
		t.Fatal(err)
	}

	s.assertGone()
}

// waitConcluded waits for the job merge to conclude without an error.
func waitConcluded(t *testing.T, monitor *qmp.Client) {
	t.Helper()

	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		jobs, err := monitor.QueryBlockJobs(context.Background())
		if err != nil {
			t.Fatal(err)
		}

		for _, j := range jobs {
			if j.Device != "merge" || j.Status != qmp.JobConcluded {
				continue
			}

			if j.Error != "" {
				t.Fatalf("the commit ended with %s", j.Error)
			}

			return
		}
	}

	t.Fatal("the commit did not conclude")
}
