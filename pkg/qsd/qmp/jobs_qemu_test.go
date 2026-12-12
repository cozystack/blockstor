// SPDX-License-Identifier: Apache-2.0

package qmp_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/qmp"
)

// read checks that image reads pattern at offset.
func (c *qemuChain) read(t *testing.T, image string, pattern, offset int) {
	t.Helper()

	run(t, tool(t, "qemu-io"), "-r", "-c", fmt.Sprintf("read -P %d %d %d", pattern, offset, kib64), image)
}

// concluded waits for the job id to conclude and returns its entry.
func concluded(t *testing.T, cli *qmp.Client, id string) qmp.BlockJobInfo {
	t.Helper()

	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		jobs, err := cli.QueryBlockJobs(t.Context())
		if err != nil {
			t.Fatal(err)
		}

		for _, job := range jobs {
			if job.Device == id && job.Status == qmp.JobConcluded {
				return job
			}
		}
	}

	t.Fatalf("job %s did not conclude", id)

	return qmp.BlockJobInfo{}
}

// quit ends the daemon; it may close the connection before it answers.
func quit(t *testing.T, cli *qmp.Client) {
	t.Helper()

	_ = cli.Quit(t.Context())

	select {
	case <-cli.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the daemon did not quit")
	}
}

// 8.2: an intermediate commit of mid into base on a graph opened as the
// supervisor opens it, frozen layers read-only, with on-error stop and
// the job kept for its result: base then reads what mid over base read,
// the top reads base as its backing, and what the top reads is the same.
func TestQEMUIntermediateCommit(t *testing.T) {
	c := newQEMUChain(t)
	cli := c.start(t)

	if d := depth(t, cli, "fmt"); d != 2 {
		t.Fatalf("top's backing depth %d before the commit", d)
	}

	err := cli.BlockCommit(t.Context(), &qmp.CommitJob{
		JobID: "merge", Device: "fmt", TopNode: "fmt-mid", BaseNode: "fmt-base", OnError: qmp.OnErrorStop, AutoDismiss: false,
	})
	if err != nil {
		t.Fatal(err)
	}

	if job := concluded(t, cli, "merge"); job.Error != "" {
		t.Fatalf("commit failed: %+v", job)
	}

	if err := cli.BlockJobDismiss(t.Context(), "merge"); err != nil {
		t.Fatal(err)
	}

	if d := depth(t, cli, "fmt"); d != 1 {
		t.Fatalf("top's backing depth %d after the commit", d)
	}

	quit(t, cli)

	c.read(t, c.base, 2, 0)
	c.read(t, c.base, 2, kib64)
	c.read(t, c.top, 2, 0)
	c.read(t, c.top, 3, 2*kib64)
}

// 8.2: a stream into the top of the layer H under it, with H's backing
// as the base: the top then holds every cluster it read from H and reads
// H's backing directly. The job is dismissed before the graph is read:
// qemu-storage-daemon 9.2 crashes on query-named-block-nodes while a
// concluded stream job waits for its dismissal.
func TestQEMUStreamIntoTheTop(t *testing.T) {
	c := newQEMUChain(t)
	cli := c.start(t)

	err := cli.BlockStream(t.Context(), &qmp.StreamJob{
		JobID: "merge", Device: "fmt", BaseNode: "fmt-base", OnError: qmp.OnErrorStop, AutoDismiss: false,
	})
	if err != nil {
		t.Fatal(err)
	}

	if job := concluded(t, cli, "merge"); job.Error != "" {
		t.Fatalf("stream failed: %+v", job)
	}

	if err := cli.BlockJobDismiss(t.Context(), "merge"); err != nil {
		t.Fatal(err)
	}

	if d := depth(t, cli, "fmt"); d != 1 {
		t.Fatalf("top's backing depth %d after the stream", d)
	}

	quit(t, cli)

	c.read(t, c.top, 2, 0)
	c.read(t, c.top, 2, kib64)
	c.read(t, c.top, 3, 2*kib64)

	// The top's own clusters now include H's: with no backing at all it
	// still reads H's data at 0 and 64 KiB.
	run(t, tool(t, "qemu-img"), "rebase", "-u", "-b", "", c.top)
	c.read(t, c.top, 2, 0)
	c.read(t, c.top, 2, kib64)
}
