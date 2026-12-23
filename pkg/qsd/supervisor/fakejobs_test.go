// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"context"
	"fmt"
	"strings"

	"github.com/cozystack/blockstor/pkg/qsd/qmp"
)

// fakeJob is a block job of a fake daemon; the test ends it.
type fakeJob struct {
	kind, device, top, base string
	status                  qmp.JobStatus
	paused                  bool
	ioStatus, err           string
	cancelled               bool
}

func (q *fakeQMP) BlockStream(_ context.Context, job *qmp.StreamJob) error {
	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	q.w.log(fmt.Sprintf("block-stream %s base=%s", job.Device, job.BaseNode))

	if q.job != nil || q.nodes[job.Device] == nil || q.w.refuseJobs {
		return errFake
	}

	q.job = &fakeJob{kind: "stream", device: job.Device, base: job.BaseNode, status: qmp.JobRunning}

	return nil
}

func (q *fakeQMP) BlockCommit(_ context.Context, job *qmp.CommitJob) error {
	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	q.w.log(fmt.Sprintf("block-commit %s top=%s base=%s", job.Device, job.TopNode, job.BaseNode))

	if q.job != nil || q.nodes[job.TopNode] == nil || q.nodes[job.TopNode].backing != job.BaseNode {
		return errFake
	}

	// QEMU reopens the base's qcow2 node read-write by itself, but not
	// a protocol node added on its own (Z2).
	if base := q.nodes[job.BaseNode]; base == nil || q.nodes[base.file].ro {
		return fmt.Errorf("block node is read-only: %w", errFake)
	}

	q.job = &fakeJob{kind: "commit", device: job.Device, top: job.TopNode, base: job.BaseNode, status: qmp.JobRunning}

	return nil
}

func (q *fakeQMP) QueryBlockJobs(context.Context) ([]qmp.BlockJobInfo, error) {
	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	if q.job == nil {
		return nil, nil
	}

	j := q.job
	info := qmp.BlockJobInfo{
		Type: j.kind, Device: "merge", Status: j.status, Len: 100, Offset: 50, Paused: j.paused,
		IOStatus: j.ioStatus, Error: j.err,
	}

	if j.status == qmp.JobConcluded && !j.cancelled {
		info.Offset = 100
	}

	return []qmp.BlockJobInfo{info}, nil
}

func (q *fakeQMP) BlockJobPause(_ context.Context, id string) error {
	return q.jobCall("block-job-pause "+id, func(j *fakeJob) { j.paused = true })
}

func (q *fakeQMP) BlockJobResume(_ context.Context, id string) error {
	return q.jobCall("block-job-resume "+id, func(j *fakeJob) { j.paused, j.ioStatus = false, "" })
}

const (
	cancelAborting = "aborting"
	cancelTooLate  = "too late"
)

func (q *fakeQMP) BlockJobCancel(_ context.Context, id string) error {
	q.w.mu.Lock()
	mode := q.w.cancel
	q.w.mu.Unlock()

	switch mode {
	case cancelAborting:
		return q.jobCall("block-job-cancel "+id, func(j *fakeJob) { j.cancelled = true })
	case cancelTooLate:
		q.completeJob("")

		return q.jobCall("block-job-cancel "+id, func(*fakeJob) {})
	}

	return q.jobCall("block-job-cancel "+id, func(j *fakeJob) { j.status, j.cancelled = qmp.JobConcluded, true })
}

// concludeCancel ends a job that took a cancel, as QEMU does once the
// job has stopped writing.
func (q *fakeQMP) concludeCancel() {
	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	q.job.status = qmp.JobConcluded
}

func (q *fakeQMP) BlockJobDismiss(_ context.Context, id string) error {
	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	q.w.log("block-job-dismiss " + id)

	if q.job == nil || q.job.status != qmp.JobConcluded {
		return errFake
	}

	q.job = nil

	return nil
}

// jobCall runs change on a job that has not concluded.
func (q *fakeQMP) jobCall(call string, change func(*fakeJob)) error {
	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	q.w.log(call)

	if q.job == nil || q.job.status == qmp.JobConcluded {
		return errFake
	}

	change(q.job)

	return nil
}

func (q *fakeQMP) BlockdevDel(_ context.Context, node string) error {
	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	q.w.log("blockdev-del " + node)

	if q.nodes[node] == nil || q.export == node {
		return errFake
	}

	for _, other := range q.nodes {
		if other.backing == node || (other.driver == "qcow2" && other.file == node) {
			return fmt.Errorf("node %s is busy: %w", node, errFake)
		}
	}

	delete(q.nodes, node)

	return nil
}

// completeJob ends the job as QEMU does: the merged image leaves the
// chain, or, with failure, nothing changes and the job carries the error.
func (q *fakeQMP) completeJob(failure string) {
	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	j := q.job
	j.status, j.err = qmp.JobConcluded, failure

	if failure != "" {
		return
	}

	switch j.kind {
	case "stream":
		q.nodes[j.device].backing = j.base
	case "commit":
		// The header of the image above the top is rewritten at the
		// end; one opened read-only fails the job after the copy.
		for _, n := range q.nodes {
			if n.backing == j.top && (n.ro || q.nodes[n.file].ro) {
				j.err = "Block node is read-only"

				return
			}
		}

		for _, n := range q.nodes {
			if n.backing == j.top {
				n.backing = j.base
			}
		}
	}
}

// BlockdevReopen models QEMU's: every node named exists with the driver,
// the file and the backing it has, each given in full; the reopen of all
// of them changes their read-only flag, or nothing when one is refused.
func (q *fakeQMP) BlockdevReopen(_ context.Context, options []map[string]any) error {
	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	q.w.reopens = append(q.w.reopens, options)

	names := make([]string, 0, len(options))
	for _, opt := range options {
		name, _ := opt["node-name"].(string)
		ro, _ := opt["read-only"].(bool)
		names = append(names, fmt.Sprintf("%s:ro=%t", name, ro))
	}

	q.w.log("blockdev-reopen " + strings.Join(names, " "))

	set := map[*fakeNode]bool{}

	for _, opt := range options {
		node, ro, err := q.reopened(opt)
		if err != nil {
			return err
		}

		if (!ro && q.w.refuseWritable) || (ro && q.w.refuseReadOnly) {
			return fmt.Errorf("could not reopen %v: %w", opt["node-name"], errFake)
		}

		set[node] = ro
	}

	for node, ro := range set {
		node.ro = ro
	}

	return nil
}

// reopened checks the options of one node of a reopen against the node.
func (q *fakeQMP) reopened(opt map[string]any) (*fakeNode, bool, error) {
	name, _ := opt["node-name"].(string)
	driver, _ := opt["driver"].(string)
	ro, _ := opt["read-only"].(bool)

	node := q.nodes[name]
	if node == nil || node.driver != driver {
		return nil, false, fmt.Errorf("no node %s of driver %s: %w", name, driver, errFake)
	}

	if driver != "qcow2" {
		if opt["filename"] != node.file {
			return nil, false, fmt.Errorf("cannot change the filename of %s: %w", name, errFake)
		}

		return node, ro, nil
	}

	backing, given := opt["backing"]
	if !given {
		return nil, false, fmt.Errorf("backing is missing for %s: %w", name, errFake)
	}

	if want, _ := backing.(string); opt["file"] != node.file || want != node.backing {
		return nil, false, fmt.Errorf("the children of %s differ: %w", name, errFake)
	}

	return node, ro, nil
}

// stopJob is QEMU's on-error stop: the job pauses at an I/O error.
func (q *fakeQMP) stopJob() {
	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	q.job.paused, q.job.status, q.job.ioStatus = true, qmp.JobPaused, "nospace"
}

// jobState is the fake job, nil without one.
func (q *fakeQMP) jobState() *fakeJob {
	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	if q.job == nil {
		return nil
	}

	j := *q.job

	return &j
}
