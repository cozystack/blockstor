// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"context"
	"fmt"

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
		for _, n := range q.nodes {
			if n.backing == j.top {
				n.backing = j.base
			}
		}
	}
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
