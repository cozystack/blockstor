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

//nolint:tagliatelle // QAPI spells member names in kebab case.
package qmp

import "context"

// keyDevice names a job in the block-job commands, by its id.
const keyDevice = "device"

// Events of block jobs (docs/shared-lun-snapshots.md 8.2).
const (
	EventBlockJobCompleted = "BLOCK_JOB_COMPLETED"
	EventBlockJobCancelled = "BLOCK_JOB_CANCELLED"
	EventBlockJobError     = "BLOCK_JOB_ERROR"
	EventJobStatusChange   = "JOB_STATUS_CHANGE"
)

// JobStatus is the state of a job (QAPI JobStatus).
type JobStatus string

// The job states blockstor tells apart.
const (
	JobCreated   JobStatus = "created"
	JobRunning   JobStatus = "running"
	JobPaused    JobStatus = "paused"
	JobReady     JobStatus = "ready"
	JobStandby   JobStatus = "standby"
	JobWaiting   JobStatus = "waiting"
	JobPending   JobStatus = "pending"
	JobAborting  JobStatus = "aborting"
	JobConcluded JobStatus = "concluded"
	JobNull      JobStatus = "null"
)

// OnErrorStop pauses a job at an I/O error instead of failing it: a job
// that met the end of its LV is resumed after the LV grew (8.2).
const OnErrorStop = "stop"

// StreamJob is block-stream: every cluster that device lacks and the
// images down to base-node's child have is copied into device, which
// then reads base-node, or nothing when BaseNode is empty, as its
// backing. A concluded stream job is dismissed before the graph is read:
// qemu-storage-daemon 9.2 crashes on query-named-block-nodes while one
// waits for its dismissal.
type StreamJob struct {
	JobID    string `json:"job-id"`
	Device   string `json:"device"`
	BaseNode string `json:"base-node,omitempty"`
	// BackingFile is the backing link written into device's header in
	// place of the base's full description; it is given only with
	// BaseNode, and a stream of the whole chain clears the link.
	BackingFile string `json:"backing-file,omitempty"`
	OnError     string `json:"on-error,omitempty"`
	// AutoDismiss false keeps a concluded job, with its error, in
	// query-block-jobs until block-job-dismiss.
	AutoDismiss bool `json:"auto-dismiss"`
}

// CommitJob is block-commit of an intermediate layer: every cluster
// that TopNode and the images down to BaseNode's overlay have is copied
// into BaseNode, which then replaces them in the graph of Device, a
// root node.
type CommitJob struct {
	JobID    string `json:"job-id"`
	Device   string `json:"device"`
	TopNode  string `json:"top-node"`
	BaseNode string `json:"base-node"`
	// BackingFile is the backing link written into the header of
	// TopNode's overlay in place of BaseNode's full description.
	BackingFile string `json:"backing-file,omitempty"`
	OnError     string `json:"on-error,omitempty"`
	AutoDismiss bool   `json:"auto-dismiss"`
}

// BlockJobInfo is one entry of query-block-jobs.
type BlockJobInfo struct {
	Type string `json:"type"`
	// Device is the job's id when the job was started with one.
	Device string    `json:"device"`
	Status JobStatus `json:"status"`
	Len    int64     `json:"len"`
	Offset int64     `json:"offset"`
	Busy   bool      `json:"busy"`
	Paused bool      `json:"paused"`
	Ready  bool      `json:"ready"`
	// IOStatus is ok, failed or nospace; a job stopped by on-error is
	// paused with failed or nospace.
	IOStatus string `json:"io-status,omitempty"`
	// Error is set on a concluded job that failed.
	Error string `json:"error,omitempty"`
}

// BlockJobEvent is the data of BLOCK_JOB_COMPLETED and
// BLOCK_JOB_CANCELLED.
type BlockJobEvent struct {
	Type   string `json:"type"`
	Device string `json:"device"`
	Len    int64  `json:"len"`
	Offset int64  `json:"offset"`
	Error  string `json:"error,omitempty"`
}

// BlockJobErrorEvent is the data of BLOCK_JOB_ERROR.
type BlockJobErrorEvent struct {
	Device    string `json:"device"`
	Operation string `json:"operation"`
	Action    string `json:"action"`
}

// JobStatusChangeEvent is the data of JOB_STATUS_CHANGE.
type JobStatusChangeEvent struct {
	ID     string    `json:"id"`
	Status JobStatus `json:"status"`
}

// BlockStream starts a stream job.
func (c *Client) BlockStream(ctx context.Context, job *StreamJob) error {
	return c.Execute(ctx, "block-stream", job, nil)
}

// BlockCommit starts an intermediate commit job.
func (c *Client) BlockCommit(ctx context.Context, job *CommitJob) error {
	return c.Execute(ctx, "block-commit", job, nil)
}

// QueryBlockJobs lists the daemon's block jobs.
func (c *Client) QueryBlockJobs(ctx context.Context) ([]BlockJobInfo, error) {
	var out []BlockJobInfo

	err := c.Execute(ctx, "query-block-jobs", nil, &out)

	return out, err
}

// BlockJobPause pauses the job id; its copy stops at the next request.
func (c *Client) BlockJobPause(ctx context.Context, id string) error {
	return c.Execute(ctx, "block-job-pause", map[string]any{keyDevice: id}, nil)
}

// BlockJobResume resumes the job id, paused by a caller or by on-error.
func (c *Client) BlockJobResume(ctx context.Context, id string) error {
	return c.Execute(ctx, "block-job-resume", map[string]any{keyDevice: id}, nil)
}

// BlockJobCancel cancels the job id; the graph stays as before it.
func (c *Client) BlockJobCancel(ctx context.Context, id string) error {
	return c.Execute(ctx, "block-job-cancel", map[string]any{keyDevice: id, "force": true}, nil)
}

// BlockJobDismiss removes the concluded job id from the job list.
func (c *Client) BlockJobDismiss(ctx context.Context, id string) error {
	return c.Execute(ctx, "block-job-dismiss", map[string]any{keyID: id}, nil)
}
