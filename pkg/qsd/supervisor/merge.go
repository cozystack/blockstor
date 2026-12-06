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

package supervisor

import (
	"context"
	"slices"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/qmp"
)

// The kinds of a merge (docs/shared-lun-snapshots.md S15).
const (
	MergeStream = "stream"
	MergeCommit = "commit"
)

// The states of a merge in its daemon.
const (
	MergeRunning = "running"
	// MergePaused: the job is paused, by the supervisor while the
	// device is held for growth, or by QEMU at an I/O error under
	// on-error stop.
	MergePaused = "paused"
	// MergeDone: the job completed and the daemon's graph lacks the
	// merged layer; the record still has it until the controller
	// writes the result.
	MergeDone = "done"
	// MergeFailed: the job ended with an error, or cannot start on the
	// running graph; it is started again on the next pass.
	MergeFailed = "failed"
)

// mergeBackoff is how many retry intervals a failed merge waits before
// it starts again.
const mergeBackoff = 10

// mergeJob is the job id of a volume's merge; a daemon serves one
// volume and runs at most one merge.
const mergeJob = "merge"

// MergeSpec is the merge the volume's writer runs (8.2), by layer ids:
// Layer is H, the hidden layer merged away; Into is D, the layer whose
// content survives. For a stream D is the top, and H the last layer of
// the chain; for a commit D is the frozen layer C right above H.
type MergeSpec struct {
	Kind  string `json:"kind"`
	Layer string `json:"layer"`
	Into  string `json:"into,omitempty"`
}

// MergeStatus is a merge as the volume's status shows it.
type MergeStatus struct {
	MergeSpec

	State string `json:"state"`
	// Offset and Len are the job's progress, in bytes.
	Offset int64  `json:"offset,omitempty"`
	Len    int64  `json:"len,omitempty"`
	Error  string `json:"error,omitempty"`
}

// mergeRun is the merge of the running daemon.
type mergeRun struct {
	handle Handle
	status MergeStatus
	// cancelling: the job is being cancelled, for a record that no
	// longer asks for it.
	cancelling bool
	// failedAt is when the merge failed.
	failedAt time.Time
	// stoppedAt is the size of the job's target LV when QEMU stopped the
	// job at an I/O error; the job is resumed once the LV grew.
	stoppedAt int64
}

// fail records that the merge failed, and why.
func (m *mergeRun) fail(why string) {
	m.status.State, m.status.Error, m.failedAt = MergeFailed, why, time.Now()
}

// active reports whether the job still runs in the daemon.
func (m *mergeRun) active() bool {
	return m != nil && (m.status.State == MergeRunning || m.status.State == MergePaused)
}

// errNoMerge: the merge does not fit the running graph.
var errNoMerge = errors.New("qsd: the merge does not fit the running graph")

// unaskedMerge: this daemon runs a job the record does not ask for.
func (v *volume) unaskedMerge() bool {
	want := v.rec.Spec.Merge

	return v.merge.active() && (want == nil || *want != v.merge.status.MergeSpec)
}

// mergePending reports whether the merge needs another pass: a job that
// runs, or one asked for that is not done.
func (v *volume) mergePending() bool {
	if v.merge != nil && v.merge.handle != v.handle {
		return v.rec.Spec.Merge != nil
	}

	if v.merge.active() {
		return true
	}

	want := v.rec.Spec.Merge

	return want != nil && (v.merge == nil || v.merge.status.MergeSpec != *want || v.merge.status.State != MergeDone)
}

// serveMerge takes the merge one step. A merge runs beside the
// consumer's I/O: what goes wrong with it shows in its own status and is
// retried, and the volume is served all the same.
func (v *volume) serveMerge(ctx context.Context) {
	err := v.driveMerge(ctx)
	if err != nil {
		v.sup.logf("drive the merge", "volume", v.rec.Spec.Name, "err", err)
	}

	v.syncBaseGrowth(ctx)
}

// driveMerge takes the volume's merge one step (8.2): it follows the
// running job, cancels one the record no longer asks for, and starts the
// recorded one on a running graph that is the record.
func (v *volume) driveMerge(ctx context.Context) error {
	if v.merge != nil && v.merge.handle != v.handle {
		// The job ended with its daemon; a revive opens the recorded
		// graph and the job starts again from the beginning.
		v.merge = nil
	}

	running := v.live()
	if running == nil {
		return nil
	}

	want := v.rec.Spec.Merge

	if v.merge.active() {
		err := v.followMerge(ctx, running, want)
		if want == nil && !v.merge.active() {
			v.merge = nil
		}

		return err
	}

	if want == nil {
		v.merge = nil

		return nil
	}

	if !v.mayStartMerge(running, want) {
		return nil
	}

	if v.staleBase(running, want) {
		// A cancelled commit wrote H too: a daemon that opened H before
		// its generation was raised may hold H's metadata as that
		// commit left it, so it is revived on the record first (S25).
		v.sup.logInfo("the base was opened at an older generation; restarting the daemon on the record",
			"volume", v.rec.Spec.Name, "base", want.Layer)
		v.stopWatcher()

		if v.quitOrKill(ctx) {
			v.exitedUnserved = true
		}

		return nil
	}

	return v.startMerge(ctx, running, want)
}

// staleBase reports whether want is a commit into a base the running
// daemon opened at another generation than the record names.
func (v *volume) staleBase(running *liveGraph, want *MergeSpec) bool {
	return want.Kind == MergeCommit && running.opened[want.Layer] != v.rec.Spec.Generations[want.Layer]
}

// mayStartMerge reports whether the merge want may start on the running
// graph: it is not done, a failed one has waited, and the daemon runs the
// record.
func (v *volume) mayStartMerge(running *liveGraph, want *MergeSpec) bool {
	if v.merge != nil && v.merge.status.MergeSpec == *want && v.merge.status.State == MergeDone {
		return false
	}

	// A failed merge starts again, after a pause that keeps a merge
	// failing at once from running in a loop.
	if v.merge != nil && v.merge.status.State == MergeFailed && time.Since(v.merge.failedAt) < mergeBackoff*v.sup.retry() {
		return false
	}

	return running.verified && sameGraph(&running.spec, &v.rec.Spec.Spec)
}

// startMerge starts the job of want on the running graph.
func (v *volume) startMerge(ctx context.Context, running *liveGraph, want *MergeSpec) error {
	run := &mergeRun{handle: v.handle, status: MergeStatus{MergeSpec: *want, State: MergeRunning}}
	v.merge = run

	monitor := running.handle.QMP()

	var err error

	switch i := layerIndex(&running.spec, want.Layer); {
	case i < 0:
		err = errors.Wrapf(errNoMerge, "no layer %s", want.Layer)
	case want.Kind == MergeStream && i != len(running.spec.Backing)-1:
		err = errors.Wrapf(errNoMerge, "%s is not the last layer", want.Layer)
	case want.Kind == MergeStream:
		base := ""
		if i > 0 {
			base = running.layers[i-1].format
		}

		err = monitor.BlockStream(ctx, &qmp.StreamJob{
			JobID: mergeJob, Device: running.format, BaseNode: base, OnError: qmp.OnErrorStop, AutoDismiss: false,
		})
	case want.Kind == MergeCommit && (i+1 >= len(running.spec.Backing) || running.spec.Backing[i+1].ID != want.Into):
		err = errors.Wrapf(errNoMerge, "%s is not the layer right above %s", want.Into, want.Layer)
	case want.Kind == MergeCommit:
		err = monitor.BlockCommit(ctx, &qmp.CommitJob{
			JobID: mergeJob, Device: running.format, TopNode: running.layers[i+1].format,
			BaseNode: running.layers[i].format, OnError: qmp.OnErrorStop, AutoDismiss: false,
		})
	default:
		err = errors.Wrapf(errNoMerge, "kind %q", want.Kind)
	}

	if err != nil {
		run.fail(err.Error())

		return errors.Wrapf(err, "qsd: start the merge of %s", v.rec.Spec.Name)
	}

	v.sup.logChange("started a merge", "volume", v.rec.Spec.Name, "kind", want.Kind, "layer", want.Layer)

	return nil
}

// followMerge reads the running job back and acts on its state.
func (v *volume) followMerge(ctx context.Context, running *liveGraph, want *MergeSpec) error {
	run := v.merge
	monitor := running.handle.QMP()

	jobs, err := monitor.QueryBlockJobs(ctx)
	if err != nil {
		return errors.Wrapf(err, "qsd: read the merge of %s", v.rec.Spec.Name)
	}

	i := slices.IndexFunc(jobs, func(j qmp.BlockJobInfo) bool { return j.Device == mergeJob })
	if i < 0 {
		run.fail("the job is gone")

		return nil
	}

	job := jobs[i]
	run.status.Offset, run.status.Len = job.Offset, job.Len

	if job.Status == qmp.JobConcluded {
		return v.concludeMerge(ctx, running, &job)
	}

	if !run.cancelling && (want == nil || *want != run.status.MergeSpec) {
		run.cancelling = true

		return errors.Wrapf(monitor.BlockJobCancel(ctx, mergeJob), "qsd: cancel the merge of %s", v.rec.Spec.Name)
	}

	run.status.State = MergeRunning
	if job.Paused || job.Status == qmp.JobPaused {
		run.status.State = MergePaused
	}

	// A job started, or resumed, while a reason holds it is paused.
	if run.status.State == MergeRunning && v.jobs.held() {
		return errors.Wrapf(monitor.BlockJobPause(ctx, mergeJob), "qsd: pause the merge of %s", v.rec.Spec.Name)
	}

	return v.resumeMerge(ctx, monitor, &job)
}

// resumeMerge resumes a job that waits for nothing any more: one paused
// for a growth hold that has ended, and one QEMU stopped at an I/O error
// once the LV it writes grew (8.2).
func (v *volume) resumeMerge(ctx context.Context, monitor QMP, job *qmp.BlockJobInfo) error {
	run := v.merge
	if run.status.State != MergePaused || v.jobs.held() {
		return nil
	}

	if job.IOStatus != "" && job.IOStatus != "ok" {
		size, err := v.sup.Host.DeviceBytes(v.mergeTarget())
		if err != nil {
			return errors.WithStack(err)
		}

		if run.stoppedAt == 0 {
			run.stoppedAt = size

			return nil
		}

		if size <= run.stoppedAt {
			return nil
		}

		run.stoppedAt = 0
	}

	return errors.Wrapf(monitor.BlockJobResume(ctx, mergeJob), "qsd: resume the merge of %s", v.rec.Spec.Name)
}

// mergeTarget is the image the merge writes: the top for a stream, H for
// a commit.
func (v *volume) mergeTarget() string {
	spec := &v.rec.Spec

	if spec.Merge != nil && spec.Merge.Kind == MergeCommit {
		if i := layerIndex(&spec.Spec, spec.Merge.Layer); i >= 0 {
			return spec.Backing[i].Image
		}
	}

	return spec.Image
}

// concludeMerge ends a concluded job. It is dismissed before anything
// reads the graph: qemu-storage-daemon crashes on a read of the named
// nodes while a concluded stream job waits for its dismissal. A job that
// completed leaves the daemon's graph without the merged layer: the
// running graph drops it, the layer's nodes are deleted, and the graph is
// read back.
func (v *volume) concludeMerge(ctx context.Context, running *liveGraph, job *qmp.BlockJobInfo) error {
	run := v.merge
	monitor := running.handle.QMP()

	err := monitor.BlockJobDismiss(ctx, mergeJob)
	if err != nil {
		return errors.Wrapf(err, "qsd: dismiss the merge of %s", v.rec.Spec.Name)
	}

	// A job asked to cancel may have completed before the cancel took:
	// QEMU reports a cancelled job with an error, so a job that
	// concluded without one changed the graph, whatever was asked.
	switch {
	case job.Error != "":
		run.fail(job.Error)

		return nil
	case job.Offset < job.Len:
		run.fail("cancelled")

		return nil
	}

	gone := layerIndex(&running.spec, run.status.Layer)
	if run.status.Kind == MergeCommit {
		gone = layerIndex(&running.spec, run.status.Into)
	}

	if gone < 0 {
		run.fail("the merged layer is not in the running graph")

		return nil
	}

	dropped := running.layers[gone]
	running.spec.Backing = slices.Delete(slices.Clone(running.spec.Backing), gone, gone+1)
	running.layers = slices.Delete(slices.Clone(running.layers), gone, gone+1)
	running.verified = false

	err = errors.Join(monitor.BlockdevDel(ctx, dropped.format), monitor.BlockdevDel(ctx, dropped.protocol))
	if err == nil {
		err = v.verifyGraph(ctx, running)
	}

	if err != nil {
		// What the daemon runs is not known: a revive opens the record,
		// which reads the same (rule 3), and the job starts again.
		v.sup.logInfo("the merged graph does not read back; restarting the daemon on the record",
			"volume", v.rec.Spec.Name, "err", err)
		v.stopWatcher()

		if v.quitOrKill(ctx) {
			v.exitedUnserved = true
		}

		return errors.Wrapf(err, "qsd: the merge of %s", v.rec.Spec.Name)
	}

	run.status.State = MergeDone
	v.sup.logChange("completed a merge", "volume", v.rec.Spec.Name, "kind", run.status.Kind,
		"layer", run.status.Layer)

	return nil
}

// mergedAhead reports whether the running graph is the record less the
// layer a completed merge dropped: the daemon runs the merge's result
// while the controller has not written it yet (8.2), and the daemon is
// kept as it is.
func (v *volume) mergedAhead(running *liveGraph) bool {
	run := v.merge
	if run == nil || run.handle != v.handle || run.status.State != MergeDone {
		return false
	}

	rec := v.rec.Spec.Spec

	gone := layerIndex(&rec, run.status.Layer)
	if run.status.Kind == MergeCommit {
		gone = layerIndex(&rec, run.status.Into)
	}

	if gone < 0 {
		return false
	}

	rec.Backing = slices.Delete(slices.Clone(rec.Backing), gone, gone+1)

	return sameGraph(&running.spec, &rec)
}

// pauseMerge pauses or resumes the merge job of the daemon handle, if it
// runs one. A daemon without a job answers an error, which changes
// nothing; a resume that failed is retried by the merge's next pass.
func pauseMerge(ctx context.Context, handle Handle, pause bool) {
	if !running(handle) {
		return
	}

	monitor := handle.QMP()
	if monitor == nil {
		return
	}

	if pause {
		_ = monitor.BlockJobPause(ctx, mergeJob)
	} else {
		_ = monitor.BlockJobResume(ctx, mergeJob)
	}
}

// layerIndex is the place of the layer id in spec's chain; -1 when the
// chain does not have it.
func layerIndex(spec *daemon.Spec, id string) int {
	return slices.IndexFunc(spec.Backing, func(l daemon.Layer) bool { return l.ID == id })
}

// mergeStatus is the merge as a status shows it; nil without one.
func (v *volume) mergeStatus() *MergeStatus {
	if v.merge == nil || v.merge.handle != v.handle {
		return nil
	}

	st := v.merge.status

	return &st
}
