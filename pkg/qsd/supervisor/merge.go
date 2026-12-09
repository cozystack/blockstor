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
	// writable are the frozen layers the merge reopened read-write in
	// the daemon, by id: a commit's base and the frozen layer above its
	// top. They are reopened read-only once the job ends.
	writable []string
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
		// The base's device path is the backing link written into the
		// top's header (S4); a stream of the whole chain clears it.
		base, backingFile := "", ""
		if i > 0 {
			base, backingFile = running.layers[i-1].format, running.spec.Backing[i-1].Image
		}

		err = monitor.BlockStream(ctx, &qmp.StreamJob{
			JobID: mergeJob, Device: running.format, BaseNode: base, BackingFile: backingFile,
			OnError: qmp.OnErrorStop, AutoDismiss: false,
		})
	case want.Kind == MergeCommit && (i+1 >= len(running.spec.Backing) || running.spec.Backing[i+1].ID != want.Into):
		err = errors.Wrapf(errNoMerge, "%s is not the layer right above %s", want.Into, want.Layer)
	case want.Kind == MergeCommit:
		err = v.startCommit(ctx, running, i)
	default:
		err = errors.Wrapf(errNoMerge, "kind %q", want.Kind)
	}

	if err != nil {
		run.fail(err.Error())

		return errors.Wrapf(errors.Join(err, v.sealMerge(ctx, running)), "qsd: start the merge of %s", v.rec.Spec.Name)
	}

	v.sup.logChange("started a merge", "volume", v.rec.Spec.Name, "kind", want.Kind, "layer", want.Layer)

	return nil
}

// startCommit starts the intermediate commit of the layer right above
// the layer at index i of the running graph into it (8.2). The daemon
// opened both frozen layers the commit writes read-only, protocol node
// and qcow2 node: its base H, and the frozen layer O above the
// committed one, whose header the commit rewrites at its end. QEMU
// reopens the base read-write by itself only through the children that
// inherit its options, and a protocol node added on its own is not one,
// so the commit would fail with "Block node is read-only" (Z2). Both
// layers are reopened read-write first, with the options they were
// opened with, once the coordinator made their LVs writable and this
// node refreshed its mappings (S5); a reopen of a mapping that is still
// read-only fails, and the merge is started again later. A top over the
// committed layer is writable already. The layers are reopened
// read-only when the job ends (sealMerge). The base's device path is
// the backing link the commit writes into the header of the layer
// above the committed one (S4).
func (v *volume) startCommit(ctx context.Context, running *liveGraph, i int) error {
	written := []string{running.spec.Backing[i].ID}
	if i+2 < len(running.spec.Backing) {
		written = append(written, running.spec.Backing[i+2].ID)
	}

	// Recorded before the reopen: one whose answer was lost may have
	// taken, and a reopen read-only of a layer that is still read-only
	// changes nothing.
	v.merge.writable = written

	err := reopenLayers(ctx, running, written, false)
	if err != nil {
		v.sup.logInfo("the commit's layers were not reopened read-write", "volume", v.rec.Spec.Name,
			"layers", written, "nodes", reopenedNodes(running, written), "err", err)

		return errors.Wrap(err, "qsd: reopen the commit's layers read-write")
	}

	v.sup.logInfo("reopened the commit's layers read-write", "volume", v.rec.Spec.Name, "layers", written,
		"nodes", reopenedNodes(running, written))

	return errors.WithStack(running.handle.QMP().BlockCommit(ctx, &qmp.CommitJob{
		JobID: mergeJob, Device: running.format, TopNode: running.layers[i+1].format,
		BaseNode: running.layers[i].format, BackingFile: running.spec.Backing[i].Image,
		OnError: qmp.OnErrorStop, AutoDismiss: false,
	}))
}

// reopenLayers reopens the nodes of the running graph's layers ids
// read-only or read-write, in one blockdev-reopen, with the options the
// daemon opened them with; a layer the graph no longer has is left out.
func reopenLayers(ctx context.Context, running *liveGraph, ids []string, readOnly bool) error {
	var options []map[string]any

	for _, id := range ids {
		if i := layerIndex(&running.spec, id); i >= 0 {
			options = append(options, layerOptions(running, i, readOnly)...)
		}
	}

	if len(options) == 0 {
		return nil
	}

	return errors.WithStack(running.handle.QMP().BlockdevReopen(ctx, options))
}

// reopenedNodes are the format nodes of the running graph's layers ids
// that a reopen touches, for the log.
func reopenedNodes(running *liveGraph, ids []string) []string {
	var out []string

	for _, id := range ids {
		if i := layerIndex(&running.spec, id); i >= 0 {
			out = append(out, running.layers[i].format)
		}
	}

	return out
}

// layerOptions are the complete options of the nodes of the layer at
// index i of the running graph, read-only as readOnly says, over the
// layer under it as it runs now. A layer the daemon was started over
// has the nodes of daemon.LayerNodes; one a switch froze keeps the
// names and the options of the top it was (S4).
func layerOptions(running *liveGraph, i int, readOnly bool) []map[string]any {
	frozen, pair := running.spec.Backing[i], running.layers[i]

	var backing any
	if i > 0 {
		backing = running.layers[i-1].format
	}

	if pair.protocol == daemon.LayerProtocol(frozen.ID) && pair.format == daemon.LayerFormat(frozen.ID) {
		return daemon.LayerNodes(&running.spec, frozen, backing, readOnly)
	}

	return daemon.FrozenTopNodes(&running.spec, frozen.Image, pair.protocol, pair.format, backing, readOnly)
}

// closeWritable reopens read-only the layers the merge reopened
// read-write, as the running graph has them now.
func (v *volume) closeWritable(ctx context.Context, running *liveGraph) error {
	run := v.merge
	if run == nil || len(run.writable) == 0 {
		return nil
	}

	nodes := reopenedNodes(running, run.writable)

	err := reopenLayers(ctx, running, run.writable, true)
	if err != nil {
		v.sup.logInfo("the merge's layers were not reopened read-only", "volume", v.rec.Spec.Name,
			"layers", run.writable, "nodes", nodes, "err", err)

		return errors.Wrapf(err, "qsd: reopen the layers of the merge of %s read-only", v.rec.Spec.Name)
	}

	v.sup.logInfo("reopened the merge's layers read-only", "volume", v.rec.Spec.Name, "layers", run.writable,
		"nodes", nodes)

	run.writable = nil

	return nil
}

// sealMerge reopens read-only the layers a merge that ended reopened
// read-write. A daemon that cannot is quit: no frozen layer stays
// writable in it (rule 1), and the daemon the converge starts on the
// record opens every frozen layer read-only and reads the same (rule 3).
func (v *volume) sealMerge(ctx context.Context, running *liveGraph) error {
	err := v.closeWritable(ctx, running)
	if err != nil {
		v.reviveOnRecord(ctx, "the merge's layers do not reopen read-only", err)
	}

	return err
}

// reviveOnRecord quits the daemon, whose graph is not known any more;
// the converge starts one on the record.
func (v *volume) reviveOnRecord(ctx context.Context, why string, err error) {
	v.sup.logInfo(why+"; restarting the daemon on the record", "volume", v.rec.Spec.Name, "err", err)
	v.stopWatcher()

	if v.quitOrKill(ctx) {
		v.exitedUnserved = true
	}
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

		return v.sealMerge(ctx, running)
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
	// A job that ended without a change leaves the graph as it was, and
	// a commit's layers are reopened read-only over it.
	switch {
	case job.Error != "":
		run.fail(job.Error)

		return v.sealMerge(ctx, running)
	case job.Offset < job.Len:
		run.fail("cancelled")

		return v.sealMerge(ctx, running)
	}

	gone := layerIndex(&running.spec, run.status.Layer)
	if run.status.Kind == MergeCommit {
		gone = layerIndex(&running.spec, run.status.Into)
	}

	if gone < 0 {
		run.fail("the merged layer is not in the running graph")

		return v.sealMerge(ctx, running)
	}

	dropped := running.layers[gone]
	running.spec.Backing = slices.Delete(slices.Clone(running.spec.Backing), gone, gone+1)
	running.layers = slices.Delete(slices.Clone(running.layers), gone, gone+1)
	running.verified = false

	// A completed commit left the layer above over its base: the two are
	// reopened read-only in that graph, before it is read back, which
	// checks every layer read-only.
	err = v.closeWritable(ctx, running)
	if err == nil {
		err = errors.Join(monitor.BlockdevDel(ctx, dropped.format), monitor.BlockdevDel(ctx, dropped.protocol))
	}

	if err == nil {
		err = v.verifyGraph(ctx, running)
	}

	if err != nil {
		// What the daemon runs is not known: a revive opens the record,
		// which reads the same (rule 3), and the job starts again.
		v.reviveOnRecord(ctx, "the merged graph does not read back", err)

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
