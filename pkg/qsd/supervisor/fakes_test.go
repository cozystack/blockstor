// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/dm"
	"github.com/cozystack/blockstor/pkg/qsd/holders"
	"github.com/cozystack/blockstor/pkg/qsd/qmp"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/qsd/vdpa"
)

var (
	errFake   = errors.New("fake failure")
	errKilled = errors.New("fake: killed by SIGKILL")
	errDied   = errors.New("fake: died by itself")
)

// world is the fake kernel and daemons of one node.
type world struct {
	mu sync.Mutex

	// kernel
	vduse     map[string]bool   // VDUSE devices
	disks     map[string]string // VDUSE name -> disk
	diskBytes map[string]int64
	inflight  map[string]int64
	flushes   map[string]int64
	noDebugfs bool
	// holders are the processes that hold the consumer's device.
	holders []holders.FD
	// scans counts the walks of every process; walkUnreadable makes a
	// walk say a process could not be read, hostPIDErr is OthersVisible's.
	scans          int
	walkUnreadable bool
	hostPIDErr     error
	maxKiB         map[string]int64
	lvBytes        map[string]int64 // image path -> size
	dms            map[string]*fakeDM
	// devnums are the device numbers of the disks; the kernel prints a
	// table back with them in place of the paths it was given.
	devnums map[string]string
	// dmGate holds every changing call on a device-mapper device, and a
	// flush of a device path, until it closes, ignoring the call's
	// context: a suspend or a writeback that waits for requests nothing
	// answers.
	dmGate map[string]chan struct{}
	// gated counts the calls that waited at a gate.
	gated int
	// servedBy names the VDUSE device under a device-mapper device;
	// a suspend or resume of one that has it waits, ignoring the call's
	// context, until a daemon of it runs: requests below the device are
	// answered by nothing else (Q5).
	servedBy map[string]string
	// onResume runs when a resume starts.
	onResume func()
	// resumeFails is how many resumes of a device fail, as one that
	// does not return within the timeout.
	resumeFails map[string]int
	loops       map[string]int // device path -> loop devices on it
	loopsErr    error

	// daemons
	attached []daemon.Spec
	killed   []string
	detached []string
	quit     []string
	handles  []*fakeHandle
	failOn   daemon.Kind
	onKill   func(name string)
	quitGate chan struct{}
	// detachGate, when set, holds every Detach after it is logged, as
	// a `vdpa dev del` that waits for requests in flight.
	detachGate chan struct{}
	// quitFail makes a quit of daemons of this kind fail, as one that
	// does not stop within the timeout.
	quitFail daemon.Kind
	// refuseJobs makes a block job fail to start.
	refuseJobs bool
	// refuseWritable fails a blockdev-reopen to read-write, as QEMU
	// does on a mapping still read-only; refuseReadOnly one back to
	// read-only.
	refuseWritable, refuseReadOnly bool
	// reopens are the options of every blockdev-reopen, in order.
	reopens [][]map[string]any
	// cancel is how a block job takes a cancel: "" concludes it at
	// once, cancelAborting leaves it aborting until the test concludes
	// it, cancelTooLate finds it completed and refuses.
	cancel string
	// qmpGate holds every query of the write offsets until it closes.
	qmpGate chan struct{}
	// qmpGates holds the queries of one volume's daemons, as a frozen
	// daemon that does not answer.
	qmpGates map[string]chan struct{}
	// qmpHang holds every query until it closes, past the caller's
	// context: something below the call that nothing ends.
	qmpHang chan struct{}
	// doubleOpen lists the volumes a daemon was started on while
	// another daemon of the same volume still ran.
	doubleOpen []string
	// faults are the failures of a daemon's switch to a new top.
	faults graphFaults
	// switches are the switches of daemons to a new top, with the
	// devices suspended at each.
	switches []switchSeen
	// switchGates hold the switch of a volume's daemon until they close.
	switchGates map[string]chan struct{}

	calls []string
}

type fakeDM struct {
	table     string
	suspended bool
	open      int
	uuid      string
}

func newWorld() *world {
	return &world{
		vduse: map[string]bool{}, disks: map[string]string{}, diskBytes: map[string]int64{},
		inflight: map[string]int64{}, flushes: map[string]int64{}, maxKiB: map[string]int64{},
		lvBytes: map[string]int64{},
		dms:     map[string]*fakeDM{}, loops: map[string]int{},
		devnums: map[string]string{"/dev/vdz": "252:0", "/dev/vdy": "252:16"},
		dmGate:  map[string]chan struct{}{},
	}
}

func (w *world) DeviceNumber(path string) (string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if n, ok := w.devnums[path]; ok {
		return n, nil
	}

	return "", errNoDevice
}

// --- Daemons ---

type fakeHandle struct {
	w      *world
	name   string
	kind   daemon.Kind
	exited chan struct{}
	once   sync.Once
	// subs are the event subscriptions, under w.mu.
	subs []chan qmp.Event
	qmp  *fakeQMP
	// exitErr is how the daemon ended: errKilled after a Kill, nil
	// after its own quit.
	exitErr error
}

func (h *fakeHandle) Exited() <-chan struct{} { return h.exited }

func (h *fakeHandle) ExitErr() error {
	<-h.exited

	h.w.mu.Lock()
	defer h.w.mu.Unlock()

	return h.exitErr
}

func (h *fakeHandle) QMP() supervisor.QMP { return h.qmp }

func (h *fakeHandle) Subscribe() (<-chan qmp.Event, func()) {
	h.w.mu.Lock()
	defer h.w.mu.Unlock()

	events := make(chan qmp.Event, 16)

	select {
	case <-h.exited:
		close(events)

		return events, func() {}
	default:
	}

	h.subs = append(h.subs, events)

	return events, func() {
		h.w.mu.Lock()
		defer h.w.mu.Unlock()

		if i := slices.Index(h.subs, events); i >= 0 {
			h.subs = slices.Delete(h.subs, i, i+1)
			close(events)
		}
	}
}

// emit sends an event to every subscription.
func (h *fakeHandle) emit(ev qmp.Event) {
	h.w.mu.Lock()
	defer h.w.mu.Unlock()

	for _, sub := range h.subs {
		sub <- ev
	}
}

func (h *fakeHandle) die() {
	h.once.Do(func() {
		close(h.exited)

		h.w.mu.Lock()
		defer h.w.mu.Unlock()

		for _, sub := range h.subs {
			close(sub)
		}

		h.subs = nil
	})
}

func (w *world) Attach(_ context.Context, spec *daemon.Spec) (supervisor.Handle, string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	full := spec.WithDefaults()
	w.log("attach " + string(full.Kind))

	if full.Kind == w.failOn {
		return nil, "", errFake
	}

	if w.live(spec.Name) {
		w.doubleOpen = append(w.doubleOpen, spec.Name)
	}

	w.attached = append(w.attached, *spec)
	w.vduse[spec.Name] = true

	if w.disks[spec.Name] == "" {
		w.disks[spec.Name] = "/dev/vdz"
		w.diskBytes["/dev/vdz"] = full.Size
		w.maxKiB["/dev/vdz"] = 1280
	}

	h := &fakeHandle{
		w: w, name: spec.Name, kind: full.Kind, exited: make(chan struct{}),
		qmp: &fakeQMP{w: w, name: spec.Name, disk: w.disks[spec.Name]},
	}
	h.qmp.startGraph(&full)
	w.handles = append(w.handles, h)

	return h, w.disks[spec.Name], nil
}

func (w *world) Detach(_ context.Context, handle supervisor.Handle) error {
	h := handle.(interface{ Exited() <-chan struct{} })
	fh := unwrapHandle(h)

	w.mu.Lock()
	w.log("detach " + string(fh.kind))
	gate := w.detachGate
	w.mu.Unlock()

	if gate != nil {
		<-gate
	}

	w.mu.Lock()
	w.detached = append(w.detached, fh.name)
	delete(w.vduse, fh.name)
	delete(w.disks, fh.name)
	w.mu.Unlock()

	fh.die()

	return nil
}

func (w *world) Quit(_ context.Context, handle supervisor.Handle) error {
	fh := unwrapHandle(handle)

	w.mu.Lock()
	gate := w.quitGate
	w.log("quit " + string(fh.kind))
	w.quit = append(w.quit, fh.name)
	w.mu.Unlock()

	if gate != nil {
		<-gate
	}

	w.mu.Lock()
	fail := w.quitFail != "" && fh.kind == w.quitFail
	w.mu.Unlock()

	if fail {
		return errFake
	}

	fh.die()

	return nil
}

func (w *world) Kill(handle supervisor.Handle) {
	fh := unwrapHandle(handle)

	w.mu.Lock()
	w.log("kill " + string(fh.kind))
	w.killed = append(w.killed, fh.name)

	select {
	case <-fh.exited:
	default:
		fh.exitErr = errKilled
	}
	onKill := w.onKill
	w.mu.Unlock()

	if onKill != nil {
		onKill(fh.name)
	}

	fh.die()
}

// unwrapHandle finds the fake inside the supervisor's drain wrapper.
func unwrapHandle(h any) *fakeHandle {
	if fh, ok := h.(*fakeHandle); ok {
		return fh
	}

	if inner, ok := h.(interface{ Unwrap() supervisor.Handle }); ok {
		return unwrapHandle(inner.Unwrap())
	}

	panic("foreign handle")
}

// --- QMP ---

type fakeQMP struct {
	w         *world
	name      string
	disk      string
	highest   int64
	threshold []int64
	resized   []int64
	// thresholdNodes are the nodes the thresholds were armed on.
	thresholdNodes []string
	// nodes and export are the daemon's block graph.
	nodes  map[string]*fakeNode
	export string
	// job is the daemon's block job, nil without one.
	job *fakeJob
	// layerHighest is the highest written offset of protocol nodes
	// other than the top's.
	layerHighest map[string]int64
}

func (q *fakeQMP) QueryNodeStats(ctx context.Context) ([]qmp.BlockStats, error) {
	q.w.mu.Lock()
	gate, own, hang := q.w.qmpGate, q.w.qmpGates[q.name], q.w.qmpHang
	q.w.mu.Unlock()

	if hang != nil {
		<-hang
	}

	for _, g := range []chan struct{}{gate, own} {
		if g == nil {
			continue
		}

		select {
		case <-g:
		case <-ctx.Done():
			return nil, fmt.Errorf("query: %w", ctx.Err())
		}
	}

	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	var st qmp.BlockStats

	st.NodeName = daemon.NodeProtocol
	if q.export != "" {
		st.NodeName = q.nodes[q.export].file
	}

	st.Stats.WrHighestOffset = q.highest

	stats := []qmp.BlockStats{st}

	for node, highest := range q.layerHighest {
		var layer qmp.BlockStats

		layer.NodeName, layer.Stats.WrHighestOffset = node, highest
		stats = append(stats, layer)
	}

	return stats, nil
}

func (q *fakeQMP) SetWriteThreshold(_ context.Context, node string, threshold int64) error {
	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	q.threshold = append(q.threshold, threshold)
	q.thresholdNodes = append(q.thresholdNodes, node)

	return nil
}

func (q *fakeQMP) BlockResize(_ context.Context, _ string, size int64) error {
	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	q.resized = append(q.resized, size)
	q.w.diskBytes[q.disk] = size
	q.w.log("block_resize " + strconv.FormatInt(size, 10))

	return nil
}

// --- Host ---

func (w *world) VDUSEExists(name string) (bool, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.vduse[name], nil
}

func (w *world) Disk(name string) (string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if d := w.disks[name]; d != "" {
		return d, nil
	}

	return "", vdpa.ErrNoDisk
}

func (w *world) Inflight(disk string) (int64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.inflight[disk], nil
}

func (w *world) Flushes(disk string) (int64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.noDebugfs {
		return 0, vdpa.ErrNoDebugfs
	}

	return w.flushes[disk], nil
}

func (w *world) DiskBytes(disk string) (int64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.diskBytes[disk], nil
}

func (w *world) MaxSectorsKiB(disk string) (int64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.maxKiB[disk], nil
}

func (w *world) SetMaxSectorsKiB(disk string, kib int64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.maxKiB[disk] = kib
	w.log("max_sectors_kb " + strconv.FormatInt(kib, 10))

	return nil
}

func (w *world) DeviceBytes(path string) (int64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	size, ok := w.lvBytes[path]
	if !ok {
		return 0, errFake
	}

	return size, nil
}

func (w *world) Loops(path string) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.loops[path], w.loopsErr
}

func (w *world) FlushBuffers(path string) error {
	w.gate(path)

	w.mu.Lock()
	defer w.mu.Unlock()

	w.log("flush " + path)

	return nil
}

// --- Mapper ---

func (w *world) Create(_ context.Context, name, table string) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.log("dm create " + table)
	w.dms[name] = &fakeDM{table: w.kernelTable(table)}

	return nil
}

func (w *world) Remove(_ context.Context, name string) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.log("dm remove")
	delete(w.dms, name)

	return nil
}

func (w *world) Info(_ context.Context, name string) (dm.Info, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	d := w.dms[name]
	if d == nil {
		return dm.Info{}, dm.ErrNotFound
	}

	return dm.Info{Suspended: d.suspended, OpenCount: d.open, UUID: d.uuid}, nil
}

func (w *world) SetUUID(_ context.Context, name, uuid string) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.log("dm setuuid " + uuid)
	w.dms[name].uuid = uuid

	return nil
}

func (w *world) Table(_ context.Context, name string) (string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if d := w.dms[name]; d != nil {
		return d.table, nil
	}

	return "", dm.ErrNotFound
}

func (w *world) Reload(_ context.Context, name, table string) error {
	w.gate(name)
	w.mu.Lock()
	defer w.mu.Unlock()

	w.log("dm reload " + table)
	w.dms[name].table = w.kernelTable(table)

	return nil
}

func (w *world) Suspend(_ context.Context, name string) error {
	w.gate(name)
	w.awaitDaemon(name)
	w.mu.Lock()
	defer w.mu.Unlock()

	w.log("dm suspend")
	w.dms[name].suspended = true

	return nil
}

func (w *world) Resume(_ context.Context, name string) error {
	w.mu.Lock()
	hook := w.onResume
	w.mu.Unlock()

	if hook != nil {
		hook()
	}

	w.gate(name)
	w.awaitDaemon(name)
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.resumeFails[name] > 0 {
		w.resumeFails[name]--
		w.log("dm resume failed")

		return errFake
	}

	w.log("dm resume")
	w.dms[name].suspended = false

	return nil
}

func (w *world) ReplaceWithError(_ context.Context, name string) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.log("dm error")

	d := w.dms[name]
	fields := strings.Fields(d.table)
	d.table = fields[0] + " " + fields[1] + " error"
	d.suspended = false

	return nil
}

// --- Locks ---

// holderRdev is the device number of every fake consumer's device.
const holderRdev = 7

var errNoDevice = errors.New("no such device")

func (w *world) Rdev(path string) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if _, ok := w.dms[strings.TrimPrefix(path, "/dev/mapper/")]; !ok {
		return 0, errNoDevice
	}

	return holderRdev, nil
}

func (w *world) OthersVisible() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.hostPIDErr
}

func (w *world) Scan(rdevs map[uint64]bool) (holders.Scanned, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.scans++

	out := holders.Scanned{FDs: map[uint64][]holders.FD{}, Unreadable: w.walkUnreadable}
	if rdevs[holderRdev] {
		out.FDs[holderRdev] = slices.Clone(w.holders)
	}

	return out, nil
}

func (w *world) Refresh(_ uint64, known []holders.FD) []holders.FD {
	w.mu.Lock()
	defer w.mu.Unlock()

	var out []holders.FD

	for _, fd := range w.holders {
		if slices.ContainsFunc(known, func(k holders.FD) bool { return k.PID == fd.PID && k.FD == fd.FD }) {
			out = append(out, fd)
		}
	}

	return out
}

// crash ends the daemon of h by itself, as the OOM killer or a crash
// does: nothing asked for it.
func (w *world) crash(h *fakeHandle) {
	w.mu.Lock()
	w.log("crash " + string(h.kind))

	select {
	case <-h.exited:
	default:
		h.exitErr = errDied
	}
	w.mu.Unlock()

	h.die()
}

func (w *world) scanCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.scans
}

func (w *world) setLockErrors(walk bool, hostPID error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.walkUnreadable, w.hostPIDErr = walk, hostPID
}

// live reports whether a daemon of name runs; called with mu held.
func (w *world) live(name string) bool {
	for _, h := range w.handles {
		if h.name != name {
			continue
		}

		select {
		case <-h.exited:
		default:
			return true
		}
	}

	return false
}

func (w *world) log(call string) {
	w.calls = append(w.calls, call)
}

func (w *world) callLog() []string {
	w.mu.Lock()
	defer w.mu.Unlock()

	return append([]string(nil), w.calls...)
}

func (w *world) attachedKinds() []daemon.Kind {
	w.mu.Lock()
	defer w.mu.Unlock()

	out := make([]daemon.Kind, 0, len(w.attached))
	for _, s := range w.attached {
		out = append(out, s.WithDefaults().Kind)
	}

	return out
}

func (w *world) lastHandle() *fakeHandle {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.handles[len(w.handles)-1]
}

func (w *world) dm(name string) fakeDM {
	w.mu.Lock()
	defer w.mu.Unlock()

	if d := w.dms[name]; d != nil {
		return *d
	}

	return fakeDM{table: "<none>"}
}

// setHolders replaces the processes that hold the consumer's device.
func (w *world) setHolders(fds ...holders.FD) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.holders = fds
}

func (w *world) setOpen(name string, n int) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.dms[name].open = n
}

func (w *world) set(m map[string]int64, key string, val int64) {
	w.mu.Lock()
	defer w.mu.Unlock()

	m[key] = val
}

// kernelTable is table as the kernel prints it back; called with mu
// held.
func (w *world) kernelTable(table string) string {
	fields := strings.Fields(table)
	for i, f := range fields {
		if n, ok := w.devnums[f]; ok {
			fields[i] = n
		}
	}

	return strings.Join(fields, " ")
}

// gate waits for the gate of the device-mapper device name, if it has
// one; called without mu.
func (w *world) gate(name string) {
	w.mu.Lock()
	gate := w.dmGate[name]
	if gate != nil {
		w.gated++
	}
	w.mu.Unlock()

	if gate != nil {
		<-gate
	}
}

// awaitDaemon waits until a daemon serves the disk under the
// device-mapper device name, if servedBy names one; called without mu.
func (w *world) awaitDaemon(name string) {
	for {
		w.mu.Lock()
		vduse := w.servedBy[name]
		ok := vduse == "" || w.live(vduse)
		w.mu.Unlock()

		if ok {
			return
		}

		time.Sleep(time.Millisecond)
	}
}

// armings is how many times the image daemon last started has had a
// write threshold set.
func (w *world) armings() int {
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(w.handles) == 0 {
		return 0
	}

	return len(w.handles[len(w.handles)-1].qmp.threshold)
}
