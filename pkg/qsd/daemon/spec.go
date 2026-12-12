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

package daemon

import (
	"encoding/json"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/vdpa"
)

// Names inside every daemon's block graph.
const (
	// NodeProtocol is the node on the LV (or file); the write threshold
	// of the growth loop is armed on it. In a drain daemon it is the
	// null node.
	NodeProtocol = "proto"
	// NodeFormat is the node the export sits on: qcow2 in an image
	// daemon, raw in a drain daemon. block_resize acts on it.
	NodeFormat = "fmt"
	// NodeDebug is the error-injecting node of a drain daemon.
	NodeDebug = "dbg"
	// ExportID is the id of the vduse-blk export.
	ExportID = "exp"

	monitorID = "qmp"
)

// Keys and values of the graph's JSON.
const (
	keyDriver    = "driver"
	keyNodeName  = "node-name"
	keyFile      = "file"
	keyDiscard   = "discard"
	keyBacking   = "backing"
	keyReadOnly  = "read-only"
	discardUnmap = "unmap"
)

// Kind is the graph a daemon runs (docs/shared-lun-qcow2.md 5.3).
type Kind string

const (
	// KindImage opens the volume's qcow2 image and serves it.
	KindImage Kind = "image"
	// KindDrain never opens the LV and fails every request. It stands
	// behind a VDUSE device that must be torn down after its image
	// daemon was killed, so that the requests in flight and the control
	// messages of the teardown are answered (8.4, Q15).
	KindDrain Kind = "drain"
)

// Protocol drivers for the image.
const (
	DriverHostDevice = "host_device"
	DriverFile       = "file"
)

// AIO back ends. native needs cache.direct=on, which every daemon has.
const (
	AIONative  = "native"
	AIOThreads = "threads"
	AIOIOURing = "io_uring"
)

// LogicalBlockSize is the sector size every export announces. It is set
// explicitly rather than left to QEMU's default because an image daemon
// and a drain daemon serve the same kernel device, and the device keeps
// the geometry its first daemon gave it (Q15).
const LogicalBlockSize = 512

const (
	defaultQueues    = 4
	defaultQueueSize = 256
	maxQueues        = 64
	maxQueueSize     = 1024
	sunPathMax       = 108
	// eio is the errno a drain daemon answers every request with.
	eio = 5
	// fixedArgs is the number of arguments after the graph: chardev,
	// monitor and pidfile with their values.
	fixedArgs = 6
)

// ErrInvalidSpec is returned for a Spec that cannot be launched.
var ErrInvalidSpec = errors.New("qsd: invalid spec")

// Spec is the launch specification of one storage daemon: everything
// needed to start it again with the same graph. It is written next to
// the daemon's socket so that the supervisor can restart the daemon
// after the daemon or the supervisor itself crashed (5.4, 5.5).
type Spec struct {
	// Name is the VDUSE device name (VDUSEName).
	Name string `json:"name"`
	// Kind is the graph; empty means KindImage.
	Kind Kind `json:"kind,omitempty"`
	// Image is the path of the LV, or of a file in tests. A drain
	// daemon has none.
	Image string `json:"image,omitempty"`
	// Size is the virtual size in bytes. A drain daemon exports exactly
	// that many; an image daemon exports what the qcow2 header says,
	// which the supervisor keeps equal to it.
	Size int64 `json:"size,omitempty"`
	// Driver is DriverHostDevice (default) or DriverFile.
	Driver string `json:"driver,omitempty"`
	// AIO is the I/O back end; empty means AIONative.
	AIO string `json:"aio,omitempty"`
	// Queues is the number of virtqueues; zero means 4. It bounds what
	// can still reach the LV after a suspend (7.4).
	Queues int `json:"queues,omitempty"`
	// QueueSize is the depth of each virtqueue; zero means 256.
	QueueSize int `json:"queueSize,omitempty"`
	// Backing is the image's frozen layers, bottom to top: each opened
	// read-only with the one before it as its backing, and the last as
	// the image's backing (docs/shared-lun-snapshots.md S4). Empty for
	// an image with no chain. The image's own nodes keep NodeProtocol
	// and NodeFormat; a layer's are named by its id.
	Backing []Layer `json:"backing,omitempty"`
}

// Layer is one frozen layer under an image.
type Layer struct {
	// ID names the layer's nodes: proto-<id> and fmt-<id>.
	ID string `json:"id"`
	// Image is the layer LV's path.
	Image string `json:"image"`
}

// Same reports whether two specs launch the same daemon.
func (s *Spec) Same(other *Spec) bool {
	mine, theirs := *s, *other
	if len(mine.Backing) == 0 {
		mine.Backing = nil
	}

	if len(theirs.Backing) == 0 {
		theirs.Backing = nil
	}

	return reflect.DeepEqual(mine, theirs)
}

// LayerProtocol is the protocol node of a frozen layer.
func LayerProtocol(id string) string { return NodeProtocol + "-" + id }

// LayerFormat is the qcow2 node of a frozen layer.
func LayerFormat(id string) string { return NodeFormat + "-" + id }

// Drain is the drain daemon that may stand behind spec's device: the
// same name and export geometry, and no image.
func (s *Spec) Drain() Spec {
	full := s.withDefaults()

	return Spec{
		Name: full.Name, Kind: KindDrain, Image: "", Size: full.Size,
		Driver: full.Driver, AIO: full.AIO, Queues: full.Queues, QueueSize: full.QueueSize,
	}
}

// WithDefaults returns the spec with its zero fields filled.
func (s *Spec) WithDefaults() Spec { return s.withDefaults() }

// InflightBound is the most that can be below a device of this spec at
// once when no request is larger than maxRequest bytes: every slot of
// every virtqueue holding a request of the largest size (7.4).
func (s *Spec) InflightBound(maxRequest int64) int64 {
	full := s.withDefaults()

	return int64(full.Queues) * int64(full.QueueSize) * maxRequest
}

// Layout places a daemon's files under one state root, which in the
// QSD pod is the hostPath /run/blockstor/qsd shared with the satellite.
// /run is cleared by a reboot, as are the kernel devices the files
// refer to.
type Layout struct {
	Root string
	// TestStallDrain is a fault for tests only: the drain daemon of the
	// VDUSE device of this name completes no request, as a drain graph
	// that does not answer. It exists to exercise a removal that cannot
	// drain on a stand; never set it where volumes matter.
	TestStallDrain string
}

// Socket is the QMP socket the supervisor talks to.
func (l Layout) Socket(name string) string { return filepath.Join(l.Root, name+".qmp") }

// TmpDir is the daemon's TMPDIR. The vduse-blk export keeps its
// reconnect log there (vduse-blk-<name>); a restarted daemon with the
// same name and TMPDIR resubmits what was in flight (5.4).
func (l Layout) TmpDir(name string) string { return filepath.Join(l.Root, name+".tmp") }

// PIDFile is written by the daemon.
func (l Layout) PIDFile(name string) string { return filepath.Join(l.Root, name+".pid") }

// LogFile receives the daemon's stdout and stderr.
func (l Layout) LogFile(name string) string { return filepath.Join(l.Root, name+".log") }

// SpecFile holds the Spec the daemon was last started with.
func (l Layout) SpecFile(name string) string { return filepath.Join(l.Root, name+".json") }

// Validate checks the spec against the layout it will run under.
func (s *Spec) Validate(layout Layout) error {
	full := s.withDefaults()
	problems := full.problems()

	// The chardev option parser splits on commas, and the kernel
	// refuses a socket path longer than sun_path.
	sock := layout.Socket(full.Name)
	if !filepath.IsAbs(layout.Root) || strings.Contains(sock, ",") || len(sock) >= sunPathMax {
		problems = append(problems, "socket path "+strconv.Quote(sock))
	}

	if len(problems) > 0 {
		return errors.Wrap(ErrInvalidSpec, strings.Join(problems, "; "))
	}

	return nil
}

// Args returns the qemu-storage-daemon arguments for spec. An image
// daemon's graph is
//
//	host_device(LV, cache.direct=on) -> qcow2(backing: null) -> vduse-blk(writable, writethrough)
//
// cache.direct=on keeps the image out of the host page cache and
// writethrough=on makes the export's completion mean the data and the
// qcow2 metadata for it are on the LUN (Q11). Neither is configurable:
// the wrong choice is silent loss of acknowledged writes after a daemon
// crash, which the stand measured. The format is never probed and no
// backing file is ever opened from a header (Q2). qcow2 cache sizes
// stay at QEMU's defaults; nothing has measured a need to change them
// (X5).
//
// A drain daemon's graph is
//
//	null-co(size) -> blkdebug(every request fails with EIO) -> raw -> vduse-blk
//
// with the export parameters of the image daemon it stands in for. The
// raw node is there because blkdebug arms its rules on the read_aio,
// write_aio and flush_to_os events, and raw emits those on its child.
// Under the test-only fault Layout.TestStallDrain the drain daemon of
// that device injects no error and its null node delays every request
// by a day instead: requests in flight to it do not complete.
func (s *Spec) Args(layout Layout) ([]string, error) {
	err := s.Validate(layout)
	if err != nil {
		return nil, err
	}

	full := s.withDefaults()

	nodes := imageGraph(&full)
	if full.Kind == KindDrain {
		nodes = drainGraph(&full, layout.TestStallDrain != "" && layout.TestStallDrain == full.Name)
	}

	export, err := json.Marshal(map[string]any{
		"type":               "vduse-blk",
		"id":                 ExportID,
		keyNodeName:          NodeFormat,
		"name":               full.Name,
		"writable":           true,
		"writethrough":       true,
		"num-queues":         full.Queues,
		"queue-size":         full.QueueSize,
		"logical-block-size": LogicalBlockSize,
	})
	if err != nil {
		return nil, errors.Wrap(err, "qsd: encode export")
	}

	args := make([]string, 0, 2*len(nodes)+2+fixedArgs)

	for _, node := range nodes {
		raw, err := json.Marshal(node)
		if err != nil {
			return nil, errors.Wrap(err, "qsd: encode the graph")
		}

		args = append(args, "--blockdev", string(raw))
	}

	return append(args,
		"--export", string(export),
		"--chardev", "socket,id="+monitorID+",path="+layout.Socket(full.Name)+",server=on,wait=off",
		"--monitor", "chardev="+monitorID,
		"--pidfile", layout.PIDFile(full.Name),
	), nil
}

// imageGraph is the protocol and the qcow2 node of an image daemon,
// over the read-only nodes of its frozen layers. Every backing is given
// explicitly, so no node follows the backing link of its header.
func imageGraph(full *Spec) []map[string]any {
	nodes := make([]map[string]any, 0, 2*len(full.Backing)+2)

	var backing any

	for _, frozen := range full.Backing {
		nodes = append(nodes, layerNodes(full, frozen, backing, true)...)
		backing = LayerFormat(frozen.ID)
	}

	return append(nodes, topNodes(full, full.Image, NodeProtocol, NodeFormat, backing, false)...)
}

// LayerNodes are the protocol and the qcow2 node of a frozen layer of
// spec's chain as an image daemon opens it, over the qcow2 node backing
// (nil for none), read-only or read-write as readOnly says. They are
// also the options of a blockdev-reopen of the layer: QEMU takes the
// complete options of a node there, as at blockdev-add, and puts an
// option it is not given back to its default, so a reopen is built from
// the same options as the open (docs/shared-lun-snapshots.md 8.2).
func LayerNodes(spec *Spec, frozen Layer, backing any, readOnly bool) []map[string]any {
	full := spec.withDefaults()

	return layerNodes(&full, frozen, backing, readOnly)
}

func layerNodes(full *Spec, frozen Layer, backing any, readOnly bool) []map[string]any {
	return []map[string]any{
		{
			keyDriver:   full.Driver,
			keyNodeName: LayerProtocol(frozen.ID),
			"filename":  frozen.Image,
			keyReadOnly: readOnly,
			"cache":     map[string]any{"direct": true, "no-flush": false},
			"aio":       full.AIO,
		},
		{
			keyDriver:   "qcow2",
			keyNodeName: LayerFormat(frozen.ID),
			keyFile:     LayerProtocol(frozen.ID),
			keyReadOnly: readOnly,
			keyBacking:  backing,
		},
	}
}

// TopNodes are the protocol and the qcow2 node of spec's image under
// the names protocol and format, with no backing: the overlay a daemon
// adds before blockdev-snapshot puts it over its running image
// (docs/shared-lun-snapshots.md 5.2).
func TopNodes(spec *Spec, protocol, format string) []map[string]any {
	full := spec.withDefaults()

	return topNodes(&full, full.Image, protocol, format, nil, false)
}

// FrozenTopNodes are the nodes of a layer that a switch froze in a
// running daemon: the options of the top it was opened as, on image
// under the names protocol and format, over the qcow2 node backing (nil
// for none), read-only or read-write as readOnly says. They are the
// options of a blockdev-reopen of such a layer, as LayerNodes are of a
// layer the daemon was started over.
func FrozenTopNodes(spec *Spec, image, protocol, format string, backing any, readOnly bool) []map[string]any {
	full := spec.withDefaults()

	return topNodes(&full, image, protocol, format, backing, readOnly)
}

func topNodes(full *Spec, image, protocol, format string, backing any, readOnly bool) []map[string]any {
	nodes := []map[string]any{
		{
			keyDriver:   full.Driver,
			keyNodeName: protocol,
			"filename":  image,
			"cache":     map[string]any{"direct": true, "no-flush": false},
			"aio":       full.AIO,
			keyDiscard:  discardUnmap,
		},
		{
			keyDriver:   "qcow2",
			keyNodeName: format,
			keyFile:     protocol,
			keyBacking:  backing,
			keyDiscard:  discardUnmap,
		},
	}

	// A top is opened read-write by default; only a frozen one being
	// reopened says otherwise.
	if readOnly {
		for _, node := range nodes {
			node[keyReadOnly] = true
		}
	}

	return nodes
}

// stalledLatency is the delay of every request to a drain daemon under
// the test-only fault: a day, as good as never.
const stalledLatency = 24 * time.Hour

// drainGraph is the null, the error and the raw node of a drain daemon;
// stalled is the test-only fault that answers nothing.
func drainGraph(full *Spec, stalled bool) []map[string]any {
	fail := func(event, iotype string) map[string]any {
		rule := map[string]any{"event": event, "errno": eio, "once": false, "immediately": true}
		if iotype != "" {
			rule["iotype"] = iotype
		}

		return rule
	}

	null := map[string]any{keyDriver: "null-co", keyNodeName: NodeProtocol, "size": full.Size}
	debug := map[string]any{keyDriver: "blkdebug", keyNodeName: NodeDebug, "image": NodeProtocol}

	// An empty inject-error is no list to QEMU but an unknown option,
	// and the daemon does not start: a stalled drain leaves it out.
	if stalled {
		null["latency-ns"] = stalledLatency.Nanoseconds()
	} else {
		debug["inject-error"] = []map[string]any{fail("read_aio", ""), fail("write_aio", ""), fail("flush_to_os", "flush")}
	}

	return []map[string]any{
		null,
		debug,
		{keyDriver: "raw", keyNodeName: NodeFormat, keyFile: NodeDebug},
	}
}

// problems lists what is wrong with a spec that has its defaults.
func (s *Spec) problems() []string {
	var out []string

	if s.Name == "" || len(s.Name) > vdpa.MaxNameLen || strings.ContainsAny(s.Name, "/,\x00 \n") {
		out = append(out, "name "+strconv.Quote(s.Name))
	}

	out = append(out, s.graphProblems()...)

	if s.Driver != DriverHostDevice && s.Driver != DriverFile {
		out = append(out, "driver "+strconv.Quote(s.Driver))
	}

	if s.AIO != AIONative && s.AIO != AIOThreads && s.AIO != AIOIOURing {
		out = append(out, "aio "+strconv.Quote(s.AIO))
	}

	if s.Queues < 1 || s.Queues > maxQueues || s.QueueSize < 2 || s.QueueSize > maxQueueSize ||
		s.QueueSize&(s.QueueSize-1) != 0 {
		out = append(out, "queues "+strconv.Itoa(s.Queues)+"x"+strconv.Itoa(s.QueueSize))
	}

	return out
}

// graphProblems lists what is wrong with the kind, the image and the
// size.
func (s *Spec) graphProblems() []string {
	var out []string

	switch s.Kind {
	case KindImage:
		if !filepath.IsAbs(s.Image) {
			out = append(out, "image must be an absolute path")
		}

		out = append(out, backingProblems(s.Backing)...)
	case KindDrain:
		if s.Size <= 0 {
			out = append(out, "a drain daemon needs the virtual size")
		}
	default:
		out = append(out, "kind "+strconv.Quote(string(s.Kind)))
	}

	if s.Size < 0 || s.Size%LogicalBlockSize != 0 {
		out = append(out, "size "+strconv.FormatInt(s.Size, 10))
	}

	return out
}

// backingProblems lists what is wrong with an image's frozen layers.
func backingProblems(layers []Layer) []string {
	var out []string

	seen := map[string]bool{}

	for _, frozen := range layers {
		if !layerID.MatchString(frozen.ID) || seen[frozen.ID] {
			out = append(out, "layer id "+strconv.Quote(frozen.ID))
		}

		seen[frozen.ID] = true

		if !filepath.IsAbs(frozen.Image) {
			out = append(out, "layer image must be an absolute path")
		}
	}

	return out
}

// layerID is a layer's id: 8 hex digits.
var layerID = regexp.MustCompile(`^[0-9a-f]{8}$`)

// withDefaults fills the zero fields.
func (s *Spec) withDefaults() Spec {
	out := *s

	if out.Kind == "" {
		out.Kind = KindImage
	}

	if out.Driver == "" {
		out.Driver = DriverHostDevice
	}

	if out.AIO == "" {
		out.AIO = AIONative
	}

	if out.Queues == 0 {
		out.Queues = defaultQueues
	}

	if out.QueueSize == 0 {
		out.QueueSize = defaultQueueSize
	}

	return out
}
