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
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/vdpa"
)

// Names inside every daemon's block graph.
const (
	// NodeProtocol is the node on the LV (or file); the write threshold
	// of the growth loop is armed on it.
	NodeProtocol = "proto"
	// NodeFormat is the qcow2 node; block_resize acts on it.
	NodeFormat = "fmt"
	// ExportID is the id of the vduse-blk export.
	ExportID = "exp"

	monitorID = "qmp"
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

const (
	defaultQueues    = 4
	defaultQueueSize = 256
	maxQueues        = 64
	maxQueueSize     = 1024
	sunPathMax       = 108
)

// ErrInvalidSpec is returned for a Spec that cannot be launched.
var ErrInvalidSpec = errors.New("qsd: invalid spec")

// Spec is the launch specification of one storage daemon: everything
// needed to start it again with the same graph. It is written next to
// the daemon's socket so that the supervisor can restart the daemon
// after the daemon or the supervisor itself crashed (7.1).
type Spec struct {
	// Name is the VDUSE device name (VDUSEName).
	Name string `json:"name"`
	// Image is the path of the LV, or of a file in tests.
	Image string `json:"image"`
	// Driver is DriverHostDevice (default) or DriverFile.
	Driver string `json:"driver,omitempty"`
	// AIO is the I/O back end; empty means AIONative.
	AIO string `json:"aio,omitempty"`
	// Queues is the number of virtqueues; zero means 4. It bounds what
	// can still reach the LV after a suspend (6.4).
	Queues int `json:"queues,omitempty"`
	// QueueSize is the depth of each virtqueue; zero means 256.
	QueueSize int `json:"queueSize,omitempty"`
}

// Layout places a daemon's files under one state root, which in the
// QSD pod is the hostPath /run/blockstor/qsd shared with the satellite.
// /run is cleared by a reboot, as are the kernel devices the files
// refer to.
type Layout struct {
	Root string
}

// Socket is the QMP socket the satellite and the supervisor talk to.
func (l Layout) Socket(name string) string { return filepath.Join(l.Root, name+".qmp") }

// TmpDir is the daemon's TMPDIR. The vduse-blk export keeps its
// reconnect log there (vduse-blk-<name>); a restarted daemon with the
// same name and TMPDIR resubmits what was in flight (7.4).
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

// Args returns the qemu-storage-daemon arguments for spec. The graph is
//
//	host_device(LV, cache.direct=on) -> qcow2 -> vduse-blk(writable, writethrough)
//
// cache.direct=on keeps the image out of the host page cache and
// writethrough=on makes the export's completion mean the data and the
// qcow2 metadata for it are on the LUN (D33). Neither is configurable:
// the wrong choice is silent loss of acknowledged writes after a daemon
// crash, which the stand measured. qcow2 cache sizes stay at QEMU's
// defaults; nothing has measured a need to change them (E5, E6).
func (s *Spec) Args(layout Layout) ([]string, error) {
	err := s.Validate(layout)
	if err != nil {
		return nil, err
	}

	full := s.withDefaults()

	proto, err := json.Marshal(map[string]any{
		"driver":    full.Driver,
		"node-name": NodeProtocol,
		"filename":  full.Image,
		"cache":     map[string]any{"direct": true, "no-flush": false},
		"aio":       full.AIO,
	})
	if err != nil {
		return nil, errors.Wrap(err, "qsd: encode protocol node")
	}

	format, err := json.Marshal(map[string]any{
		"driver":    "qcow2",
		"node-name": NodeFormat,
		"file":      NodeProtocol,
	})
	if err != nil {
		return nil, errors.Wrap(err, "qsd: encode format node")
	}

	export, err := json.Marshal(map[string]any{
		"type":         "vduse-blk",
		"id":           ExportID,
		"node-name":    NodeFormat,
		"name":         full.Name,
		"writable":     true,
		"writethrough": true,
		"num-queues":   full.Queues,
		"queue-size":   full.QueueSize,
	})
	if err != nil {
		return nil, errors.Wrap(err, "qsd: encode export")
	}

	return []string{
		"--blockdev", string(proto),
		"--blockdev", string(format),
		"--export", string(export),
		"--chardev", "socket,id=" + monitorID + ",path=" + layout.Socket(full.Name) + ",server=on,wait=off",
		"--monitor", "chardev=" + monitorID,
		"--pidfile", layout.PIDFile(full.Name),
	}, nil
}

// problems lists what is wrong with a spec that has its defaults.
func (s *Spec) problems() []string {
	var out []string

	if s.Name == "" || len(s.Name) > vdpa.MaxNameLen || strings.ContainsAny(s.Name, "/,\x00 \n") {
		out = append(out, "name "+strconv.Quote(s.Name))
	}

	if !filepath.IsAbs(s.Image) {
		out = append(out, "image must be an absolute path")
	}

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

// withDefaults fills the zero fields.
func (s *Spec) withDefaults() Spec {
	out := *s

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
