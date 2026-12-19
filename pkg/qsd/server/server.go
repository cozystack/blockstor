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

// Package server is the unix-socket API of the blockstor-qsd pod
// (docs/shared-lun-qcow2.md 5.3): the satellite of the same node asks it
// to serve a qcow2 volume as a device-mapper device, to grow its virtual
// size, to stop or kill it, and to format a new image; it reads the
// volumes' state, the growth requests included, from it.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/storage"
)

// SocketName is the API socket's name in the state directory.
const SocketName = "supervisor.sock"

// DefaultWait bounds how long a PUT waits for the consumer's device.
const DefaultWait = 30 * time.Second

const maxBodySize = 1 << 16

// Modules are the kernel modules the data path needs (5.7).
var Modules = []string{"vdpa", "vduse", "virtio_vdpa"} //nolint:gochecknoglobals // a fixed list

// Images formats new qcow2 images.
type Images interface {
	Create(ctx context.Context, path string, virtualBytes int64) error
	Allocation(ctx context.Context, path string) (int64, error)
}

// QemuImg runs qemu-img.
type QemuImg struct {
	Exec storage.Exec
}

// Create writes a qcow2 header for an image of virtualBytes on path.
// lazy_refcounts=off keeps the image consistent after a kill apart from
// leaked clusters; the cluster size is QEMU's default, which the size
// policy is computed for.
func (q QemuImg) Create(ctx context.Context, path string, virtualBytes int64) error {
	_, err := q.Exec.Run(ctx, "qemu-img", "create", "-q", "-f", "qcow2",
		"-o", "compat=1.1,lazy_refcounts=off,cluster_size=65536", path, strconv.FormatInt(virtualBytes, 10))
	if err != nil {
		return fmt.Errorf("qemu-img create %s: %w", path, err)
	}

	return nil
}

// layerAlone is the json: filename that opens the qcow2 image on path
// with no backing, whatever its header links; the protocol is the one
// QEMU probes for path, host_device for a block device.
func layerAlone(path string) string {
	type file struct {
		Filename string `json:"filename"`
	}

	options, _ := json.Marshal(struct {
		Driver  string `json:"driver"`
		Backing any    `json:"backing"`
		File    file   `json:"file"`
	}{Driver: "qcow2", Backing: nil, File: file{Filename: path}})

	return "json:" + string(options)
}

// mapExtent is one extent of qemu-img map's JSON output.
type mapExtent struct {
	Length int64 `json:"length"`
	Depth  int   `json:"depth"`
	// Present is true for an extent allocated in the image or a backing
	// file; nil from a QEMU older than 6.2, where Data stands in.
	Present *bool `json:"present"`
	Data    bool  `json:"data"`
}

// Allocation is how many bytes of the image's virtual range the image
// itself allocates, data and zero clusters alike, as block-status reads
// it through qemu-img map (docs/shared-lun-snapshots.md 8.2, before the
// job). The image is read with -U: it is a frozen layer a daemon may
// have open, and nothing writes it. It is opened alone, with no backing:
// the backing link in its header is never read (S4), and the LVs it
// names may be inactive on this node, moved or gone.
func (q QemuImg) Allocation(ctx context.Context, path string) (int64, error) {
	out, err := q.Exec.Run(ctx, "qemu-img", "map", "--output=json", "-U", layerAlone(path))
	if err != nil {
		return 0, fmt.Errorf("qemu-img map %s: %w", path, err)
	}

	var extents []mapExtent

	err = json.Unmarshal(out, &extents)
	if err != nil {
		return 0, fmt.Errorf("read the map of %s: %w", path, err)
	}

	var total int64

	for _, extent := range extents {
		if extent.Depth != 0 {
			continue
		}

		if extent.Present != nil && *extent.Present || extent.Present == nil && extent.Data {
			total += extent.Length
		}
	}

	return total, nil
}

// Health is the answer of GET /v1/health.
type Health struct {
	// Modules says which of the needed kernel modules are loaded.
	Modules map[string]bool `json:"modules"`
	// QEMU is the first line of qemu-storage-daemon --version.
	QEMU string `json:"qemu,omitempty"`
	// Error says why the node cannot serve qcow2 volumes.
	Error string `json:"error,omitempty"`
}

// OK reports whether the node can serve qcow2 volumes.
func (h *Health) OK() bool { return h.Error == "" }

// Prober checks what the node needs.
type Prober interface {
	Probe(ctx context.Context) Health
}

// HostProber probes the host: the modules in /sys/module and the
// version of the daemon binary.
type HostProber struct {
	Exec storage.Exec
	// SysRoot is "/" when empty.
	SysRoot string
}

// Probe implements Prober.
func (p HostProber) Probe(ctx context.Context) Health {
	out := Health{Modules: map[string]bool{}}

	root := p.SysRoot
	if root == "" {
		root = "/"
	}

	var missing []string

	for _, mod := range Modules {
		_, err := os.Stat(filepath.Join(root, "sys", "module", mod))
		out.Modules[mod] = err == nil

		if err != nil {
			missing = append(missing, mod)
		}
	}

	version, err := p.Exec.Run(ctx, daemon.DefaultBinary, "--version")
	if err == nil {
		out.QEMU, _, _ = strings.Cut(strings.TrimSpace(string(version)), "\n")
	}

	switch {
	case len(missing) > 0:
		out.Error = "kernel modules not loaded: " + strings.Join(missing, ", ") +
			"; load them through the machine configuration"
	case err != nil:
		out.Error = "qemu-storage-daemon does not run: " + err.Error()
	}

	return out
}

// Server serves the API.
type Server struct {
	Supervisor *supervisor.Supervisor
	Images     Images
	Prober     Prober
	// Wait bounds a PUT; zero means DefaultWait.
	Wait time.Duration
}

// Volume is the answer of a PUT.
type Volume struct {
	Name       string `json:"name"`
	DevicePath string `json:"devicePath"`
}

// Image is a format request.
type Image struct {
	Path         string `json:"path"`
	VirtualBytes int64  `json:"virtualBytes"`
}

// queryTrue switches a query flag on.
const queryTrue = "true"

// Handler returns the API's routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/health", s.health)
	mux.HandleFunc("GET /v1/daemons", s.list)
	mux.HandleFunc("PUT /v1/daemons/{name}", s.put)
	mux.HandleFunc("DELETE /v1/daemons/{name}", s.remove)
	mux.HandleFunc("POST /v1/daemons/{name}/refuse", s.refuse)
	mux.HandleFunc("POST /v1/images", s.format)
	mux.HandleFunc("POST /v1/images/allocation", s.allocation)
	mux.HandleFunc("POST /v1/handover/{name}", s.handOver)
	mux.HandleFunc("GET /v1/ready", s.ready)
	mux.HandleFunc("GET /v1/live", s.live)
	mux.HandleFunc("GET /v1/changes", s.changes)
	mux.HandleFunc("GET /v1/visibility", s.visibility)

	return mux
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	out := s.Prober.Probe(r.Context())

	code := http.StatusOK
	if !out.OK() {
		code = http.StatusServiceUnavailable
	}

	answer(w, code, out)
}

func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	answer(w, http.StatusOK, s.Supervisor.Statuses(r.Context()))
}

// put serves the volume of the spec, or grows it, and answers with the
// consumer's device once it exists. With ?standby=true it asks for a
// standby device instead, or gives the image up (9.2). A repeat answers
// the same.
func (s *Server) put(w http.ResponseWriter, r *http.Request) {
	var spec supervisor.VolumeSpec

	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodySize)).Decode(&spec)
	if err != nil || spec.Name != r.PathValue("name") {
		fail(w, http.StatusBadRequest, fmt.Errorf("a spec named %q is expected: %w", r.PathValue("name"), err))

		return
	}

	wait := s.Wait
	if wait <= 0 {
		wait = DefaultWait
	}

	ctx, cancel := context.WithTimeout(r.Context(), wait)
	defer cancel()

	serve := s.Supervisor.Put
	if r.URL.Query().Get("standby") == queryTrue {
		serve = s.Supervisor.Standby
	}

	path, err := serve(ctx, &spec)
	if err != nil {
		fail(w, code(err), err)

		return
	}

	answer(w, http.StatusOK, Volume{Name: spec.Name, DevicePath: path})
}

// remove stops the volume in order, or with ?kill=true at once (8.3,
// 8.4).
func (s *Server) remove(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")

	var err error
	if r.URL.Query().Get("kill") == queryTrue {
		err = s.Supervisor.Kill(r.Context(), name)
	} else {
		err = s.Supervisor.Stop(r.Context(), name)
	}

	if err != nil {
		fail(w, code(err), err)

		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// refuse turns an armed standby device back to refusing (9.2): the
// satellite's bound on a request that waits without a holder that may
// write.
func (s *Server) refuse(w http.ResponseWriter, r *http.Request) {
	err := s.Supervisor.Refuse(r.Context(), r.PathValue("name"))
	if err != nil {
		fail(w, code(err), err)

		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// handOver gives a volume to the newer supervisor of the node that asks
// for it with its generation (5.6). It answers once this supervisor no
// longer serves the volume.
func (s *Server) handOver(w http.ResponseWriter, r *http.Request) {
	from, err := strconv.ParseInt(r.URL.Query().Get("generation"), 10, 64)
	if err != nil {
		fail(w, http.StatusBadRequest, fmt.Errorf("a generation is expected: %w", err))

		return
	}

	err = s.Supervisor.HandOut(r.Context(), r.PathValue("name"), from)
	if err != nil {
		fail(w, code(err), err)

		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// ready answers 200 once the supervisor serves every volume it knows,
// none waiting for an older pod to hand it over: the readiness of the
// pod, after which the DaemonSet deletes the older one (5.6).
func (s *Server) ready(w http.ResponseWriter, _ *http.Request) {
	if !s.Supervisor.Ready() {
		fail(w, http.StatusServiceUnavailable, errNotReady)

		return
	}

	w.WriteHeader(http.StatusNoContent)
}

var errNotReady = errors.New("volumes are still served by an older pod")

// LiveWait bounds how long the liveness answer waits for the
// supervisor's state.
const LiveWait = 2 * time.Second

// visibility answers whether this pod sees QEMU's locks and counts
// flushes (9.2, R3, QN8): what the satellite reports on the node.
func (s *Server) visibility(w http.ResponseWriter, _ *http.Request) {
	answer(w, http.StatusOK, s.Supervisor.Visibility())
}

// ChangesWait bounds one long poll of GET /v1/changes.
const ChangesWait = 25 * time.Second

// Changes is the answer of GET /v1/changes.
type Changes struct {
	Seq uint64 `json:"seq"`
}

// changes answers once the supervisor's change counter differs from
// ?since, or after ChangesWait with the same counter (9.3): the
// satellite looks at its volumes when it changes instead of on a
// period.
func (s *Server) changes(w http.ResponseWriter, r *http.Request) {
	var since uint64

	if raw := r.URL.Query().Get("since"); raw != "" {
		n, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			fail(w, http.StatusBadRequest, fmt.Errorf("since: %w", err))

			return
		}

		since = n
	}

	ctx, cancel := context.WithTimeout(r.Context(), ChangesWait)
	defer cancel()

	answer(w, http.StatusOK, Changes{Seq: s.Supervisor.Changes(ctx, since)})
}

// live answers 200 while the supervisor does its work and 503 when it
// is hung, for the liveness probe of the pod (QN6).
func (s *Server) live(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), LiveWait)
	defer cancel()

	err := s.Supervisor.Live(ctx)
	if err != nil {
		fail(w, http.StatusServiceUnavailable, err)

		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) format(w http.ResponseWriter, r *http.Request) {
	var img Image

	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodySize)).Decode(&img)
	if err != nil || !filepath.IsAbs(img.Path) || img.VirtualBytes <= 0 {
		fail(w, http.StatusBadRequest, fmt.Errorf("an absolute path and a size are expected: %w", err))

		return
	}

	err = s.Images.Create(r.Context(), img.Path, img.VirtualBytes)
	if err != nil {
		fail(w, http.StatusInternalServerError, err)

		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// Allocated is the answer of POST /v1/images/allocation.
type Allocated struct {
	Path  string `json:"path"`
	Bytes int64  `json:"bytes"`
}

// allocation answers how much of an image's virtual range the image
// itself allocates.
func (s *Server) allocation(w http.ResponseWriter, r *http.Request) {
	var img Image

	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodySize)).Decode(&img)
	if err != nil || !filepath.IsAbs(img.Path) {
		fail(w, http.StatusBadRequest, fmt.Errorf("an absolute path is expected: %w", err))

		return
	}

	n, err := s.Images.Allocation(r.Context(), img.Path)
	if err != nil {
		fail(w, http.StatusInternalServerError, err)

		return
	}

	answer(w, http.StatusOK, Allocated{Path: img.Path, Bytes: n})
}

// code maps the supervisor's errors to HTTP: what the caller asked for
// wrongly is 400, what conflicts with the volume's state is 409, what
// may pass with time is 503.
func code(err error) int {
	switch {
	case errors.Is(err, daemon.ErrInvalidSpec), errors.Is(err, supervisor.ErrBadPolicy):
		return http.StatusBadRequest
	case errors.Is(err, supervisor.ErrShrink), errors.Is(err, supervisor.ErrTearingDown),
		errors.Is(err, supervisor.ErrInUse), errors.Is(err, supervisor.ErrNoPermit),
		errors.Is(err, supervisor.ErrNotNewer), errors.Is(err, supervisor.ErrWriteLocked):
		return http.StatusConflict
	default:
		return http.StatusServiceUnavailable
	}
}

// apiError is the body of a failed call.
type apiError struct {
	Error string `json:"error"`
}

func fail(w http.ResponseWriter, code int, err error) {
	answer(w, code, apiError{Error: err.Error()})
}

func answer(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}
