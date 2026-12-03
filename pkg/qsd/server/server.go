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
// (docs/shared-lun.md 7.1): the satellite of the same node asks it to
// start, stop and kill the storage daemon of a thin volume and to format
// a new qcow2 image. The set of daemons the satellite asked for is kept
// in the state directory, so a restarted supervisor brings every one of
// them back.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/qmp"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/storage"
)

// SocketName is the API socket's name in the state directory.
const SocketName = "supervisor.sock"

// DefaultWait bounds how long a start waits for the daemon's disk.
const DefaultWait = 30 * time.Second

const (
	desiredDir  = "desired"
	dirMode     = 0o700
	fileMode    = 0o600
	maxBodySize = 1 << 16
)

// DirSource is the desired set: one spec file per daemon under
// <root>/desired. It implements supervisor.Source.
type DirSource struct {
	Root string
}

// Desired implements supervisor.Source.
func (d DirSource) Desired(_ context.Context) ([]daemon.Spec, error) {
	entries, err := os.ReadDir(d.dir())
	if os.IsNotExist(err) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("qsd: read the desired set: %w", err)
	}

	var out []daemon.Spec

	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}

		raw, err := os.ReadFile(filepath.Join(d.dir(), entry.Name()))
		if err != nil {
			return nil, fmt.Errorf("qsd: read %s: %w", entry.Name(), err)
		}

		var spec daemon.Spec

		err = json.Unmarshal(raw, &spec)
		if err != nil {
			return nil, fmt.Errorf("qsd: decode %s: %w", entry.Name(), err)
		}

		out = append(out, spec)
	}

	slices.SortFunc(out, func(a, b daemon.Spec) int { return strings.Compare(a.Name, b.Name) })

	return out, nil
}

// Put records spec as desired. The file is replaced atomically, so a
// crash never leaves half a spec behind.
func (d DirSource) Put(spec *daemon.Spec) error {
	err := os.MkdirAll(d.dir(), dirMode)
	if err != nil {
		return fmt.Errorf("qsd: create the desired set: %w", err)
	}

	raw, err := json.Marshal(spec)
	if err != nil {
		return fmt.Errorf("qsd: encode %s: %w", spec.Name, err)
	}

	tmp := d.path(spec.Name) + ".tmp"

	err = os.WriteFile(tmp, raw, fileMode)
	if err != nil {
		return fmt.Errorf("qsd: write %s: %w", spec.Name, err)
	}

	err = os.Rename(tmp, d.path(spec.Name))
	if err != nil {
		return fmt.Errorf("qsd: record %s: %w", spec.Name, err)
	}

	return nil
}

// Remove drops name from the desired set.
func (d DirSource) Remove(name string) error {
	err := os.Remove(d.path(name))
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("qsd: drop %s: %w", name, err)
	}

	return nil
}

func (d DirSource) dir() string { return filepath.Join(d.Root, desiredDir) }

func (d DirSource) path(name string) string { return filepath.Join(d.dir(), name+".json") }

// Disks finds the host disk of a daemon's VDUSE device.
type Disks interface {
	WaitBlockDevice(ctx context.Context, name string) (string, error)
}

// Images formats new qcow2 images.
type Images interface {
	Create(ctx context.Context, path string, virtualBytes int64) error
}

// QemuImg runs qemu-img.
type QemuImg struct {
	Exec storage.Exec
}

// Create writes a qcow2 header for an image of virtualBytes on path.
// lazy_refcounts=off keeps the image consistent after a kill apart from
// leaked clusters (7.4); the cluster size is QEMU's default, which the
// size policy of D14 is computed for.
func (q QemuImg) Create(ctx context.Context, path string, virtualBytes int64) error {
	_, err := q.Exec.Run(ctx, "qemu-img", "create", "-q", "-f", "qcow2",
		"-o", "compat=1.1,lazy_refcounts=off,cluster_size=65536", path, strconv.FormatInt(virtualBytes, 10))
	if err != nil {
		return fmt.Errorf("qemu-img create %s: %w", path, err)
	}

	return nil
}

// Server serves the API.
type Server struct {
	Source     DirSource
	Supervisor *supervisor.Supervisor
	Disks      Disks
	Images     Images
	// Wait bounds a start; zero means DefaultWait.
	Wait time.Duration
}

// Daemon is a daemon's state on the wire.
type Daemon struct {
	Name     string `json:"name"`
	Running  bool   `json:"running"`
	Restarts int    `json:"restarts"`
	// Disk is the host disk of the VDUSE device; set in the answer of a
	// start.
	Disk string `json:"disk,omitempty"`
}

// Highest is the highest offset written to a daemon's LV.
type Highest struct {
	Bytes int64 `json:"bytes"`
}

// Resize is a virtual resize of a daemon's image.
type Resize struct {
	Bytes int64 `json:"bytes"`
}

// Monitor is the part of a daemon's QMP connection the API passes on.
// A daemon's monitor serves one client at a time and the supervisor
// holds it, so the satellite asks here instead of dialling the socket.
type Monitor interface {
	QueryNodeStats(ctx context.Context) ([]qmp.BlockStats, error)
	BlockResize(ctx context.Context, node string, size int64) error
}

// Image is a format request.
type Image struct {
	Path         string `json:"path"`
	VirtualBytes int64  `json:"virtualBytes"`
}

// Handler returns the API's routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/daemons", s.list)
	mux.HandleFunc("PUT /v1/daemons/{name}", s.start)
	mux.HandleFunc("DELETE /v1/daemons/{name}", s.stop)
	mux.HandleFunc("GET /v1/daemons/{name}/highest", s.highest)
	mux.HandleFunc("POST /v1/daemons/{name}/resize", s.resize)
	mux.HandleFunc("POST /v1/images", s.format)

	return mux
}

func (s *Server) list(w http.ResponseWriter, _ *http.Request) {
	statuses := s.Supervisor.Statuses()
	out := make([]Daemon, 0, len(statuses))

	for _, st := range statuses {
		out = append(out, Daemon{Name: st.Name, Running: st.Running, Restarts: st.Restarts})
	}

	slices.SortFunc(out, func(a, b Daemon) int { return strings.Compare(a.Name, b.Name) })
	answer(w, http.StatusOK, out)
}

// start records the spec, runs a pass, and answers with the disk once it
// exists. A repeat for a running daemon answers the same.
func (s *Server) start(w http.ResponseWriter, r *http.Request) {
	var spec daemon.Spec

	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodySize)).Decode(&spec)
	if err != nil || spec.Name != r.PathValue("name") {
		fail(w, http.StatusBadRequest, fmt.Errorf("a spec named %q is expected: %w", r.PathValue("name"), err))

		return
	}

	err = spec.Validate(daemon.Layout{Root: s.Source.Root})
	if err != nil {
		fail(w, http.StatusBadRequest, err)

		return
	}

	err = s.Source.Put(&spec)
	if err != nil {
		fail(w, http.StatusInternalServerError, err)

		return
	}

	// A failed pass is reported, but the daemon stays desired: the
	// supervisor's own loop keeps trying, and the caller retries.
	err = s.Supervisor.Reconcile(r.Context())
	if err != nil && !s.running(spec.Name) {
		fail(w, http.StatusServiceUnavailable, err)

		return
	}

	wait := s.Wait
	if wait <= 0 {
		wait = DefaultWait
	}

	ctx, cancel := context.WithTimeout(r.Context(), wait)
	defer cancel()

	disk, err := s.Disks.WaitBlockDevice(ctx, spec.Name)
	if err != nil {
		fail(w, http.StatusServiceUnavailable, err)

		return
	}

	answer(w, http.StatusOK, Daemon{Name: spec.Name, Running: true, Disk: disk})
}

// stop drops the daemon from the desired set and stops it: in order, so
// the image is flushed and closed, or with ?kill=true at once (D23).
func (s *Server) stop(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")

	err := s.Source.Remove(name)
	if err != nil {
		fail(w, http.StatusInternalServerError, err)

		return
	}

	if r.URL.Query().Get("kill") == "true" {
		err = s.Supervisor.Kill(name)
	} else {
		err = s.Supervisor.Reconcile(r.Context())
	}

	if err != nil && s.running(name) {
		fail(w, http.StatusServiceUnavailable, err)

		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// highest answers the highest written offset of the protocol node, the
// input of the growth policy (6.3).
func (s *Server) highest(w http.ResponseWriter, r *http.Request) {
	mon, ok := s.monitor(w, r.PathValue("name"))
	if !ok {
		return
	}

	stats, err := mon.QueryNodeStats(r.Context())
	if err != nil {
		fail(w, http.StatusServiceUnavailable, err)

		return
	}

	var out Highest

	for i := range stats {
		if stats[i].NodeName == daemon.NodeProtocol {
			out.Bytes = max(out.Bytes, stats[i].Stats.WrHighestOffset)
		}
	}

	answer(w, http.StatusOK, out)
}

// resize grows the image's virtual size; the export announces the new
// capacity on its own (6.3).
func (s *Server) resize(w http.ResponseWriter, r *http.Request) {
	var req Resize

	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodySize)).Decode(&req)
	if err != nil || req.Bytes <= 0 {
		fail(w, http.StatusBadRequest, fmt.Errorf("a size is expected: %w", err))

		return
	}

	mon, ok := s.monitor(w, r.PathValue("name"))
	if !ok {
		return
	}

	err = mon.BlockResize(r.Context(), daemon.NodeFormat, req.Bytes)
	if err != nil {
		fail(w, http.StatusServiceUnavailable, err)

		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) monitor(w http.ResponseWriter, name string) (Monitor, bool) {
	handle, ok := s.Supervisor.Handle(name)
	if !ok {
		fail(w, http.StatusNotFound, fmt.Errorf("%w: %s", errNotRunning, name))

		return nil, false
	}

	withQMP, ok := handle.(interface{ Monitor() Monitor })
	if ok {
		return withQMP.Monitor(), true
	}

	running, ok := handle.(*daemon.Daemon)
	if !ok || running.QMP() == nil {
		fail(w, http.StatusServiceUnavailable, fmt.Errorf("%w: %s has no monitor", errNotRunning, name))

		return nil, false
	}

	return running.QMP(), true
}

// errNotRunning is a call for a daemon the supervisor does not run.
var errNotRunning = errors.New("qsd: the daemon does not run")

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

func (s *Server) running(name string) bool {
	return slices.ContainsFunc(s.Supervisor.Statuses(), func(st supervisor.Status) bool {
		return st.Name == name && st.Running
	})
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
