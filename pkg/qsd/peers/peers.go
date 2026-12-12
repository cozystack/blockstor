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

// Package peers is how the supervisors of the blockstor-qsd pods of one
// node find each other during a surge update of the DaemonSet
// (docs/shared-lun-qcow2.md 5.6). Every pod has, under the state root,
// a socket and a generation named by its pod UID: the generation is
// larger than every generation before it on the node and stays across
// restarts of the pod's container, so that volumes only ever move to
// the newer pod. A pod that handed a volume out leaves a marker and
// takes nothing after its restart.
package peers

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/client"
)

// DirName is the directory of the pods under the QSD state root.
const DirName = "sup"

const (
	dirMode  = 0o700
	fileMode = 0o600

	sockExt    = ".sock"
	genExt     = ".gen"
	retiredExt = ".retired"
	lockName   = ".lock"

	// dialTimeout bounds the check that a peer's socket answers.
	dialTimeout = time.Second
)

// ErrBadID is returned for an pod that is not a single path element.
var ErrBadID = errors.New("peers: invalid pod id")

// Dir is the directory of the pods.
type Dir string

// In returns the directory under the QSD state root.
func In(stateRoot string) Dir { return Dir(filepath.Join(stateRoot, DirName)) }

// Self is this pod as the directory knows it.
type Self struct {
	ID         string
	Generation int64
	// Retired is set once the pod handed a volume to a newer one.
	Retired bool
}

// Join returns the generation of pod, giving it the next one when it
// has none yet, and whether it retired.
func (d Dir) Join(pod string) (Self, error) {
	err := checkID(pod)
	if err != nil {
		return Self{}, err
	}

	err = os.MkdirAll(string(d), dirMode)
	if err != nil {
		return Self{}, errors.Wrap(err, "peers: create the directory")
	}

	unlock, err := d.lock()
	if err != nil {
		return Self{}, err
	}

	defer unlock()

	self := Self{ID: pod}

	_, err = os.Stat(d.path(pod, retiredExt))
	self.Retired = err == nil

	gen, found, err := d.generation(pod)
	if err != nil {
		return Self{}, err
	}

	if found {
		self.Generation = gen

		return self, nil
	}

	gens, err := d.generations()
	if err != nil {
		return Self{}, err
	}

	for _, other := range gens {
		self.Generation = max(self.Generation, other)
	}

	self.Generation++

	err = writeDurably(d.path(pod, genExt), []byte(strconv.FormatInt(self.Generation, 10)))
	if err != nil {
		return Self{}, err
	}

	return self, nil
}

// Retire marks pod as one that handed volumes out.
func (d Dir) Retire(pod string) error {
	err := checkID(pod)
	if err != nil {
		return err
	}

	return writeDurably(d.path(pod, retiredExt), nil)
}

// Socket is the API socket of pod.
func (d Dir) Socket(pod string) string { return d.path(pod, sockExt) }

// Live returns the generations of the other pods whose socket answers.
// The files of a pod whose socket does not answer stay: the pod may be
// restarting, and its generation must stay its own.
func (d Dir) Live(ctx context.Context, self string) (map[string]int64, error) {
	entries, err := os.ReadDir(string(d))
	if os.IsNotExist(err) {
		return map[string]int64{}, nil
	}

	if err != nil {
		return nil, errors.Wrap(err, "peers: read the directory")
	}

	out := map[string]int64{}

	for _, entry := range entries {
		pod, ok := strings.CutSuffix(entry.Name(), sockExt)
		if !ok || pod == self || checkID(pod) != nil || !answers(ctx, d.Socket(pod)) {
			continue
		}

		gen, found, err := d.generation(pod)
		if err != nil {
			return nil, err
		}

		if found {
			out[pod] = gen
		}
	}

	return out, nil
}

// Newer reports whether a pod newer than self runs.
func (d Dir) Newer(ctx context.Context, self Self) (bool, error) {
	live, err := d.Live(ctx, self.ID)
	if err != nil {
		return false, err
	}

	for _, gen := range live {
		if gen > self.Generation {
			return true, nil
		}
	}

	return false, nil
}

// Peers is supervisor.Peers over the sockets of the older pods.
type Peers struct {
	Dir  Dir
	Self Self
}

// HandOver asks every older pod that runs to give name up.
func (p Peers) HandOver(ctx context.Context, name string) error {
	live, err := p.Dir.Live(ctx, p.Self.ID)
	if err != nil {
		return err
	}

	for pod, gen := range live {
		if gen >= p.Self.Generation {
			continue
		}

		cli := client.New(p.Dir.Socket(pod))
		err = cli.HandOver(ctx, name, p.Self.Generation)

		cli.Close()

		if err != nil {
			return errors.Wrapf(err, "peers: hand %s over from %s", name, pod)
		}
	}

	return nil
}

func (d Dir) generation(pod string) (int64, bool, error) {
	raw, err := os.ReadFile(d.path(pod, genExt))
	if os.IsNotExist(err) {
		return 0, false, nil
	}

	if err != nil {
		return 0, false, errors.Wrapf(err, "peers: read the generation of %s", pod)
	}

	gen, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		return 0, false, errors.Wrapf(err, "peers: the generation of %s", pod)
	}

	return gen, true, nil
}

func (d Dir) generations() ([]int64, error) {
	entries, err := os.ReadDir(string(d))
	if err != nil {
		return nil, errors.Wrap(err, "peers: read the directory")
	}

	var out []int64

	for _, entry := range entries {
		pod, ok := strings.CutSuffix(entry.Name(), genExt)
		if !ok {
			continue
		}

		gen, found, err := d.generation(pod)
		if err != nil {
			return nil, err
		}

		if found {
			out = append(out, gen)
		}
	}

	return out, nil
}

// lock serializes the generations given out on the node.
func (d Dir) lock() (func(), error) {
	file, err := os.OpenFile(filepath.Join(string(d), lockName), os.O_CREATE|os.O_RDWR, fileMode)
	if err != nil {
		return nil, errors.Wrap(err, "peers: open the lock")
	}

	err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX) //nolint:gosec // a descriptor fits an int
	if err != nil {
		_ = file.Close()

		return nil, errors.Wrap(err, "peers: lock")
	}

	return func() { _ = file.Close() }, nil
}

func (d Dir) path(pod, ext string) string { return filepath.Join(string(d), pod+ext) }

func checkID(pod string) error {
	if pod == "" || pod == "." || pod == ".." || strings.ContainsAny(pod, "/\x00") {
		return errors.Wrapf(ErrBadID, "%q", pod)
	}

	return nil
}

func answers(ctx context.Context, socket string) bool {
	dialer := net.Dialer{Timeout: dialTimeout}

	conn, err := dialer.DialContext(ctx, "unix", socket)
	if err != nil {
		return false
	}

	_ = conn.Close()

	return true
}

func writeDurably(path string, data []byte) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, fileMode)
	if err != nil {
		return errors.Wrapf(err, "peers: write %s", path)
	}

	_, err = file.Write(data)
	if err == nil {
		err = file.Sync()
	}

	closeErr := file.Close()
	if err != nil || closeErr != nil {
		return errors.Wrapf(errors.Join(err, closeErr), "peers: write %s", path)
	}

	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return errors.Wrap(err, "peers: open the directory")
	}

	err = dir.Sync()
	closeErr = dir.Close()

	return errors.Wrap(errors.Join(err, closeErr), "peers: sync the directory")
}
