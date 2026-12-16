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

// Package owner is which supervisor of a node serves a volume
// (docs/shared-lun-qcow2.md 5.6, QN3): an exclusive flock on a file per
// volume, held by the supervisor whose daemon has the image open.
//
// During an update of the blockstor-qsd DaemonSet two supervisors run on
// a node and hand the volumes over one by one. The kernel lets one open
// file hold the lock of a volume at a time, so two supervisors never
// serve one volume; a supervisor that dies loses its locks with its open
// files, and the other takes the volumes over by the revive path. The
// permit (pkg/qsd/permit) is a different thing: the satellite's grant to
// open the image at all, which no supervisor writes. A daemon starts
// only with both.
package owner

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/cockroachdb/errors"
)

// DirName is the lock directory under the QSD state root.
const DirName = "owner"

const (
	dirMode  = 0o700
	fileMode = 0o600
)

var (
	// ErrHeld is returned when another supervisor holds the volume.
	ErrHeld = errors.New("owner: another supervisor serves the volume")
	// ErrBadName is returned for a name that is not a single path
	// element.
	ErrBadName = errors.New("owner: invalid volume name")
)

// Dir is the lock directory.
type Dir string

// In returns the lock directory under the QSD state root.
func In(stateRoot string) Dir { return Dir(filepath.Join(stateRoot, DirName)) }

// Lock is a held volume. The file is never removed: a removal could let
// a second opener lock a new file while the first still holds the old.
type Lock struct {
	file *os.File
}

// TryLock takes the volume without waiting, or returns ErrHeld.
func (d Dir) TryLock(name string) (*Lock, error) {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\x00") {
		return nil, errors.Wrapf(ErrBadName, "%q", name)
	}

	err := os.MkdirAll(string(d), dirMode)
	if err != nil {
		return nil, errors.Wrap(err, "owner: create the directory")
	}

	file, err := os.OpenFile(filepath.Join(string(d), name), os.O_CREATE|os.O_RDWR, fileMode)
	if err != nil {
		return nil, errors.Wrapf(err, "owner: open %s", name)
	}

	err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) //nolint:gosec // a descriptor fits an int
	if err != nil {
		_ = file.Close()

		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, errors.Wrap(ErrHeld, name)
		}

		return nil, errors.Wrapf(err, "owner: lock %s", name)
	}

	return &Lock{file: file}, nil
}

// Close gives the volume up.
func (l *Lock) Close() error {
	return errors.Wrap(l.file.Close(), "owner: release")
}
