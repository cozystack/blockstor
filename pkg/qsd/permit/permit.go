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

// Package permit is the permission of the QSD supervisor to open a
// volume's image (docs/shared-lun-qcow2.md 5.3, Q18).
//
// The supervisor restarts daemons by itself and knows nothing of the
// volume lock. So that it cannot bring an image daemon back on a node
// that has given the volume up, the permission is a file that only the
// satellite writes: the satellite grants it after it holds the lock and
// has activated the LV, and revokes it before it asks for a stop or a
// kill and before it deactivates or releases. The supervisor checks it
// before every start of a daemon on an image. It is a file and not a
// call because it has to hold while the supervisor restarts; both
// changes are made durable with an fsync of the file and the directory
// before they return.
package permit

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/cockroachdb/errors"
)

// DirName is the permit directory under the QSD state root.
const DirName = "permit"

const (
	dirMode  = 0o700
	fileMode = 0o600
)

// ErrBadName is returned for a name that is not a single path element.
var ErrBadName = errors.New("permit: invalid volume name")

// Dir is the permit directory.
type Dir string

// In returns the permit directory under the QSD state root.
func In(stateRoot string) Dir { return Dir(filepath.Join(stateRoot, DirName)) }

// Grant permits name. It returns once the permit survives a crash.
func (d Dir) Grant(name string) error {
	path, err := d.path(name)
	if err != nil {
		return err
	}

	err = os.MkdirAll(string(d), dirMode)
	if err != nil {
		return errors.Wrap(err, "permit: create the directory")
	}

	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, fileMode)
	if err != nil {
		return errors.Wrapf(err, "permit: grant %s", name)
	}

	err = file.Sync()
	closeErr := file.Close()

	if err != nil || closeErr != nil {
		return errors.Wrapf(errors.Join(err, closeErr), "permit: grant %s", name)
	}

	return d.sync()
}

// Revoke withdraws the permit of name; a missing permit is no error. It
// returns once the removal survives a crash.
func (d Dir) Revoke(name string) error {
	path, err := d.path(name)
	if err != nil {
		return err
	}

	err = os.Remove(path)
	if os.IsNotExist(err) {
		return nil
	}

	if err != nil {
		return errors.Wrapf(err, "permit: revoke %s", name)
	}

	return d.sync()
}

// Held reports whether name is permitted. An error to read counts as
// no permit for the caller that starts daemons: it returns the error
// and false.
func (d Dir) Held(name string) (bool, error) {
	path, err := d.path(name)
	if err != nil {
		return false, err
	}

	_, err = os.Stat(path)
	if err == nil {
		return true, nil
	}

	if os.IsNotExist(err) {
		return false, nil
	}

	return false, errors.Wrapf(err, "permit: read %s", name)
}

// List names the permits held; a directory that does not exist holds
// none.
func (d Dir) List() ([]string, error) {
	entries, err := os.ReadDir(string(d))
	if os.IsNotExist(err) {
		return nil, nil
	}

	if err != nil {
		return nil, errors.Wrap(err, "permit: list")
	}

	names := make([]string, 0, len(entries))

	for _, entry := range entries {
		if entry.Type().IsRegular() {
			names = append(names, entry.Name())
		}
	}

	return names, nil
}

func (d Dir) path(name string) (string, error) {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\x00") {
		return "", errors.Wrapf(ErrBadName, "%q", name)
	}

	return filepath.Join(string(d), name), nil
}

func (d Dir) sync() error {
	dir, err := os.Open(string(d))
	if err != nil {
		return errors.Wrap(err, "permit: open the directory")
	}

	err = dir.Sync()
	closeErr := dir.Close()

	return errors.Wrap(errors.Join(err, closeErr), "permit: sync the directory")
}
