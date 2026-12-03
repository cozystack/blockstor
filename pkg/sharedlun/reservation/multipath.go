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

package reservation

import (
	"errors"
	"fmt"
	"time"
)

// ErrPartial: a register of a key over itself found the key held on some
// live paths of a multipath map and not on others, a path that came back
// or is new. The node is still registered; its registrar adds the key to
// the other paths (Paths) under its guards.
var ErrPartial = errors.New("the key is registered on some paths of the multipath map only")

// Path is one live path of a multipath map: its own I_T nexus to the LUN.
type Path struct {
	Device

	// Name is the path's block device, such as sdc.
	Name string
}

// Multipath is the Device of a multipath map (D52): reads and the
// commands that act on the LUN as a whole go through one live path,
// registrations through each.
type Multipath interface {
	Device

	// Paths are the paths that were live when the map was opened.
	Paths() []Path

	// CommandBound is how long a command sent to any path of the map,
	// live or not, can still reach the target (PathCommandBound); zero
	// when it is not known.
	CommandBound() time.Duration
}

// NoRetryRegisterer is a path that can send REGISTER once, without the
// SCSI midlayer's retries, with PathRegisterTimeout (D52).
type NoRetryRegisterer interface {
	RegisterNoRetry(oldKey, newKey uint64) error
}

// errNoRetryRegister: the path's device cannot send a register without
// retries, so a path is not added behind a live registration.
var errNoRetryRegister = errors.New("the path cannot send a register without retries")

// RegisterNoRetry registers through the path once (NoRetryRegisterer).
func (p Path) RegisterNoRetry(oldKey, newKey uint64) error {
	registerer, ok := p.Device.(NoRetryRegisterer)
	if !ok {
		return fmt.Errorf("%s: %w", p.Name, errNoRetryRegister)
	}

	err := registerer.RegisterNoRetry(oldKey, newKey)
	if err != nil {
		return fmt.Errorf("%s: %w", p.Name, err)
	}

	return nil
}

// NewMultipath is the Device over the live paths of a map, with the
// map's command bound (zero for unknown). At least one path is needed.
func NewMultipath(paths []Path, bound time.Duration) (Multipath, error) {
	if len(paths) == 0 {
		return nil, fmt.Errorf("%w: no path of the multipath map is live", ErrTransient)
	}

	return &multipath{paths: paths, bound: bound}, nil
}

type multipath struct {
	paths []Path
	bound time.Duration
}

func (m *multipath) Paths() []Path { return m.paths }

func (m *multipath) CommandBound() time.Duration { return m.bound }

func (m *multipath) Close() error {
	errs := make([]error, 0, len(m.paths))
	for _, path := range m.paths {
		errs = append(errs, path.Close())
	}

	return errors.Join(errs...)
}

// Register acts on every live path:
//   - a register over itself (the check) answers nil when every path
//     holds the key, ErrConflict when none does, and ErrPartial when some
//     do; a path that cannot answer leaves the check undecided;
//   - a register of a new key (from zero) registers every path, and a
//     path that is already registered with the key is left alone;
//   - an unregister (to zero) unregisters every path that holds the key.
func (m *multipath) Register(oldKey, newKey uint64) error {
	switch {
	case oldKey == newKey:
		return m.check(oldKey)
	case oldKey == 0:
		return m.each(func(path Path) error {
			err := path.Register(0, newKey)
			if errors.Is(err, ErrConflict) {
				return path.Register(newKey, newKey)
			}

			return err
		})
	case newKey == 0:
		return m.each(func(path Path) error {
			err := path.Register(oldKey, 0)
			if errors.Is(err, ErrConflict) {
				return nil // not registered through this path
			}

			return err
		})
	default:
		return m.each(func(path Path) error { return path.Register(oldKey, newKey) })
	}
}

func (m *multipath) Reserve(key uint64) error {
	return m.first(true, func(path Path) error { return path.Reserve(key) })
}

func (m *multipath) PreemptAbort(key, victim uint64) error {
	return m.first(true, func(path Path) error { return path.PreemptAbort(key, victim) })
}

func (m *multipath) Clear(key uint64) error {
	return m.first(true, func(path Path) error { return path.Clear(key) })
}

func (m *multipath) ReadKeys() ([]uint64, error) {
	var keys []uint64

	err := m.first(false, func(path Path) error {
		var err error

		keys, err = path.ReadKeys()

		return err
	})

	return keys, err
}

func (m *multipath) ReadReservation() (Reservation, error) {
	var rsv Reservation

	err := m.first(false, func(path Path) error {
		var err error

		rsv, err = path.ReadReservation()

		return err
	})

	return rsv, err
}

func (m *multipath) Capabilities() (Capabilities, error) {
	var caps Capabilities

	err := m.first(false, func(path Path) error {
		var err error

		caps, err = path.Capabilities()

		return err
	})

	return caps, err
}

func (m *multipath) check(key uint64) error {
	var held, missing int

	var errs []error

	for _, path := range m.paths {
		err := path.Register(key, key)

		switch {
		case err == nil:
			held++
		case errors.Is(err, ErrConflict):
			missing++
		default:
			errs = append(errs, fmt.Errorf("path %s: %w", path.Name, err))
		}
	}

	switch {
	case len(errs) > 0:
		return errors.Join(errs...)
	case held == 0:
		return ErrConflict
	case missing > 0:
		return ErrPartial
	default:
		return nil
	}
}

// each runs fn on every path and joins the failures with the path names.
func (m *multipath) each(fn func(Path) error) error {
	var errs []error

	for _, path := range m.paths {
		err := fn(path)
		if err != nil {
			errs = append(errs, fmt.Errorf("path %s: %w", path.Name, err))
		}
	}

	return errors.Join(errs...)
}

// first runs fn on the paths in order until one answers: a transient
// failure moves on to the next path, and so does a conflict when
// nextOnConflict (a command that needs this node's registration, which a
// path that came back may not have yet). Every failure is returned when
// no path answers.
func (m *multipath) first(nextOnConflict bool, fn func(Path) error) error {
	var errs []error

	for _, path := range m.paths {
		err := fn(path)
		if err == nil {
			return nil
		}

		errs = append(errs, fmt.Errorf("path %s: %w", path.Name, err))

		moveOn := errors.Is(err, ErrTransient) || (nextOnConflict && errors.Is(err, ErrConflict))
		if !moveOn {
			break
		}
	}

	return errors.Join(errs...)
}
