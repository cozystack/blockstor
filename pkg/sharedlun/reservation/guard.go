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
	"io"
	"path/filepath"
	"sync"
	"time"
)

// ErrPathStuck: a reservation command sent to a path of a multipath map
// has not returned within the guard's wait, as when the path's iSCSI
// session is in recovery and the command sits in its queue, where its own
// timeout does not run (D52). The path is left out, as a path that is not
// live is, and gets no other command until that one returned.
var ErrPathStuck = errors.New("a reservation command to the path has not returned; the path is left out until it does")

// PathCommandWait is how long a caller waits for one command on a path of
// a multipath map before it leaves the path out: twice the register's own
// PathRegisterTimeout, while a command on a healthy path takes
// milliseconds.
const PathCommandWait = 2 * PathRegisterTimeout

// PathGuard runs the commands sent to the paths of multipath maps, so that
// a path whose command does not return holds its caller for Wait at most,
// and gets no second command while the first is still in flight. A
// command outlives the device it was sent through, so one guard serves
// every device of a process.
type PathGuard struct {
	// Wait is PathCommandWait when zero.
	Wait time.Duration

	// expired, when set, answers per path a channel closed once a command
	// on the path is known not to return: the command is given up then,
	// before Wait. The fake target sets it, so a stuck path is left behind
	// as its command blocks, whatever the scheduler does to a timer.
	expired func(path string) <-chan struct{}

	mu sync.Mutex
	// busy holds, per path, the command in flight.
	busy map[string]*pathCall
}

// pathCall is a command in flight on a path; closers are the devices
// closed once it returned, since a device must stay open under it.
type pathCall struct {
	closers []func() error
}

// Stuck reports whether a command sent to path has not returned yet.
func (g *PathGuard) Stuck(path string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()

	_, busy := g.busy[path]

	return busy
}

func (g *PathGuard) wait() time.Duration {
	if g.Wait > 0 {
		return g.Wait
	}

	return PathCommandWait
}

// run sends fn to path: ErrPathStuck at once while an earlier command on
// the path is in flight, and after Wait when command has not returned by then.
// command runs on in the background until it returns.
func (g *PathGuard) run(path string, command func() error) error {
	g.mu.Lock()

	if _, busy := g.busy[path]; busy {
		g.mu.Unlock()

		return fmt.Errorf("%w: an earlier command is still in flight", ErrPathStuck)
	}

	if g.busy == nil {
		g.busy = map[string]*pathCall{}
	}

	call := &pathCall{}
	g.busy[path] = call
	g.mu.Unlock()

	done := make(chan error, 1)

	go func() {
		err := command()

		g.mu.Lock()
		delete(g.busy, path)

		closers := call.closers
		g.mu.Unlock()

		for _, closeFn := range closers {
			_ = closeFn()
		}

		done <- err
	}()

	var expired <-chan struct{}
	if g.expired != nil {
		expired = g.expired(path)
	}

	timer := time.NewTimer(g.wait())
	defer timer.Stop()

	select {
	case err := <-done:
		return err
	case <-expired:
		return fmt.Errorf("%w: the command blocked", ErrPathStuck)
	case <-timer.C:
		return fmt.Errorf("%w: no answer within %v", ErrPathStuck, g.wait())
	}
}

// closeAfter closes a device of path once the command in flight on the
// path returned, at once when there is none.
func (g *PathGuard) closeAfter(path string, closeFn func() error) error {
	g.mu.Lock()

	if call, busy := g.busy[path]; busy {
		call.closers = append(call.closers, closeFn)
		g.mu.Unlock()

		return nil
	}

	g.mu.Unlock()

	return closeFn()
}

// guardSingle runs the commands of a device that is not a multipath map
// under guard, as a path's are: a read or a register that does not
// return, on a LUN that stopped answering or a session in recovery,
// holds the caller for the guard's wait only (ErrPathStuck), and the
// device gets no second command until it returned. Without it such a
// command would hold the space's pass, its renew of the registration
// check and its fence follow-up, for as long as it hangs. The device is
// named by the node it resolves to, so one LUN has one command in flight
// whatever name opened it.
func guardSingle(dev Device, path string, guard *PathGuard) Device {
	return guardedPath{dev: dev, name: singleKey(path), guard: guard}
}

// singleKey is the guard's key of a device that is not a multipath map:
// the device node its path resolves to.
func singleKey(path string) string {
	target, err := filepath.EvalSymlinks(path)
	if err != nil {
		return path
	}

	return target
}

// guardOpen opens the device of path under guard, as a command: open(2)
// of a block device can wait on a session in recovery or on a device in
// SCSI error handling, and then holds its caller for the guard's wait
// only (ErrPathStuck), and the path gets no command while the open is in
// flight. A device opened after its caller gave up is closed.
func guardOpen[D io.Closer](guard *PathGuard, path string, open func() (D, error)) (D, error) {
	var (
		mu        sync.Mutex
		opened    D
		have      bool
		abandoned bool
	)

	err := guard.run(path, func() error {
		dev, err := open()
		if err != nil {
			return err
		}

		mu.Lock()
		defer mu.Unlock()

		if abandoned {
			return dev.Close()
		}

		opened, have = dev, true

		return nil
	})

	mu.Lock()
	defer mu.Unlock()

	if err != nil {
		abandoned = true

		if have {
			_ = opened.Close()
		}

		var none D

		return none, err
	}

	return opened, nil
}

// guardedPath is the device of one path with its commands run by a guard.
type guardedPath struct {
	dev   Device
	name  string
	guard *PathGuard
}

func (p guardedPath) Register(oldKey, newKey uint64) error {
	return p.guard.run(p.name, func() error { return p.dev.Register(oldKey, newKey) })
}

func (p guardedPath) Replace(newKey uint64) error {
	return p.guard.run(p.name, func() error { return p.dev.Replace(newKey) })
}

// ReplaceNoRetry keeps the path a NoRetryRegisterer when its device is.
func (p guardedPath) ReplaceNoRetry(newKey uint64) error {
	registerer, ok := p.dev.(NoRetryRegisterer)
	if !ok {
		return errNoRetryRegister
	}

	return p.guard.run(p.name, func() error { return registerer.ReplaceNoRetry(newKey) })
}

// RegisterNoRetry keeps the path a NoRetryRegisterer when its device is.
func (p guardedPath) RegisterNoRetry(oldKey, newKey uint64) error {
	registerer, ok := p.dev.(NoRetryRegisterer)
	if !ok {
		return errNoRetryRegister
	}

	return p.guard.run(p.name, func() error { return registerer.RegisterNoRetry(oldKey, newKey) })
}

func (p guardedPath) Reserve(key uint64) error {
	return p.guard.run(p.name, func() error { return p.dev.Reserve(key) })
}

func (p guardedPath) Release(key uint64) error {
	return p.guard.run(p.name, func() error { return p.dev.Release(key) })
}

func (p guardedPath) PreemptAbort(key, victim uint64) error {
	return p.guard.run(p.name, func() error { return p.dev.PreemptAbort(key, victim) })
}

func (p guardedPath) Clear(key uint64) error {
	return p.guard.run(p.name, func() error { return p.dev.Clear(key) })
}

func (p guardedPath) ReadKeys() ([]uint64, error) {
	var keys []uint64

	err := p.guard.run(p.name, func() error {
		var err error

		keys, err = p.dev.ReadKeys()

		return err //nolint:wrapcheck // the map names the path
	})
	if err != nil {
		return nil, err
	}

	return keys, nil
}

func (p guardedPath) ReadReservation() (Reservation, error) {
	var rsv Reservation

	err := p.guard.run(p.name, func() error {
		var err error

		rsv, err = p.dev.ReadReservation()

		return err //nolint:wrapcheck // the map names the path
	})
	if err != nil {
		return Reservation{}, err
	}

	return rsv, nil
}

func (p guardedPath) Capabilities() (Capabilities, error) {
	var caps Capabilities

	err := p.guard.run(p.name, func() error {
		var err error

		caps, err = p.dev.Capabilities()

		return err //nolint:wrapcheck // the map names the path
	})
	if err != nil {
		return Capabilities{}, err
	}

	return caps, nil
}

func (p guardedPath) Close() error {
	return p.guard.closeAfter(p.name, p.dev.Close)
}
