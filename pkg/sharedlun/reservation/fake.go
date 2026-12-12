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
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

// FakeTarget is a LUN with SPC-4 persistent reservations as a
// conforming target implements them, seen from any number of initiator
// ports. Tests give each node a port and can move a node to a new port,
// as an iSCSI re-login with a new session identifier does.
type FakeTarget struct {
	mu sync.Mutex
	// regs is the registered key of each initiator port.
	regs map[string]uint64
	// reserved is set while the type 7 reservation is held.
	reserved bool
	// holder is the port LIO records as the reservation's holder: the
	// one that took it. A REGISTER that changes the holder's key keeps
	// the reservation and the holder (SPC-4, the REGISTER of a registered
	// I_T nexus with a matching key); a preempt of the holder's key makes
	// the issuer the holder; an unregistered holder hands it on while
	// other registrations remain, as LIO does for all registrants.
	holder string
	// ports maps a node to the initiator port it uses now.
	ports map[string]string

	// Unsupported makes every command answer ErrNotSupported.
	Unsupported bool
	// Transient makes every command answer ErrTransient, as a dm map
	// with all paths gone or suspended does.
	Transient bool
	// FailRead, when set, is what every read answers.
	FailRead error
	// TransientRegister makes only a register answer ErrTransient.
	TransientRegister bool
	// RefuseRegister makes a register answer ErrRefused, as a target
	// without PTPL_C answers the APTPL bit the kernel sets.
	RefuseRegister bool
	// FailRegister, when set, is what every register answers: a failure
	// that is neither a conflict nor transient.
	FailRegister error
	// DeviceMapper names the nodes whose device is a device-mapper
	// device: their opener answers ErrDeviceMapper, as Route does.
	DeviceMapper map[string]bool
	// Refused names the nodes whose opener refuses the device with the
	// given reason (ReasonMultipathdKeys, for one).
	Refused map[string]string
	// Multipath names the paths of the nodes whose device is a multipath
	// map: their opener opens one nexus per live path, as BlockOpener
	// does (D52).
	Multipath map[string][]string
	// PathBound is the command bound of a node's multipath map; a node
	// without one reports an unknown bound.
	PathBound map[string]time.Duration
	// DownPaths are the paths, as "<node>/<path>", that are not live: the
	// opener leaves them out, and a command on one opened before answers
	// ErrTransient.
	DownPaths map[string]bool
	// FailRegisterOnce, when set, is what a register without retries
	// answers without running.
	FailRegisterOnce error
	// LoseRegisterOnceAnswer, when set, is what a register without
	// retries answers after the target ran it: the command executed and
	// its answer was lost on the transport.
	LoseRegisterOnceAnswer error
	// BeforeRegister, when set, runs before every register, outside the
	// target's lock, with the command's port: a test makes another node
	// act between two commands of a node.
	BeforeRegister func(port string, oldKey, newKey uint64)
	// StuckPaths are the paths, as "<node>/<path>", whose commands do not
	// return until the channel is closed, as on a path whose iSCSI
	// session is in recovery (StickPath).
	StuckPaths map[string]chan struct{}
	// OnStuck, when set, runs outside the target's lock as a command
	// blocks on a stuck path, with the path, before the guard gives the
	// command up: a test reads what the caller reported before it.
	OnStuck func(path string)
	// blocked is, per path, closed once a command blocked on the stuck
	// path: the guard gives the command up then (PathGuard.expired).
	blocked map[string]*blockedPath
	// Guard runs the commands of the multipath paths this target's
	// openers open; a test shortens its Wait.
	Guard *PathGuard
	// Caps is what REPORT CAPABILITIES answers; CapsErr replaces it.
	Caps    Capabilities
	CapsErr error
	// Log records the commands, as "<node> <op> <args>".
	Log []string
}

// NewFakeTarget returns a target that supports type 7 and persists
// through power loss.
func NewFakeTarget() *FakeTarget {
	target := &FakeTarget{
		regs:  map[string]uint64{},
		ports: map[string]string{},
		Caps:  Capabilities{PTPLCapable: true, PTPLActive: true, TypeMaskValid: true, WriteExclusiveAllRegistrants: true},
	}
	target.Guard = &PathGuard{expired: target.blockedOn}

	return target
}

// blockedPath is closed once a command blocked on a stuck path.
type blockedPath struct {
	ch     chan struct{}
	closed bool
}

// StickPath makes every command on one path of a multipath node, or on
// the device of a node without multipath when path is empty, block until
// release is called; release lets the blocked commands run.
func (t *FakeTarget) StickPath(node, path string) func() {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.StuckPaths == nil {
		t.StuckPaths = map[string]chan struct{}{}
	}

	key := node
	if path != "" {
		key += "/" + path
	}

	ch := make(chan struct{})
	t.StuckPaths[key] = ch

	return sync.OnceFunc(func() {
		t.mu.Lock()
		delete(t.StuckPaths, key)
		delete(t.blocked, key)
		t.mu.Unlock()
		close(ch)
	})
}

// Sent counts the commands logged so far whose entry starts with prefix,
// such as "node-b/sdd register".
func (t *FakeTarget) Sent(prefix string) int {
	t.mu.Lock()
	defer t.mu.Unlock()

	n := 0

	for _, entry := range t.Log {
		if strings.HasPrefix(entry, prefix) {
			n++
		}
	}

	return n
}

// Opener returns node's opener: every path opens the LUN through the
// node's current port.
func (t *FakeTarget) Opener(node string) Opener {
	return fakeOpener{t: t, node: node}
}

// Relogin moves node to a new initiator port; its registration stays
// behind under the old one.
func (t *FakeTarget) Relogin(node string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.ports[node] = t.port(node) + "'"
}

// ReloginPath moves one path of a multipath node to a new initiator
// port, as a new path or a re-login with a new session identifier does:
// the path is not registered.
func (t *FakeTarget) ReloginPath(node, path string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	name := node + "/" + path
	t.ports[name] = t.port(name) + "'"
}

// RegisteredPath reports the key of one path of a multipath node.
func (t *FakeTarget) RegisteredPath(node, path string) (uint64, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	key, ok := t.regs[t.port(node+"/"+path)]

	return key, ok
}

// Restart loses every registration and the reservation, as a target
// without persistence does.
func (t *FakeTarget) Restart() {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.regs = map[string]uint64{}
	t.reserved, t.holder = false, ""
}

// Holder reports the key of the port recorded as the reservation's
// holder.
func (t *FakeTarget) Holder() (uint64, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	key, ok := t.regs[t.holder]

	return key, ok && t.reserved
}

// Keys lists the registered keys.
func (t *FakeTarget) Keys() []uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()

	return t.keys()
}

// Reserved reports whether the reservation is held.
func (t *FakeTarget) Reserved() bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	return t.reserved
}

// CanWrite reports whether node's writes reach the LUN.
func (t *FakeTarget) CanWrite(node string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	_, registered := t.regs[t.port(node)]

	return !t.reserved || registered
}

// Registered reports node's key through its current port.
func (t *FakeTarget) Registered(node string) (uint64, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	key, ok := t.regs[t.port(node)]

	return key, ok
}

// RegisterAs registers key from a port of its own, as a node ignoring
// the rules (or a human with sg_persist) would.
func (t *FakeTarget) RegisterAs(port string, key uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.regs[port] = key
}

// blockedOn answers the channel closed once a command blocks on path.
func (t *FakeTarget) blockedOn(path string) <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()

	return t.blockedPath(path).ch
}

// blockedPath is path's entry in blocked, made when missing; t.mu held.
func (t *FakeTarget) blockedPath(path string) *blockedPath {
	if t.blocked == nil {
		t.blocked = map[string]*blockedPath{}
	}

	b := t.blocked[path]
	if b == nil {
		b = &blockedPath{ch: make(chan struct{})}
		t.blocked[path] = b
	}

	return b
}

// unregister removes port's registration; the holder's goes on to
// another registration, and the last one releases the reservation.
func (t *FakeTarget) unregister(port string) {
	delete(t.regs, port)

	if len(t.regs) == 0 {
		t.reserved, t.holder = false, ""

		return
	}

	if port == t.holder {
		for p := range t.regs {
			t.holder = p

			break
		}
	}
}

func (t *FakeTarget) port(node string) string {
	if p, ok := t.ports[node]; ok {
		return p
	}

	return node
}

func (t *FakeTarget) keys() []uint64 {
	out := make([]uint64, 0, len(t.regs))
	for _, k := range t.regs {
		out = append(out, k)
	}

	slices.Sort(out)

	return out
}

type fakeOpener struct {
	t    *FakeTarget
	node string
}

func (o fakeOpener) Open(path string) (Device, error) {
	o.t.mu.Lock()
	mapper := o.t.DeviceMapper[o.node]
	refused := o.t.Refused[o.node]
	names := slices.Clone(o.t.Multipath[o.node])
	bound := o.t.PathBound[o.node]
	down := map[string]bool{}

	for _, name := range names {
		down[name] = o.t.DownPaths[o.node+"/"+name]
	}

	o.t.mu.Unlock()

	if mapper {
		return nil, RefusedDevice(ReasonDeviceMapper, path)
	}

	if refused != "" {
		return nil, RefusedDevice(refused, path)
	}

	if names == nil {
		return guardedPath{dev: &fakeDevice{t: o.t, node: o.node}, name: o.node, guard: o.t.Guard}, nil
	}

	var live []Path

	for _, name := range names {
		if !down[name] {
			live = append(live, Path{Name: name, id: o.node + "/" + name, Device: &fakeDevice{t: o.t, node: o.node, path: name}})
		}
	}

	return NewMultipath(live, bound, o.t.Guard)
}

type fakeDevice struct {
	t    *FakeTarget
	node string
	// path is the path of a multipath node, "" for a single device.
	path string
}

func (d *fakeDevice) Close() error { return nil }

func (d *fakeDevice) Register(oldKey, newKey uint64) error {
	return d.register("register", oldKey, newKey)
}

// RegisterNoRetry is Register logged as "register-once" (D52).
func (d *fakeDevice) RegisterNoRetry(oldKey, newKey uint64) error {
	return d.register(registerOnce, oldKey, newKey)
}

// Replace is REGISTER AND IGNORE EXISTING KEY, logged as "replace".
func (d *fakeDevice) Replace(newKey uint64) error {
	return d.replace("replace", newKey)
}

// ReplaceNoRetry is Replace logged as "replace-once".
func (d *fakeDevice) ReplaceNoRetry(newKey uint64) error {
	return d.replace("replace-once", newKey)
}

func (d *fakeDevice) Reserve(key uint64) error {
	port, err := d.begin("reserve", key)
	defer d.t.mu.Unlock()

	if err != nil {
		return err
	}

	if !d.holds(port, key) {
		return ErrConflict
	}

	d.t.reserved, d.t.holder = true, port

	return nil
}

// Release gives up the type 7 reservation: every registrant holds it, so
// any registered port releases it for all (SPC-4 5.13.11.2.3; LIO's
// all-registrants holder test). With no reservation it changes nothing.
func (d *fakeDevice) Release(key uint64) error {
	port, err := d.begin("release", key)
	defer d.t.mu.Unlock()

	if err != nil {
		return err
	}

	if !d.holds(port, key) {
		return ErrConflict
	}

	d.t.reserved, d.t.holder = false, ""

	return nil
}

func (d *fakeDevice) PreemptAbort(key, victim uint64) error {
	port, err := d.begin("preempt-abort", key, victim)
	defer d.t.mu.Unlock()

	if err != nil {
		return err
	}

	if !d.holds(port, key) || !slices.Contains(d.t.keys(), victim) {
		return ErrConflict
	}

	holderKey, hasHolder := d.t.regs[d.t.holder]

	for p, k := range d.t.regs {
		if k == victim {
			d.t.unregister(p)
		}
	}

	// The holder's key preempted: the reservation is established again
	// for the issuer (SPC-4 5.13.11.4.3; LIO's holder branch).
	if _, issuer := d.t.regs[port]; issuer && d.t.reserved && hasHolder && holderKey == victim {
		d.t.holder = port
	}

	return nil
}

func (d *fakeDevice) Clear(key uint64) error {
	port, err := d.begin("clear", key)
	defer d.t.mu.Unlock()

	if err != nil {
		return err
	}

	if !d.holds(port, key) {
		return ErrConflict
	}

	d.t.regs = map[string]uint64{}
	d.t.reserved, d.t.holder = false, ""

	return nil
}

func (d *fakeDevice) ReadKeys() ([]uint64, error) {
	_, err := d.begin("read-keys")
	defer d.t.mu.Unlock()

	if err != nil {
		return nil, err
	}

	return d.t.keys(), nil
}

func (d *fakeDevice) ReadReservation() (Reservation, error) {
	_, err := d.begin("read-reservation")
	defer d.t.mu.Unlock()

	if err != nil || !d.t.reserved {
		return Reservation{}, err
	}

	return Reservation{Held: true, Key: d.t.regs[d.t.holder], Type: TypeWriteExclusiveAllRegistrants}, nil
}

func (d *fakeDevice) Capabilities() (Capabilities, error) {
	_, err := d.begin("capabilities")
	defer d.t.mu.Unlock()

	if err != nil {
		return Capabilities{}, err
	}

	if d.t.CapsErr != nil {
		return Capabilities{}, d.t.CapsErr
	}

	return d.t.Caps, nil
}

// registerOnce is the log name of a register without retries.
const registerOnce = "register-once"

// once: the command is sent without retries (a register or a replace).
func once(command string) bool { return strings.HasSuffix(command, "-once") }

func (d *fakeDevice) register(command string, oldKey, newKey uint64) error {
	if hook := d.t.BeforeRegister; hook != nil {
		d.t.mu.Lock()
		port := d.t.port(d.name())
		d.t.mu.Unlock()

		hook(port, oldKey, newKey)
	}

	port, err := d.begin(command, oldKey, newKey)
	defer d.t.mu.Unlock()

	if err != nil {
		return err
	}

	err = d.t.registerRefusal(command)
	if err != nil {
		return err
	}

	cur, registered := d.t.regs[port]

	switch {
	case !registered && oldKey != 0:
		return ErrConflict
	case registered && cur != oldKey:
		return ErrConflict
	case newKey == 0:
		d.t.unregister(port)
	default:
		d.t.regs[port] = newKey
	}

	if once(command) && d.t.LoseRegisterOnceAnswer != nil {
		return d.t.LoseRegisterOnceAnswer
	}

	return nil
}

// replace runs BeforeRegister as a register from zero.
func (d *fakeDevice) replace(command string, newKey uint64) error {
	if hook := d.t.BeforeRegister; hook != nil {
		d.t.mu.Lock()
		port := d.t.port(d.name())
		d.t.mu.Unlock()

		hook(port, 0, newKey)
	}

	port, err := d.begin(command, newKey)
	defer d.t.mu.Unlock()

	if err != nil {
		return err
	}

	err = d.t.registerRefusal(command)
	if err != nil {
		return err
	}

	if newKey == 0 {
		d.t.unregister(port)
	} else {
		d.t.regs[port] = newKey
	}

	if once(command) && d.t.LoseRegisterOnceAnswer != nil {
		return d.t.LoseRegisterOnceAnswer
	}

	return nil
}

// name is the device's port name before any re-login.
func (d *fakeDevice) name() string {
	if d.path == "" {
		return d.node
	}

	return d.node + "/" + d.path
}

// begin locks the target, logs the command, waits while its path is
// stuck, and answers ErrNotSupported on an unsupported target.
func (d *fakeDevice) begin(command string, args ...uint64) (string, error) {
	d.t.mu.Lock()

	var entry strings.Builder

	entry.WriteString(d.name() + " " + command)

	for _, a := range args {
		entry.WriteString(" " + FormatKey(a))
	}

	d.t.Log = append(d.t.Log, entry.String())

	// A command on a stuck path is logged as sent and waits for the
	// path, outside the lock.
	if stuck := d.t.StuckPaths[d.name()]; stuck != nil {
		onStuck, blocked := d.t.OnStuck, d.t.blockedPath(d.name())
		d.t.mu.Unlock()

		if onStuck != nil {
			onStuck(d.name())
		}

		d.t.mu.Lock()

		if !blocked.closed {
			blocked.closed = true
			close(blocked.ch)
		}

		d.t.mu.Unlock()
		<-stuck
		d.t.mu.Lock()
	}

	if d.t.Unsupported {
		return "", fmt.Errorf("%w: fake target", ErrNotSupported)
	}

	if d.t.Transient {
		return "", fmt.Errorf("%w: fake target", ErrTransient)
	}

	if d.t.FailRead != nil && strings.HasPrefix(command, "read-") {
		return "", d.t.FailRead
	}

	if d.path != "" && d.t.DownPaths[d.name()] {
		return "", fmt.Errorf("%w: path %s is down", ErrTransient, d.name())
	}

	return d.t.port(d.name()), nil
}

func (d *fakeDevice) holds(port string, key uint64) bool {
	cur, ok := d.t.regs[port]

	return ok && cur == key
}

// registerRefusal is what the target answers a register before running
// it, nil when it runs it.
func (t *FakeTarget) registerRefusal(command string) error {
	switch {
	case t.RefuseRegister:
		return fmt.Errorf("%w: fake target", ErrRefused)
	case t.TransientRegister:
		return fmt.Errorf("%w: fake target", ErrTransient)
	case t.FailRegister != nil:
		return t.FailRegister
	case once(command) && t.FailRegisterOnce != nil:
		return t.FailRegisterOnce
	}

	return nil
}
