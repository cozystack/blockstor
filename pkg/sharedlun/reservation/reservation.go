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

// Package reservation drives the persistent reservation of a shared LUN
// through its block device (docs/shared-lun.md 9.4, D41): the kernel's
// generic reservation ioctls for every change, and for reading the keys
// and the reservation either the kernel's read ioctls or, on SCSI
// devices of a kernel without them, PERSISTENT RESERVE IN through SG_IO.
// Nothing outside the process is run.
package reservation

import (
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"math/bits"
	"slices"

	"github.com/cozystack/blockstor/pkg/naming"
)

// Errors a device answers with.
var (
	// ErrConflict is RESERVATION CONFLICT: the command was refused by the
	// target's reservation rules. A register of a key over itself
	// answers it when this initiator port is not registered with the key.
	ErrConflict = errors.New("reservation conflict")
	// ErrNotSupported: the device, its driver or the kernel cannot do
	// the operation (EOPNOTSUPP, or ILLEGAL REQUEST from the target).
	ErrNotSupported = errors.New("persistent reservations are not supported")
	// ErrRefused: the target refused a field of the command (EINVAL).
	// For a register it is the APTPL bit the kernel always sets, on a
	// target that cannot persist (D44).
	ErrRefused = errors.New("the target refused a field of the reservation command")
	// ErrTransient: the device cannot take the command now (ENOTTY from
	// a device-mapper map without a usable table, EAGAIN while it is
	// suspended, EBUSY), or the command failed on the path or with an
	// I/O error rather than by a decision of the target (M3 of review
	// r4). Retried; never a reason for Unsupported, and never a lost
	// registration.
	ErrTransient = errors.New("the device cannot take reservation commands now")
	// ErrSense: the target answered CHECK CONDITION with a sense key a
	// retry is not known to clear (anything but NOT READY, UNIT
	// ATTENTION, ABORTED COMMAND and ILLEGAL REQUEST). It comes wrapped
	// in ErrTransient; the probe retries it a bounded number of times and
	// then counts the device as refusing (m4 of review r5).
	ErrSense = errors.New("the target answered CHECK CONDITION")
)

// ReasonRegistrationLost is the reason of a node's entry after its
// satellite found its key no longer registered through its path (D44).
// Until the coordinator preempted it, the key may still be listed under
// an older path of the node.
const ReasonRegistrationLost = "RegistrationLost: the node's key is not registered through its device"

// ReasonKeyRotation is the reason the coordinator writes in its own
// Registered entry when its current key is registered on more I_T
// nexuses than its device has live paths: a path that re-logged in got
// the key again and its dead nexus keeps it. A PREEMPT naming the key
// would remove the live paths too, so the controller gives the next
// epoch, the registrar moves every live path to it, and the copies of
// the old key are then a stale older epoch the coordinator removes.
const ReasonKeyRotation = "KeyRotation: this node's key is held by more I_T nexuses than its device has live paths"

// HeldOnEveryPath answers nil when every live path of dev holds key and
// answered: a single device, or each path of a multipath map, accepts a
// register of key over itself. Unlike the check of a map, a stuck path
// fails it, since it may be a live nexus holding another key.
func HeldOnEveryPath(dev Device, key uint64) error {
	paths, ok := dev.(Multipath)
	if !ok {
		err := dev.Register(key, key)
		if err != nil {
			return fmt.Errorf("register %s over itself: %w", FormatKey(key), err)
		}

		return nil
	}

	var errs []error

	for _, path := range paths.Paths() {
		err := path.Register(key, key)
		if err != nil {
			errs = append(errs, fmt.Errorf("path %s: %w", path.Name, err))
		}
	}

	return errors.Join(errs...)
}

// LivePaths is how many live paths dev has: one for a single device.
func LivePaths(dev Device) int {
	if mp, ok := dev.(Multipath); ok {
		return len(mp.Paths())
	}

	return 1
}

// TypeWriteExclusiveAllRegistrants is the SCSI reservation type 7 that
// the shared spaces use (D42). The kernel's ioctls number it 5.
const TypeWriteExclusiveAllRegistrants = 7

// Reservation is what READ RESERVATION answers.
type Reservation struct {
	// Held is false when no reservation exists.
	Held bool
	// Key is the holder's key; for an all-registrants type it is zero or
	// any registrant's.
	Key uint64
	// Type is the SCSI reservation type.
	Type uint8
}

// Capabilities is what REPORT CAPABILITIES answers.
type Capabilities struct {
	// PTPLCapable is PTPL_C: the target can persist through power loss.
	PTPLCapable bool
	// PTPLActive is PTPL_A: persistence through power loss is on.
	PTPLActive bool
	// TypeMaskValid is TMV: Types lists the supported types.
	TypeMaskValid bool
	// WriteExclusiveAllRegistrants is the WR_EX_AR bit of the type mask.
	WriteExclusiveAllRegistrants bool
}

// Device is one LUN's reservation, through this node's path to it. Keys
// are 64-bit; zero is "no key".
type Device interface {
	// Register replaces this initiator's key oldKey by newKey: oldKey
	// zero registers an unregistered initiator, newKey zero unregisters.
	// With oldKey == newKey it changes nothing and answers ErrConflict
	// unless this initiator is registered with that key.
	Register(oldKey, newKey uint64) error
	// Replace registers newKey for this initiator whatever key it holds,
	// with REGISTER AND IGNORE EXISTING KEY: the registration of this
	// node's own nexus, which may still hold a key the target kept from
	// an earlier space on the LUN. Never a check: it succeeds for any
	// initiator.
	Replace(newKey uint64) error
	// Reserve takes the reservation of type 7 under key.
	Reserve(key uint64) error
	// Release gives up the reservation of type 7 under key. Under an
	// all-registrants type every registrant holds the reservation, so
	// any registered initiator releases it for all; with no reservation
	// held it changes nothing. Only the removal of a space sends it
	// (D61).
	Release(key uint64) error
	// PreemptAbort removes every registration of victim and aborts the
	// commands they have queued at the target.
	PreemptAbort(key, victim uint64) error
	// Clear removes every registration and the reservation.
	Clear(key uint64) error
	// ReadKeys lists the registered keys.
	ReadKeys() ([]uint64, error)
	// ReadReservation reports the reservation.
	ReadReservation() (Reservation, error)
	// Capabilities reports REPORT CAPABILITIES; ErrNotSupported where
	// the device cannot be asked.
	Capabilities() (Capabilities, error)
	// Close releases the device.
	Close() error
}

// Opener opens the device node of a LUN.
type Opener interface {
	Open(path string) (Device, error)
}

// keyMarker is the top byte of every key blockstor registers, so the
// coordinator can tell its keys from anything else on the LUN.
const keyMarker = 0xB5

// MaxEpoch is the largest key epoch the low three bytes of a key carry.
const MaxEpoch = 1<<24 - 1

// Key is node's key at epoch (D43): the marker, a 32-bit FNV-1a hash of
// the lowercased node name, and the epoch in the low three bytes.
func Key(node string, epoch int64) uint64 {
	return keyMarker<<56 | uint64(NodeHash(node))<<24 | uint64(epoch&MaxEpoch)
}

// NodeHash is the node part of the node's keys: a hash of the node's
// name as a key (pkg/naming), so every spelling of the node hashes alike.
func NodeHash(node string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(naming.Key(node)))

	return h.Sum32()
}

// Ours reports whether key has blockstor's layout.
func Ours(key uint64) bool {
	return key>>56 == keyMarker
}

// KeyHash and KeyEpoch split a key of blockstor's layout.
func KeyHash(key uint64) uint32 { return uint32(key >> 24 & math.MaxUint32) }

// KeyEpoch is the epoch part of key.
func KeyEpoch(key uint64) int64 { return int64(key & MaxEpoch) }

// Listed reports whether the device lists key among its registrations,
// the first half of the registration check of docs/shared-lun.md 9.4
// (D44). A listed key may belong to a nexus the node no longer uses.
func Listed(dev Device, key uint64) (bool, error) {
	keys, err := dev.ReadKeys()
	if err != nil {
		return false, fmt.Errorf("read keys: %w", err)
	}

	return slices.Contains(keys, key), nil
}

// FormatKey prints a key the way sg_persist does, for messages.
func FormatKey(key uint64) string {
	return fmt.Sprintf("0x%x", key)
}

// FormatPrefix is the part of node's keys every epoch shares, blockstor's
// marker and the node's hash, as logs show it.
func FormatPrefix(node string) string {
	return KeyPrefix(Key(node, 0))
}

// KeyPrefix is the part of key every epoch shares, as FormatPrefix
// prints it.
func KeyPrefix(key uint64) string {
	return FormatKey(key >> bits.Len64(MaxEpoch))
}

// EpochsExhausted names the prefixes a scan found a key of at MaxEpoch:
// no member of those prefixes can be given an epoch above it, so no
// member registers until the key is cleared from the LU
// (docs/storage-pool-lost.md 4.2).
func EpochsExhausted(maxEpochByPrefix map[string]int64) []string {
	var out []string

	for prefix, epoch := range maxEpochByPrefix {
		if epoch >= MaxEpoch {
			out = append(out, prefix)
		}
	}

	slices.Sort(out)

	return out
}

// EpochFloor is the highest epoch of node's key a LU carried before the
// space registered any (docs/storage-pool-lost.md 4.2); found false when
// it carried none.
func EpochFloor(maxEpochByPrefix map[string]int64, node string) (int64, bool) {
	floor, found := maxEpochByPrefix[FormatPrefix(node)]

	return floor, found
}
