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

package supervisor

import (
	"context"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/vdpa"
)

// ErrNotDrained: requests are still in flight to the kernel device after
// DMTimeout behind a drain daemon; it is not removed while they are.
var ErrNotDrained = errors.New("qsd: requests are still in flight to the device")

// drainPoll is how often the requests in flight are read while a drain
// daemon fails them.
const drainPoll = 20 * time.Millisecond

// release takes the kernel device down. The device is removed only
// behind a drain daemon and once no request is in flight to it: `vdpa
// dev del` waits for every request in flight, which only a daemon that
// answers completes, and while it waits it holds the vdpa netlink lock
// of the whole node, so every `vdpa` and `drbdsetup` call there hangs
// with it (X8 on the stand). The image daemon is therefore stopped
// first, under the bound of its quit and killed when it does not exit,
// which a daemon that is frozen or whose image does not answer never
// does; the drain daemon then fails what it left in flight.
func (v *volume) release(ctx context.Context) error {
	spec := &v.rec.Spec

	exists, err := v.sup.Host.VDUSEExists(spec.Name)
	if err != nil {
		return errors.WithStack(err)
	}

	if !exists {
		// Nothing is left to remove; a daemon without its device is
		// stopped.
		v.quitOrKill(ctx)

		return nil
	}

	if v.handle != nil && !isDrain(v.handle) {
		if v.quitOrKill(ctx) {
			v.sup.logChange("the image daemon did not quit; killed before its device is removed",
				"volume", spec.Name)
		}
	}

	if v.handle == nil {
		err = v.startDrain(ctx)
		if err != nil {
			return err
		}
	}

	err = v.waitDrained(ctx)
	if err != nil {
		return err
	}

	err = v.detach(ctx)
	if err != nil {
		return errors.Wrapf(err, "qsd: tear down %s", spec.Name)
	}

	v.handle, v.ready = nil, false

	return nil
}

// reviveDrain starts a drain daemon again when the one behind the device
// exited: what is in flight waits for a daemon that answers.
func (v *volume) reviveDrain(ctx context.Context) error {
	select {
	case <-v.handle.Exited():
	default:
		return nil
	}

	v.sup.logInfo("daemon exited", "volume", v.rec.Spec.Name, "kind", "drain", "during", "removal")
	v.handle, v.ready = nil, false

	return v.startDrain(ctx)
}

// waitDrained waits, for at most DMTimeout, until the drain daemon
// failed every request in flight to the device, flushes included.
func (v *volume) waitDrained(ctx context.Context) error {
	name := v.rec.Spec.Name
	deadline := time.Now().Add(v.sup.dmTimeout())

	for {
		err := v.reviveDrain(ctx)
		if err != nil {
			return err
		}

		pending, err := v.inflightRequests()
		if err != nil || pending == 0 {
			return err
		}

		if !time.Now().Before(deadline) {
			return errors.Wrapf(ErrNotDrained, "%s: %d requests after %s", name, pending, v.sup.dmTimeout())
		}

		select {
		case <-ctx.Done():
			return errors.WithStack(ctx.Err())
		case <-time.After(drainPoll):
		}
	}
}

// inflightRequests counts the requests in flight to the volume's disk
// and the flushes it holds; none once it has no disk.
func (v *volume) inflightRequests() (int64, error) {
	disk, err := v.sup.Host.Disk(v.rec.Spec.Name)
	if errors.Is(err, vdpa.ErrNoDisk) {
		return 0, nil
	}

	if err != nil {
		return 0, errors.WithStack(err)
	}

	inflight, err := v.sup.Host.Inflight(disk)
	if err != nil {
		return 0, errors.WithStack(err)
	}

	flushes, err := v.sup.Host.Flushes(disk)
	if err == nil {
		inflight += flushes
	}

	return inflight, nil
}

// detach removes the device behind the drain daemon under the bound of a
// device call (Q5): one that does not return within twice DMTimeout is
// left behind, recorded as stuck on the consumer's device, and not
// started again until it returned; the volume is DeviceStuck. A drain
// daemon that exits while the removal waits is replaced at once, by the
// actor that waits, since the removal waits for what it answered.
func (v *volume) detach(ctx context.Context) error {
	spec := &v.rec.Spec
	key := spec.DMName

	if prev, ok := v.sup.stuck.get(key); ok {
		return errors.Wrapf(ErrDMStuck, "%s: %s since %s; the removal of %s waits", key, prev.op,
			prev.since.UTC().Format(time.RFC3339), spec.Name)
	}

	served := v.handle
	start := v.sup.clock().Now()
	done := make(chan error, 1)

	go func() { done <- v.sup.Daemons.Detach(context.WithoutCancel(ctx), served) }()

	bound := time.NewTimer(2 * v.sup.dmTimeout())
	defer bound.Stop()

	exited := v.handle.Exited()

	for {
		select {
		case err := <-done:
			return v.detached(served, err)
		case <-exited:
			exited = nil

			// The removal quits its daemon once the device is gone;
			// only a daemon that died under a device still there is
			// replaced.
			exists, err := v.sup.Host.VDUSEExists(spec.Name)
			if err == nil && exists {
				err = v.reviveDrain(ctx)
			}

			if err != nil {
				v.sup.leaveStuck(key, "vdpa del", start, func() { <-done })

				return errors.WithStack(err)
			}

			if exists {
				exited = v.handle.Exited()
			}
		case <-bound.C:
			v.sup.leaveStuck(key, "vdpa del", start, func() { <-done })

			return errors.Wrapf(ErrDMStuck, "%s: vdpa del of %s since %s", key, spec.Name,
				start.UTC().Format(time.RFC3339))
		case <-ctx.Done():
			v.sup.leaveStuck(key, "vdpa del", start, func() { <-done })

			return errors.WithStack(ctx.Err())
		}
	}
}

// detached ends a removal: a drain daemon started while it waited serves
// a device that is gone and is stopped; an error of the removal counts
// only while the device is still there. The end of the drain daemon with
// its device is logged, as its start is.
func (v *volume) detached(served Handle, err error) error {
	if v.handle != served {
		v.sup.Daemons.Kill(v.handle)
	}

	if err != nil {
		exists, existsErr := v.sup.Host.VDUSEExists(v.rec.Spec.Name)
		if existsErr != nil || exists {
			return err
		}
	}

	v.sup.logInfo("daemon exited", "volume", v.rec.Spec.Name, "kind", "drain", "during", "removal done")

	return nil
}
