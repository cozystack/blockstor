// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"context"
	"slices"
	"testing"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/dm"
)

// tableDM is a consumer's device with a live table, which records the
// calls that change it.
type tableDM struct {
	Mapper

	table string
	calls []string
	// suspendErr fails the suspends.
	suspendErr error
}

func (*tableDM) DeviceNumber(string) (string, error) { return "252:0", nil }

func (*tableDM) Info(context.Context, string) (dm.Info, error) { return dm.Info{}, nil }

func (d *tableDM) Table(context.Context, string) (string, error) { return d.table, nil }

func (d *tableDM) Reload(_ context.Context, _, table string) error {
	d.calls = append(d.calls, "reload "+table)

	return nil
}

func (d *tableDM) Suspend(context.Context, string) error {
	d.calls = append(d.calls, "suspend")

	return d.suspendErr
}

func (d *tableDM) Resume(context.Context, string) error {
	d.calls = append(d.calls, "resume")

	return nil
}

// daemonHandle is a daemon that runs until its exited is closed.
type daemonHandle struct {
	Handle

	exited chan struct{}
}

func (h daemonHandle) Exited() <-chan struct{} { return h.exited }

// QMP is no monitor: the volume runs no merge job.
func (daemonHandle) QMP() QMP { return nil }

func exitedHandle() daemonHandle {
	h := daemonHandle{exited: make(chan struct{})}
	close(h.exited)

	return h
}

const (
	grown   = "0 419430400 linear 252:0 0"
	current = "0 209715200 linear 252:0 0"
)

func consumerVolume(d *tableDM, handle Handle) *volume {
	return &volume{
		sup:    &Supervisor{DM: d},
		rec:    Record{Spec: VolumeSpec{Spec: daemon.Spec{Name: "bsq-v_00000", Size: 200 << 30}, DMName: "bs-v_00000"}},
		disk:   "/dev/vdz",
		handle: handle,
	}
}

// Q5: the consumer's device is given a new table only while a daemon
// runs behind the disk; a table that reads back as the one wanted is
// left alone with a daemon or without.
func TestTheConsumerDeviceChangesOnlyUnderADaemon(t *testing.T) {
	for _, tc := range []struct {
		name   string
		table  string
		handle Handle
		calls  []string
		err    error
	}{
		{name: "no daemon", table: current, handle: nil, calls: nil, err: ErrUnserved},
		{name: "exited daemon", table: current, handle: exitedHandle(), calls: nil, err: ErrUnserved},
		{
			name: "running daemon", table: current, handle: daemonHandle{exited: make(chan struct{})},
			calls: []string{"reload " + grown, "resume"}, err: nil,
		},
		{name: "unchanged", table: grown, handle: nil, calls: nil, err: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := &tableDM{table: tc.table}

			err := consumerVolume(d, tc.handle).mapConsumer(context.Background(), false)
			if !errors.Is(err, tc.err) || (tc.err == nil && err != nil) {
				t.Fatalf("err = %v", err)
			}

			if !slices.Equal(d.calls, tc.calls) {
				t.Fatalf("calls = %v", d.calls)
			}
		})
	}
}

// Q5: the watcher holds the device only while its daemon runs: a hold
// waits for the requests below the device, which nothing else answers.
// The release is never refused.
func TestTheWatcherHoldsOnlyUnderItsDaemon(t *testing.T) {
	d := &tableDM{}
	v := consumerVolume(d, nil)

	gone := v.suspendFunc("bs-v_00000", exitedHandle())
	if err := gone(context.Background(), true); !errors.Is(err, ErrUnserved) {
		t.Fatalf("hold without a daemon: %v", err)
	}

	if err := gone(context.Background(), false); err != nil {
		t.Fatalf("release without a daemon: %v", err)
	}

	live := v.suspendFunc("bs-v_00000", daemonHandle{exited: make(chan struct{})})
	if err := live(context.Background(), true); err != nil {
		t.Fatalf("hold: %v", err)
	}

	if !slices.Equal(d.calls, []string{"resume", "suspend"}) {
		t.Fatalf("calls = %v", d.calls)
	}
}

// Q5: a hold recorded for the device is not applied while no daemon
// serves the disk; the device stays as it is.
func TestARecordedHoldWaitsForADaemon(t *testing.T) {
	d := &tableDM{}

	err := consumerVolume(d, nil).syncSuspend(context.Background(), true)
	if !errors.Is(err, ErrUnserved) || len(d.calls) > 0 {
		t.Fatalf("err = %v, calls = %v", err, d.calls)
	}

	err = consumerVolume(d, daemonHandle{exited: make(chan struct{})}).syncSuspend(context.Background(), true)
	if err != nil || !slices.Equal(d.calls, []string{"suspend"}) {
		t.Fatalf("err = %v, calls = %v", err, d.calls)
	}
}
