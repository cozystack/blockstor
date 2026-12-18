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

package controllers

import (
	"sync"
	"testing"

	"github.com/cockroachdb/errors"

	"sigs.k8s.io/controller-runtime/pkg/client"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/drbd"
	"github.com/cozystack/blockstor/pkg/storage"
)

const (
	sizeTestMinor = "1000"
	sizeTestOld   = 1048584
	sizeTestGrown = 2097160
)

// deviceWithSize is deviceUpToDate as the device frame of an existing
// device reports it: with its minor and its size.
func deviceWithSize(minor string, sizeKib int64) *observation {
	ev := deviceUpToDate()
	ev.Volumes[0].Minor = minor
	ev.Volumes[0].DeviceSizeKib = sizeKib

	return ev
}

// sysfsSizes stands in for /sys/class/block: the size of each minor it
// knows, which a test can change as a resize would.
type sysfsSizes struct {
	mu    sync.Mutex
	sizes map[string]int64
}

func (s *sysfsSizes) set(minor string, sizeKib int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.sizes[minor] = sizeKib
}

func (s *sysfsSizes) read(minor string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	size, ok := s.sizes[minor]
	if !ok {
		return 0, errors.New("no such device")
	}

	return size, nil
}

// An online resize grows the DRBD device with no frame carrying the new
// size. The published deviceSizeKib has to follow on the next resync,
// which reads the size from sysfs by the minor the device frame named;
// until then it stays at what the frame said, and a later frame
// without a minor keeps the one an earlier frame named. A minor sysfs
// cannot read keeps the last size.
func TestObserverPublishesTheDeviceSizeAfterAResize(t *testing.T) {
	cli := startStatusEnvtest(t)
	name := createStatusReplica(t, cli)

	sysfs := &sysfsSizes{sizes: map[string]int64{sizeTestMinor: sizeTestOld}}

	o := &ObserverRunnable{Client: cli, Exec: statusTestExec(), NodeName: statusTestNode, readDeviceSize: sysfs.read}
	ctx := t.Context()

	o.handleObservation(ctx, drbd.NewAdm(o.Exec), deviceWithSize(sizeTestMinor, sizeTestOld))
	o.resyncOnce(ctx)

	if got := getStatusReplica(t, cli, name).Volumes[0].DeviceSizeKib; got != sizeTestOld {
		t.Fatalf("published deviceSizeKib %d before the resize, want %d", got, sizeTestOld)
	}

	// A later frame without minor or size must not lose the minor.
	o.handleObservation(ctx, drbd.NewAdm(o.Exec), deviceUpToDate())

	sysfs.set(sizeTestMinor, sizeTestGrown)
	o.resyncOnce(ctx)

	if got := getStatusReplica(t, cli, name).Volumes[0].DeviceSizeKib; got != sizeTestGrown {
		t.Fatalf("published deviceSizeKib %d after the resize and a resync, want the grown %d", got, sizeTestGrown)
	}

	// A device sysfs no longer lists keeps the last size it had.
	sysfs.mu.Lock()
	delete(sysfs.sizes, sizeTestMinor)
	sysfs.mu.Unlock()

	o.resyncOnce(ctx)

	if got := getStatusReplica(t, cli, name).Volumes[0].DeviceSizeKib; got != sizeTestGrown {
		t.Fatalf("published deviceSizeKib %d once sysfs cannot read the minor, want the last %d", got, sizeTestGrown)
	}
}

// An online-added device can be missing from events2 while the existing
// device and the resource remain visible. Rediscover only the missing state.
func TestObserverResyncFillsMissingDiskState(t *testing.T) {
	cli := startStatusEnvtest(t)
	name := createStatusReplica(t, cli)
	ctx := t.Context()

	var replica blockstoriov1alpha1.Resource
	if err := cli.Get(ctx, client.ObjectKey{Name: name}, &replica); err != nil {
		t.Fatalf("read replica: %v", err)
	}

	replica.Annotations = map[string]string{blockstoriov1alpha1.ResourceAnnotationVolumeNumbers: "0,1"}
	if err := cli.Update(ctx, &replica); err != nil {
		t.Fatalf("declare two applied volumes: %v", err)
	}

	exec := statusTestExec()
	exec.ExpectSequence("drbdsetup status "+statusTestRD+" --json",
		storage.FakeResponse{Stdout: []byte(`[{"name":"` + statusTestRD + `","devices":[{"volume":0,"disk-state":"Inconsistent"},{"volume":1,"disk-state":"Inconsistent"}]}]`)},
		storage.FakeResponse{Stdout: []byte(`[{"name":"` + statusTestRD + `","devices":[{"volume":0,"disk-state":"Inconsistent"},{"volume":1,"disk-state":"UpToDate"}]}]`)},
	)
	observer := &ObserverRunnable{Client: cli, Exec: exec, NodeName: statusTestNode}
	observer.handleObservation(ctx, drbd.NewAdm(exec), deviceUpToDate())
	observer.resyncOnce(ctx)
	observer.resyncOnce(ctx)

	got := getStatusReplica(t, cli, name)
	for _, number := range []int32{0, 1} {
		var state string

		for _, volume := range got.Volumes {
			if volume.VolumeNumber == number {
				state = volume.DiskState
			}
		}

		if state != "UpToDate" {
			t.Errorf("volume %d disk state = %q, want UpToDate", number, state)
		}
	}
}
