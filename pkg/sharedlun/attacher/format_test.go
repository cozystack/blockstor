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

package attacher_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
)

const device = "/dev/" + vgName + "/" + lvName

var errNothingFound = errors.New("exit status 2")

// exitError is what storage.Exec returns for a non-zero exit.
type exitError struct{ code int }

func (e exitError) Error() string { return errNothingFound.Error() }
func (e exitError) ExitCode() int { return e.code }

// shell answers blkid with the probe it is given and records what ran,
// and what the API showed about the replica's device when mkfs ran.
type shell struct {
	mu    sync.Mutex
	blkid func() ([]byte, error)
	ran   []string
	onRun func(cmd string)
}

func (s *shell) Run(_ context.Context, name string, args ...string) ([]byte, error) {
	cmd := strings.Join(append([]string{name}, args...), " ")

	s.mu.Lock()
	s.ran = append(s.ran, cmd)
	s.mu.Unlock()

	if s.onRun != nil {
		s.onRun(cmd)
	}

	if name == "blkid" {
		return s.blkid()
	}

	return nil, nil
}

func (s *shell) mkfs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	var out []string

	for _, cmd := range s.ran {
		if strings.HasPrefix(cmd, "mkfs.") {
			out = append(out, cmd)
		}
	}

	return out
}

func empty() ([]byte, error)     { return nil, exitError{code: 2} }
func formatted() ([]byte, error) { return []byte("DEVNAME=" + device + "\nTYPE=ext4\n"), nil }
func unreadable() ([]byte, error) {
	return nil, exitError{code: 4}
}

// fsEnv is env with FileSystem/Type ext4 on the volume definition, as
// linstor-csi writes it, and a shell for blkid and mkfs.
func fsEnv(t *testing.T, cur crdv1alpha1.SharedVolumeAttach, probe func() ([]byte, error)) (*env, *shell) {
	t.Helper()

	e := newEnv(t, cur, nil)

	return e, withFileSystem(t, e, probe)
}

// withFileSystem puts FileSystem/Type ext4 on the volume definition and
// gives the attacher a shell that answers blkid with probe.
func withFileSystem(t *testing.T, e *env, probe func() ([]byte, error)) *shell {
	t.Helper()

	var rd crdv1alpha1.ResourceDefinition

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: rdName}, &rd)
	if err != nil {
		t.Fatal(err)
	}

	rd.Spec.VolumeDefinitions[0].Props = map[string]string{
		"FileSystem/Type": "ext4", "FileSystem/MkfsParams": "-E nodiscard",
	}

	err = e.cli.Update(t.Context(), &rd)
	if err != nil {
		t.Fatal(err)
	}

	sh := &shell{blkid: probe}
	e.att.Exec = sh

	return sh
}

func formattedCondition(res *crdv1alpha1.Resource) bool {
	return apimeta.IsStatusConditionTrue(res.Status.Conditions, crdv1alpha1.ConditionFilesystemFormatted)
}

// The first activation of a filesystem volume formats it, before the
// device is reported: linstor-csi mounts what it is handed and has no
// format-and-mount fallback. The replica is then marked formatted.
func TestSyncFormatsTheFirstActivation(t *testing.T) {
	t.Parallel()

	e, sh := fsEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{self}}, empty)

	var reportedAtMkfs bool

	sh.onRun = func(cmd string) {
		if strings.HasPrefix(cmd, "mkfs.") {
			reportedAtMkfs = len(e.replica(t, self).Status.Volumes) > 0
		}
	}

	_, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if got := sh.mkfs(); !slices.Equal(got, []string{"mkfs.ext4 -E nodiscard " + device}) {
		t.Fatalf("mkfs %v", got)
	}

	if reportedAtMkfs {
		t.Fatal("the device was reported before it was formatted")
	}

	res := e.replica(t, self)
	if !formattedCondition(res) || sharedOf(res).State != crdv1alpha1.ResourceSharedStateActive {
		t.Fatalf("conditions %+v report %+v", res.Status.Conditions, sharedOf(res))
	}

	// A later pass, and a later activation, never format again.
	_, err = e.sync(t)
	if err != nil || len(sh.mkfs()) != 1 {
		t.Fatalf("second pass: %v %v", sh.mkfs(), err)
	}
}

// Only one node formats. A second consumer, a node whose definition was
// already formatted on another node, a device that carries a filesystem,
// and a device the probe cannot read are never formatted.
func TestSyncNeverFormatsTwice(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		attach crdv1alpha1.SharedVolumeAttach
		probe  func() ([]byte, error)
		setup  func(t *testing.T, e *env)
		fails  bool
	}{
		"second consumer": {
			attach: crdv1alpha1.SharedVolumeAttach{Epoch: 4, Nodes: []string{other, self}},
			probe:  empty,
		},
		"formatted on another node": {
			attach: crdv1alpha1.SharedVolumeAttach{Epoch: 4, Nodes: []string{self}},
			probe:  empty,
			setup: func(t *testing.T, e *env) {
				t.Helper()

				res := e.replica(t, other)
				apimeta.SetStatusCondition(&res.Status.Conditions, metav1.Condition{
					Type: crdv1alpha1.ConditionFilesystemFormatted, Status: metav1.ConditionTrue, Reason: "MkfsSucceeded",
				})

				err := e.cli.Status().Update(t.Context(), res)
				if err != nil {
					t.Fatal(err)
				}
			},
		},
		"device carries a filesystem": {
			attach: crdv1alpha1.SharedVolumeAttach{Epoch: 4, Nodes: []string{self}},
			probe:  formatted,
		},
		"device cannot be probed": {
			attach: crdv1alpha1.SharedVolumeAttach{Epoch: 4, Nodes: []string{self}},
			probe:  unreadable,
			fails:  true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			e, sh := fsEnv(t, tc.attach, tc.probe)
			if tc.setup != nil {
				tc.setup(t, e)
			}

			_, err := e.sync(t)
			if (err != nil) != tc.fails {
				t.Fatalf("err %v, want failure %v", err, tc.fails)
			}

			if got := sh.mkfs(); len(got) != 0 {
				t.Fatalf("formatted: %v", got)
			}

			if tc.fails && len(e.replica(t, self).Status.Volumes) != 0 {
				t.Fatal("reported a device that may lack its filesystem")
			}
		})
	}
}
