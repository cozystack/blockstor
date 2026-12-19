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

package manifests

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"sigs.k8s.io/yaml"

	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
)

type volumeMount struct {
	Name      string `json:"name"`
	MountPath string `json:"mountPath"`
}

type hostPathVolume struct {
	Name     string `json:"name"`
	HostPath *struct {
		Path string `json:"path"`
	} `json:"hostPath,omitempty"`
}

type daemonSet struct {
	Kind string `json:"kind"`
	Spec struct {
		Template struct {
			Spec struct {
				Containers []struct {
					Name         string        `json:"name"`
					VolumeMounts []volumeMount `json:"volumeMounts"`
				} `json:"containers"`
				Volumes []hostPathVolume `json:"volumes"`
			} `json:"spec"`
		} `json:"template"`
	} `json:"spec"`
}

// docs/shared-lun.md D30: the coordinator's copies of a shared VG's
// metadata live under coordinator.DefaultBackupDir on the node. Without a
// hostPath there they sit in the container's writable layer and are lost
// on every satellite restart, which is when D30 needs them.
func TestSatelliteMountsTheSharedBackupDirFromTheHost(t *testing.T) {
	t.Parallel()

	full := filepath.Join(repoRoot(t), "stand", "blockstor-satellite-daemonset.yaml")

	raw, err := os.ReadFile(full)
	if err != nil {
		t.Fatal(err)
	}

	for _, doc := range bytes.Split(raw, []byte("\n---")) {
		var ds daemonSet

		err = yaml.Unmarshal(bytes.TrimSpace(doc), &ds)
		if err != nil || ds.Kind != "DaemonSet" {
			continue
		}

		hostPaths := map[string]string{}
		for _, vol := range ds.Spec.Template.Spec.Volumes {
			if vol.HostPath != nil {
				hostPaths[vol.Name] = vol.HostPath.Path
			}
		}

		for _, c := range ds.Spec.Template.Spec.Containers {
			if c.Name != "satellite" {
				continue
			}

			for _, m := range c.VolumeMounts {
				if m.MountPath == coordinator.DefaultBackupDir && hostPaths[m.Name] == coordinator.DefaultBackupDir {
					return
				}
			}

			t.Fatalf("the satellite container does not mount %s from the host", coordinator.DefaultBackupDir)
		}
	}

	t.Fatalf("no satellite container in a DaemonSet of %s", full)
}
