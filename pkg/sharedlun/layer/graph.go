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

package layer

import (
	"slices"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/store"
)

// Graph is what references each layer, computed from the objects on every
// pass and never stored (S14).
type Graph struct {
	direct  map[string]*crdv1alpha1.SharedLayerDependants
	holders map[string][]string
	// live are the layer names of every volume's top and next top: a
	// layer object left by a take that stopped before the volume's write
	// names an LV that is still a top.
	live map[string]bool
}

// Build computes the references of every layer named by vols, layers and
// snaps.
func Build(vols []crdv1alpha1.SharedVolume, layers []crdv1alpha1.SharedLayer, snaps []store.SnapshotLayerRef) *Graph {
	graph := &Graph{
		direct: map[string]*crdv1alpha1.SharedLayerDependants{}, holders: map[string][]string{}, live: map[string]bool{},
	}

	for i := range vols {
		vol := &vols[i]
		if vol.Spec.Top != nil {
			graph.live[ObjectName(vol.Spec.SharedSpaceID, vol.Spec.Top.ID)] = true
		}

		if vol.Spec.NextTop != nil {
			graph.live[ObjectName(vol.Spec.SharedSpaceID, vol.Spec.NextTop.ID)] = true
		}

		for j, entry := range vol.Spec.Chain {
			graph.hold(entry.Layer, vol.Name)

			if j == len(vol.Spec.Chain)-1 {
				graph.deps(entry.Layer).Volumes++
			}
		}
	}

	for i := range layers {
		layer := &layers[i]
		if layer.Spec.Backing != "" {
			graph.deps(layer.Spec.Backing).Layers++
		}

		for _, rel := range layer.Spec.Releasing {
			graph.hold(layer.Name, rel.Volume)
		}
	}

	for _, ref := range snaps {
		graph.deps(ref.Layer).Snapshots++
	}

	return graph
}

// Dependants are the layer's direct dependants: the layers it backs, the
// volumes whose top it directly backs, the snapshots that name it.
func (g *Graph) Dependants(name string) crdv1alpha1.SharedLayerDependants {
	if deps, ok := g.direct[name]; ok {
		return *deps
	}

	return crdv1alpha1.SharedLayerDependants{}
}

// Holders are the volumes whose chain lists the layer, at any depth, and
// the volumes in its releasing.
func (g *Graph) Holders(name string) []string {
	return slices.Sorted(slices.Values(g.holders[name]))
}

// Hidden reports whether no snapshot names the layer.
func (g *Graph) Hidden(name string) bool {
	return g.Dependants(name).Snapshots == 0
}

// Referenced reports whether anything depends on or holds the layer, or
// whether its id is a volume's top or next top: a layer that is
// referenced is never removed (rule 2).
func (g *Graph) Referenced(name string) bool {
	deps := g.Dependants(name)

	return deps.Volumes > 0 || deps.Layers > 0 || deps.Snapshots > 0 || len(g.holders[name]) > 0 || g.live[name]
}

func (g *Graph) deps(name string) *crdv1alpha1.SharedLayerDependants {
	deps, ok := g.direct[name]
	if !ok {
		deps = &crdv1alpha1.SharedLayerDependants{}
		g.direct[name] = deps
	}

	return deps
}

func (g *Graph) hold(name, volume string) {
	if !slices.Contains(g.holders[name], volume) {
		g.holders[name] = append(g.holders[name], volume)
	}
}
