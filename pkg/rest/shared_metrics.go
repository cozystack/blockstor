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

package rest

import (
	"context"
	"slices"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
)

const (
	// sharedMetricsTimeout bounds the store read of one scrape.
	sharedMetricsTimeout = 5 * time.Second

	labelSpace = "space"
	labelState = "state"
	labelNode  = "node"
)

// sharedSpaceCollector reads the shared spaces on every scrape
// (docs/shared-lun.md 9.6).
type sharedSpaceCollector struct {
	st           store.SharedStore
	reservations *prometheus.Desc
	fenced       *prometheus.Desc
	unwatched    *prometheus.Desc
	checkFailing *prometheus.Desc
	settling     *prometheus.Desc
	teardown     *prometheus.Desc
}

func newSharedSpaceCollector(st store.SharedStore) *sharedSpaceCollector {
	return &sharedSpaceCollector{
		st: st,
		reservations: prometheus.NewDesc(
			"blockstor_shared_space_reservations",
			"The level of persistent reservations a shared space runs at: 1 for its current state, 0 for the others.",
			[]string{labelSpace, labelState}, nil,
		),
		fenced: prometheus.NewDesc(
			"blockstor_shared_space_node_fenced",
			"1 when the node is fenced on the shared space (its reservation key preempted), 0 otherwise.",
			[]string{labelSpace, labelNode}, nil,
		),
		unwatched: prometheus.NewDesc(
			"blockstor_shared_space_node_conflicts_unwatched",
			"1 when the node's satellite cannot read the kernel log for reservation conflicts, "+
				"so a lost registration is found only by the periodic check; 0 otherwise.",
			[]string{labelSpace, labelNode}, nil,
		),
		checkFailing: prometheus.NewDesc(
			"blockstor_shared_space_node_check_failing",
			"1 when the node's registration checks have reached no decision for several passes in a row "+
				"(its registration is kept), 2 once the streak is long enough that no new volume is placed "+
				"on it; 0 otherwise.",
			[]string{labelSpace, labelNode}, nil,
		),
		settling: prometheus.NewDesc(
			"blockstor_shared_space_node_fence_settling",
			"1 while the node's keys are preempted and the coordinator waits before it records the fence "+
				"and the node's volumes are released (the target may still complete writes it accepted); 0 otherwise.",
			[]string{labelSpace, labelNode}, nil,
		),
		teardown: prometheus.NewDesc(
			"blockstor_shared_space_teardown_waiting",
			"1 while the shared space is removed (its last pool gone) and the member has not reported its "+
				"keys, metadata copies and state of the space removed; 0 once it has.",
			[]string{labelSpace, labelNode}, nil,
		),
	}
}

// Describe implements prometheus.Collector.
func (c *sharedSpaceCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.reservations

	ch <- c.fenced

	ch <- c.unwatched

	ch <- c.checkFailing

	ch <- c.settling

	ch <- c.teardown
}

// Collect implements prometheus.Collector.
func (c *sharedSpaceCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), sharedMetricsTimeout)
	defer cancel()

	spaces, err := c.st.SharedSpaces().List(ctx)
	if err != nil {
		return
	}

	// Enabling is listed so an alert can catch a space that stays in it:
	// there, taints are trusted as given (9.2).
	states := []crdv1alpha1.SharedSpaceReservationsState{
		crdv1alpha1.SharedSpaceReservationsEnabling,
		crdv1alpha1.SharedSpaceReservationsEnabled,
		crdv1alpha1.SharedSpaceReservationsUnsupported,
		crdv1alpha1.SharedSpaceReservationsStateDisabled,
	}

	for i := range spaces {
		r := &spaces[i].Status.Reservations

		for _, state := range states {
			ch <- prometheus.MustNewConstMetric(c.reservations, prometheus.GaugeValue,
				boolGauge(r.State == state), spaces[i].Name, string(state))
		}

		for j := range r.Nodes {
			entry := &r.Nodes[j]

			ch <- prometheus.MustNewConstMetric(c.fenced, prometheus.GaugeValue,
				boolGauge(entry.State == crdv1alpha1.SharedSpaceNodeFenced), spaces[i].Name, entry.Node)

			ch <- prometheus.MustNewConstMetric(c.unwatched, prometheus.GaugeValue,
				boolGauge(entry.ConflictsUnwatched != ""), spaces[i].Name, entry.Node)

			ch <- prometheus.MustNewConstMetric(c.checkFailing, prometheus.GaugeValue,
				boolGauge(entry.CheckFailing != "")+boolGauge(entry.CheckStuck), spaces[i].Name, entry.Node)

			ch <- prometheus.MustNewConstMetric(c.settling, prometheus.GaugeValue,
				boolGauge(entry.Settling), spaces[i].Name, entry.Node)
		}

		c.collectTeardown(ch, &spaces[i])
	}
}

// collectTeardown reports, for a space whose teardown started (D61),
// which members have not reported their part done.
func (c *sharedSpaceCollector) collectTeardown(ch chan<- prometheus.Metric, space *crdv1alpha1.SharedSpace) {
	if space.Status.Teardown.Since == nil {
		return
	}

	for _, m := range space.Spec.Members {
		done := slices.ContainsFunc(space.Status.Teardown.Nodes, func(n crdv1alpha1.SharedSpaceTeardownNode) bool {
			return naming.Same(n.Node, m.Node) && n.Done
		})

		ch <- prometheus.MustNewConstMetric(c.teardown, prometheus.GaugeValue, boolGauge(!done), space.Name, m.Node)
	}
}

func boolGauge(v bool) float64 {
	if v {
		return 1
	}

	return 0
}

// metricsGatherer is the default registry plus, when the store serves
// shared spaces, this server's collector of them. The collector lives in a
// registry of its own, so several servers in one process do not collide.
func (s *Server) metricsGatherer() prometheus.Gatherer {
	shared, ok := s.Store.(store.SharedStore)
	if !ok {
		return prometheus.DefaultGatherer
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(newSharedSpaceCollector(shared))

	return prometheus.Gatherers{prometheus.DefaultGatherer, reg}
}
