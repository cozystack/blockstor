// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

// Q7: the number of volumes an older qsd pod does not hand over is a
// metric of the node, to alert on.
func TestTheStuckHandoversAreAMetric(t *testing.T) {
	qsdHandover([]supervisor.StuckHandover{{Name: "bsq-a"}, {Name: "bsq-b"}})

	if got := stuckGauge(t); got != 2 {
		t.Fatalf("metric %v, want 2", got)
	}

	qsdHandover(nil)

	if got := stuckGauge(t); got != 0 {
		t.Fatalf("metric %v, want 0", got)
	}
}

// stuckGauge reads blockstor_qsd_handover_stuck_volumes as the metrics
// endpoint serves it.
func stuckGauge(t *testing.T) float64 {
	t.Helper()

	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}

	for _, family := range families {
		if family.GetName() == "blockstor_qsd_handover_stuck_volumes" && len(family.GetMetric()) == 1 {
			return family.GetMetric()[0].GetGauge().GetValue()
		}
	}

	t.Fatal("the metric is not served")

	return 0
}
