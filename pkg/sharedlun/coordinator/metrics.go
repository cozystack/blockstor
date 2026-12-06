// SPDX-License-Identifier: Apache-2.0

package coordinator

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// extendFailures counts the failed extensions of each volume's LV
// (docs/shared-lun-qcow2.md 7.4), in controller-runtime's registry,
// which the satellite that coordinates the space serves.
//
//nolint:gochecknoglobals // Prometheus collectors are package-scoped by convention (pkg/rest/metrics.go).
var extendFailures = promauto.With(metrics.Registry).NewCounterVec(prometheus.CounterOpts{
	Name: "blockstor_shared_volume_extend_failures_total",
	Help: "Extensions of a shared volume's LV that failed on this node while it coordinated the space.",
}, []string{"volume"})
