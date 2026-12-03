// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"context"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// Conditions of a SHARED_LVM_QCOW2 pool on the signals the takeover of a
// qcow2 volume rests on (docs/shared-lun-qcow2.md 9.2): whether the
// node's qsd pod sees QEMU's image locks, and whether it counts flushes.
const (
	StoragePoolConditionQEMULocks     = "QEMULocks"
	StoragePoolConditionFlushCounting = "FlushCounting"
)

// Metrics of the same signals, per node, in controller-runtime's
// registry, which the satellite's metrics endpoint serves.
//
//nolint:gochecknoglobals // Prometheus collectors are package-scoped by convention (pkg/rest/metrics.go).
var (
	qsdLocksVisible = promauto.With(metrics.Registry).NewGauge(prometheus.GaugeOpts{
		Name: "blockstor_qsd_qemu_locks_visible",
		Help: "1 when the node's qsd pod sees QEMU's image locks on the devices of qcow2 volumes (hostPID, CAP_SYS_PTRACE).",
	})
	qsdHoldersUnknown = promauto.With(metrics.Registry).NewGauge(prometheus.GaugeOpts{
		Name: "blockstor_qsd_holder_unknown_volumes",
		Help: "Volumes of the node whose holder state cannot be read.",
	})
	qsdLockReadErrors = promauto.With(metrics.Registry).NewGauge(prometheus.GaugeOpts{
		Name: "blockstor_qsd_lock_read_errors",
		Help: "Walks and reads of the holders' locks that failed since the qsd pod started.",
	})
	qsdFlushesCounted = promauto.With(metrics.Registry).NewGauge(prometheus.GaugeOpts{
		Name: "blockstor_qsd_flushes_counted",
		Help: "1 when the node's qsd pod counts flushes on standby devices (debugfs).",
	})
)

// qsdSignals reads the qsd pod's visibility into the pool's conditions
// and the metrics. A pod that does not answer leaves both conditions
// Unknown.
func (r *StoragePoolReconciler) qsdSignals(ctx context.Context) []metav1.Condition {
	locks := metav1.Condition{Type: StoragePoolConditionQEMULocks, Status: metav1.ConditionUnknown}
	flushes := metav1.Condition{Type: StoragePoolConditionFlushCounting, Status: metav1.ConditionUnknown}

	pod := r.Config.QSDVisibility
	if pod == nil {
		if c := qsdClient(&r.Config); c != nil {
			pod = c
		}
	}

	if pod == nil {
		locks.Reason, locks.Message = "NoQSD", "this node runs no qsd pod"
		flushes.Reason, flushes.Message = locks.Reason, locks.Message

		return []metav1.Condition{locks, flushes}
	}

	seen, err := pod.Visibility(ctx)
	if err != nil {
		locks.Reason, locks.Message = "QSDUnreachable", err.Error()
		flushes.Reason, flushes.Message = locks.Reason, locks.Message

		return []metav1.Condition{locks, flushes}
	}

	qsdHoldersUnknown.Set(float64(seen.Locks.Unknown))
	qsdLockReadErrors.Set(float64(seen.Locks.Unreadable))
	qsdLocksVisible.Set(boolGauge(seen.Locks.Visible))
	qsdFlushesCounted.Set(boolGauge(seen.Flushes.Counted))

	switch {
	case !seen.Locks.Visible:
		locks.Status, locks.Reason = metav1.ConditionFalse, "NotVisible"
		locks.Message = "the qsd pod does not see QEMU's image locks (hostPID or CAP_SYS_PTRACE missing): " +
			"the takeover of qcow2 volumes falls back to waiting requests, without QN8's protection from probes: " +
			seen.Locks.Reason
	case seen.Locks.Unknown > 0:
		locks.Status, locks.Reason = metav1.ConditionFalse, "Unreadable"
		locks.Message = fmt.Sprintf("the holders of %d volumes cannot be read", seen.Locks.Unknown)
	default:
		locks.Status, locks.Reason, locks.Message = metav1.ConditionTrue, "Visible", "the qsd pod sees QEMU's image locks"
	}

	if seen.Flushes.Counted {
		flushes.Status, flushes.Reason, flushes.Message = metav1.ConditionTrue, "Counted", "flushes on standby devices are counted"
	} else {
		flushes.Status, flushes.Reason = metav1.ConditionFalse, "NoDebugfs"
		flushes.Message = "a flush alone on an armed device is not seen (debugfs): " + seen.Flushes.Reason
	}

	return []metav1.Condition{locks, flushes}
}

func boolGauge(b bool) float64 {
	if b {
		return 1
	}

	return 0
}
