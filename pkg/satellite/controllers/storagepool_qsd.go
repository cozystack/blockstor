// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"context"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
)

// Conditions of a SHARED_LVM_QCOW2 pool: whether the node's qsd pod can
// serve qcow2 volumes at all (QSD; a pool without it is Faulty,
// docs/shared-lun-qcow2.md 5.3), and the signals the takeover of a qcow2
// volume rests on (9.2): whether the pod sees QEMU's image locks, and
// whether it counts flushes.
const (
	StoragePoolConditionQSD           = blockstoriov1alpha1.StoragePoolConditionQSD
	StoragePoolConditionQEMULocks     = "QEMULocks"
	StoragePoolConditionFlushCounting = "FlushCounting"
)

// Reasons that the QSD condition shares with the takeover conditions.
const (
	reasonNoQSD          = "NoQSD"
	reasonQSDUnreachable = "QSDUnreachable"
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

// qsdSignals reads the qsd pod's health and visibility into the pool's
// conditions and the metrics. faulty is true when the node cannot serve
// qcow2 volumes: no pod configured, a pod that does not answer, or one
// that reports missing kernel modules or a daemon that does not run. A
// pod that does not answer leaves the takeover conditions Unknown.
func (r *StoragePoolReconciler) qsdSignals(ctx context.Context) ([]metav1.Condition, bool) {
	health := metav1.Condition{Type: StoragePoolConditionQSD, Status: metav1.ConditionUnknown}
	locks := metav1.Condition{Type: StoragePoolConditionQEMULocks, Status: metav1.ConditionUnknown}
	flushes := metav1.Condition{Type: StoragePoolConditionFlushCounting, Status: metav1.ConditionUnknown}

	pod := r.Config.QSDVisibility
	if pod == nil {
		if c := qsdClient(&r.Config); c != nil {
			pod = c
		}
	}

	if pod == nil {
		health.Status, health.Reason = metav1.ConditionFalse, reasonNoQSD
		health.Message = "the satellite was not given the qsd pod's state directory: qcow2 volumes are not served on this node"
		locks.Reason, locks.Message = reasonNoQSD, "this node runs no qsd pod"
		flushes.Reason, flushes.Message = locks.Reason, locks.Message

		return []metav1.Condition{health, locks, flushes}, true
	}

	health = qsdHealth(ctx, pod)
	faulty := health.Status != metav1.ConditionTrue

	seen, err := pod.Visibility(ctx)
	if err != nil {
		locks.Reason, locks.Message = reasonQSDUnreachable, err.Error()
		flushes.Reason, flushes.Message = locks.Reason, locks.Message

		return []metav1.Condition{health, locks, flushes}, faulty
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

	return []metav1.Condition{health, locks, flushes}, faulty
}

// qsdHealth is the QSD condition from the pod's GET /v1/health.
func qsdHealth(ctx context.Context, pod QSDVisibility) metav1.Condition {
	cond := metav1.Condition{Type: StoragePoolConditionQSD, Status: metav1.ConditionFalse}

	got, err := pod.Health(ctx)

	switch {
	case got.Error != "":
		cond.Reason, cond.Message = "Unhealthy", "the qsd pod cannot serve qcow2 volumes: "+got.Error
	case err != nil:
		cond.Reason, cond.Message = reasonQSDUnreachable, "the qsd pod does not answer: "+err.Error()
	default:
		cond.Status, cond.Reason = metav1.ConditionTrue, "Healthy"
		cond.Message = "the qsd pod serves qcow2 volumes"
	}

	return cond
}

func boolGauge(b bool) float64 {
	if b {
		return 1
	}

	return 0
}
