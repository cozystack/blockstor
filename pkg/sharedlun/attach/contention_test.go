// SPDX-License-Identifier: Apache-2.0

package attach_test

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
)

// docs/shared-lun-qcow2.md 9.5: the moves of an image are counted over
// a sliding minute; a few of them make the volume Contended, and the
// condition clears once they fall out of the window.
func TestMovesCountOverTheWindow(t *testing.T) {
	t.Parallel()

	var moves attach.Moves

	start := time.Unix(1_000_000, 0)

	for i := range attach.ContentionMoves {
		moves.Record("v", start.Add(time.Duration(i)*time.Second))
	}

	moves.Record("other", start)

	now := start.Add(attach.ContentionMoves * time.Second)
	if got := moves.Count("v", now); got != attach.ContentionMoves {
		t.Fatalf("count %d", got)
	}

	if cond := attach.Contended(moves.Count("v", now)); cond.Status != metav1.ConditionTrue || cond.Reason != "ImageMoves" {
		t.Fatalf("condition %+v", cond)
	}

	// The first move leaves the window: one fewer than the threshold.
	later := start.Add(attach.ContentionWindow)
	if got := moves.Count("v", later); got != attach.ContentionMoves-1 {
		t.Fatalf("count after the first left the window %d", got)
	}

	if cond := attach.Contended(moves.Count("v", later)); cond.Status != metav1.ConditionFalse {
		t.Fatalf("condition %+v", cond)
	}

	if got := moves.Count("v", start.Add(2*attach.ContentionWindow)); got != 0 {
		t.Fatalf("count after the window %d", got)
	}

	moves.Forget("other")

	if got := moves.Count("other", start); got != 0 {
		t.Fatalf("forgotten volume counts %d", got)
	}
}

// One move, a live migration, does not make a volume Contended.
func TestOneMoveIsNotContention(t *testing.T) {
	t.Parallel()

	if cond := attach.Contended(1); cond.Status != metav1.ConditionFalse {
		t.Fatalf("condition %+v", cond)
	}

	if cond := attach.Contended(attach.ContentionMoves - 1); cond.Status != metav1.ConditionFalse {
		t.Fatalf("condition %+v", cond)
	}
}
