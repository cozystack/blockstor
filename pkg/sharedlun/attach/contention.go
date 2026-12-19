// SPDX-License-Identifier: Apache-2.0

package attach

import (
	"fmt"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/cozystack/blockstor/api/v1alpha1"
)

const (
	// ContentionWindow is the period over which the moves of a qcow2
	// image are counted (docs/shared-lun-qcow2.md 9.5).
	ContentionWindow = time.Minute
	// ContentionMoves is how many moves within ContentionWindow make a
	// volume Contended. A live migration moves the image once; a few
	// more within a minute mean two consumers take it from each other.
	ContentionMoves = 4
)

// Moves remembers when the image of each qcow2 volume changed hands,
// for the Contended condition. It lives in the controller's memory: a
// restart forgets the moves, which clears the condition until the
// image moves again. The zero value is ready; it is safe for concurrent
// use.
type Moves struct {
	mu   sync.Mutex
	seen map[string][]time.Time
}

// Record notes a move of volume's image at now.
func (m *Moves) Record(volume string, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.seen == nil {
		m.seen = map[string][]time.Time{}
	}

	m.seen[volume] = append(m.recent(volume, now), now)
}

// Count is how many moves of volume's image fall within the window
// ending at now.
func (m *Moves) Count(volume string, now time.Time) int {
	m.mu.Lock()
	defer m.mu.Unlock()

	kept := m.recent(volume, now)
	if len(kept) == 0 {
		delete(m.seen, volume)
	} else {
		m.seen[volume] = kept
	}

	return len(kept)
}

// Forget drops what is known of volume, once it is gone.
func (m *Moves) Forget(volume string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.seen, volume)
}

// recent is the moves of volume within the window ending at now; the
// caller holds mu.
func (m *Moves) recent(volume string, now time.Time) []time.Time {
	all := m.seen[volume]

	i := 0
	for i < len(all) && !all[i].After(now.Add(-ContentionWindow)) {
		i++
	}

	return all[i:]
}

// Contended is the Contended condition of a volume whose image moved
// moves times within ContentionWindow.
func Contended(moves int) metav1.Condition {
	cond := metav1.Condition{
		Type: v1alpha1.SharedVolumeConditionContended, Status: metav1.ConditionFalse, Reason: "Settled",
		Message: fmt.Sprintf("the image moved %d times in the last %s", moves, ContentionWindow),
	}

	if moves >= ContentionMoves {
		cond.Status, cond.Reason = metav1.ConditionTrue, "ImageMoves"
		cond.Message = fmt.Sprintf("the image moved %d times in the last %s: two consumers take it from each "+
			"other, and each move stalls the one that loses it", moves, ContentionWindow)
	}

	return cond
}
