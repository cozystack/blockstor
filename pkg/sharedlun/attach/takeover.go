// SPDX-License-Identifier: Apache-2.0

package attach

import (
	"github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
)

// The takeover of a two-node qcow2 volume follows QEMU's image lock
// (docs/shared-lun-qcow2.md 9.2, QN8). The arming rule only decides
// whether a standby device queues requests; whether queued requests ask
// for the image is decided by who holds the write lock:
//
//   - a member asks for the image while requests wait on its device and
//     its holder has the write lock: the target after the switchover;
//   - the writer gives the image up when it is asked, or when its own
//     holder dropped the write lock while the other member is attached:
//     the source after its inactivation, a quarter of a second before
//     the switchover (X9, F5);
//   - a writer that gave the image up takes it back only when its own
//     holder has the write lock again (a cancelled migration);
//   - once the writer reports the image closed, requests that wait on
//     the other member ask for it whatever the holders say: the
//     switchover window ends there, and nothing is taken from anybody.
//
// Where the locks say nothing the requests alone decide, as before: no
// holder on the writer's device, a writer's holder without any lock
// (locking=off), or no state at all from a pod that does not read the
// locks. A state that could not be read (Unknown) or was not read yet
// (Pending) is not "no locks": it never lets a waiting request take the
// image and never keeps a wait from being bounded.

// lockless reports whether the locks of a holder state tell nothing.
// Unknown and Pending are not lockless: they are states not read.
func lockless(holder v1alpha1.ResourceSharedHolder) bool {
	return holder == "" || holder == v1alpha1.ResourceSharedHolderNone || holder == v1alpha1.ResourceSharedHolderNoLocks
}

// otherMember returns the member of node's two-node qcow2 volume that is
// not node.
func otherMember(vol *v1alpha1.SharedVolume, node string) (string, bool) {
	cur := &vol.Spec.Attach

	if vol.Spec.Format != v1alpha1.SharedVolumeFormatQcow2 || len(cur.Nodes) != 2 || !InNodes(cur, node) {
		return "", false
	}

	for _, other := range cur.Nodes {
		if !naming.Same(other, node) {
			return other, true
		}
	}

	return "", false
}

// TakeoverAsked reports whether the other member of node's two-node
// qcow2 volume asks node, the writer, for the image: it reports at the
// current epoch requests waiting on its standby device, and its holder
// has the write lock, or the writer's holder state, writerHolder, says
// the locks tell nothing. A member that reports no holder state (an
// older satellite) asks on its waiting requests alone. Nobody asks a
// writer whose own holder has the write lock: two QEMUs never hold it
// at once in a migration, and between two consumers that both write the
// image would change hands on every request.
func TakeoverAsked(vol *v1alpha1.SharedVolume, node string, writerHolder v1alpha1.ResourceSharedHolder,
	reports Reports,
) bool {
	other, ok := otherMember(vol, node)
	if !ok || writerHolder == v1alpha1.ResourceSharedHolderWriteLocked {
		return false
	}

	rep, _ := reports.Lookup(other)
	if rep.Shared == nil || rep.Shared.ObservedEpoch != vol.Spec.Attach.Epoch || !rep.Shared.Waiting ||
		rep.Shared.State != v1alpha1.ResourceSharedStateActive {
		return false
	}

	writer, _ := reports.Lookup(node)

	return rep.Shared.Holder == "" || rep.Shared.Holder == v1alpha1.ResourceSharedHolderWriteLocked ||
		lockless(writerHolder) || closedAt(writer.Shared, vol.Spec.Attach.Epoch)
}

// closedAt reports whether a member's report says that it gave the image
// up at epoch: Active there with the image closed. Requests that wait
// on the other member then take nothing from anybody, so they ask for
// the image whatever the holders say. Without that, a target whose
// requests wait before its QEMU takes the write lock hangs with the
// source that gave the image up at its inactivation: neither asks, and
// nothing bounds the switchover window (inc1).
func closedAt(rep *v1alpha1.ResourceSharedStatus, epoch int64) bool {
	return rep != nil && rep.ObservedEpoch == epoch && rep.State == v1alpha1.ResourceSharedStateActive &&
		rep.ImageOpenEpoch == nil
}

// GivesUp reports whether node, the writer of a qcow2 volume whose own
// holder state is holder, gives the image up: the other member asks for
// it, or node's holder dropped the write lock while the other member is
// attached. The second is the migration source after its inactivation:
// it has flushed and will not write again, so the image moves before
// the switchover instead of after it.
func GivesUp(vol *v1alpha1.SharedVolume, node string, holder v1alpha1.ResourceSharedHolder, reports Reports) bool {
	if _, ok := otherMember(vol, node); !ok {
		return false
	}

	return holder == v1alpha1.ResourceSharedHolderWriteReleased || TakeoverAsked(vol, node, holder, reports)
}

// DrainsWait reports whether requests that wait on a standby device
// whose holder state is holder, while the writer's is writerHolder, ask
// for nothing and are failed once they waited too long: nothing here
// has the write lock, the writer's locks are read, and the writer is
// not inside a switchover, where its holder has dropped the write lock
// and the target's is about to come. Such a request is a probe, or a
// second consumer that will not get the image while the guest runs;
// left waiting it hangs whatever issued it, for as long as a pre-copy
// migration lasts.
func DrainsWait(holder, writerHolder v1alpha1.ResourceSharedHolder) bool {
	return holder != "" && holder != v1alpha1.ResourceSharedHolderWriteLocked && !lockless(writerHolder) &&
		writerHolder != v1alpha1.ResourceSharedHolderWriteReleased
}

// Retakes reports whether node, a writer that gave the image up at the
// current epoch and stands by, takes it back. It does when the other
// member is gone, or when nothing makes it give the image up and its
// own holder may write: the holder has the write lock again (the source
// of a cancelled migration), the locks are not read, or requests wait
// on a holder whose locks are not seen or not read. Nothing is taken
// from anybody by that: the other member does not ask. A writer whose
// holder closed the device keeps the image released: whoever opens it next takes it,
// here by taking the write lock, on the other member by asking.
func Retakes(vol *v1alpha1.SharedVolume, node string, holder v1alpha1.ResourceSharedHolder, waiting bool,
	reports Reports,
) bool {
	if _, ok := otherMember(vol, node); !ok {
		return true
	}

	if GivesUp(vol, node, holder, reports) {
		return false
	}

	switch holder {
	case "", v1alpha1.ResourceSharedHolderWriteLocked:
		return true
	case v1alpha1.ResourceSharedHolderNoLocks, v1alpha1.ResourceSharedHolderNone,
		v1alpha1.ResourceSharedHolderUnknown, v1alpha1.ResourceSharedHolderPending:
		// Requests are listed as waiting only while something holds the
		// device (R2): with no holder seen, the pod cannot see the
		// holders' locks (no host PID namespace), and the waiting
		// requests decide as before.
		return waiting
	case v1alpha1.ResourceSharedHolderWriteReleased, v1alpha1.ResourceSharedHolderUnlocked:
	}

	return false
}
