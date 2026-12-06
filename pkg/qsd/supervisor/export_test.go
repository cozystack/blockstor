// SPDX-License-Identifier: Apache-2.0

package supervisor

// SetActorEnded sets the hook that runs between the end of a volume's
// actor and the removal of the volume; call it before the volume's
// actor ends.
func SetActorEnded(s *Supervisor, f func()) { s.actorEnded = f }
