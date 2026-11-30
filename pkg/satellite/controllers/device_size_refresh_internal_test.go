// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"testing"
)

// TestSysfsDrbdSizeKibRefusesAMinorThatIsNotANumber: the minor comes
// from a frame and becomes part of a path, so anything but a number is
// refused before a file is opened.
func TestSysfsDrbdSizeKibRefusesAMinorThatIsNotANumber(t *testing.T) {
	if _, err := sysfsDrbdSizeKib("../sda"); err == nil {
		t.Fatal("a minor with a path in it was read")
	}
}
