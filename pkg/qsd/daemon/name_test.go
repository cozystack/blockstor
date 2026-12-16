// SPDX-License-Identifier: Apache-2.0

package daemon_test

import (
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
)

func TestVDUSEName(t *testing.T) {
	long := strings.Repeat("pvc-0123456789abcdef", 10)

	cases := []struct {
		volume string
		check  func(string) bool
	}{
		{"pvc-1234", func(n string) bool { return n == "bsq-pvc-1234" }},
		{"a.b", func(n string) bool { return n == "bsq-a.b" }},
		{"Upper_Case", func(n string) bool { return strings.HasPrefix(n, "bsq-upper-case-") }},
		{long, func(n string) bool { return len(n) == daemon.MaxNameLen && strings.HasPrefix(n, "bsq-pvc-0123") }},
		{"../etc", func(n string) bool { return !strings.Contains(n, "/") && !strings.Contains(n, "..") }},
		{"", func(n string) bool { return strings.HasPrefix(n, "bsq--") || len(n) > len("bsq-") }},
	}

	for _, tc := range cases {
		got := daemon.VDUSEName(daemon.DefaultPrefix, tc.volume)
		if !tc.check(got) || len(got) > daemon.MaxNameLen {
			t.Errorf("VDUSEName(%q) = %q", tc.volume, got)
		}

		if again := daemon.VDUSEName(daemon.DefaultPrefix, tc.volume); again != got {
			t.Errorf("VDUSEName(%q) not stable: %q then %q", tc.volume, got, again)
		}
	}

	// Two volumes that clean up to the same text keep different names.
	if daemon.VDUSEName("p-", "a_b") == daemon.VDUSEName("p-", "a-b") ||
		daemon.VDUSEName("p-", "A-b") == daemon.VDUSEName("p-", "a-b") {
		t.Error("collision between names that differ before cleaning")
	}

	if daemon.VDUSEName("p-", long+"x") == daemon.VDUSEName("p-", long+"y") {
		t.Error("collision between long names with the same head")
	}
}
