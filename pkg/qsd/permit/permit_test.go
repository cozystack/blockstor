// SPDX-License-Identifier: Apache-2.0

package permit_test

import (
	"errors"
	"testing"

	"github.com/cozystack/blockstor/pkg/qsd/permit"
)

func TestGrantRevokeHeld(t *testing.T) {
	dir := permit.In(t.TempDir())

	if held, err := dir.Held("bsq-a"); err != nil || held {
		t.Fatalf("before grant: %v %v", held, err)
	}

	if err := dir.Revoke("bsq-a"); err != nil {
		t.Fatalf("revoke of nothing: %v", err)
	}

	if err := dir.Grant("bsq-a"); err != nil {
		t.Fatal(err)
	}

	if err := dir.Grant("bsq-a"); err != nil {
		t.Fatalf("second grant: %v", err)
	}

	if held, err := dir.Held("bsq-a"); err != nil || !held {
		t.Fatalf("after grant: %v %v", held, err)
	}

	if held, _ := dir.Held("bsq-b"); held {
		t.Fatal("a permit for one volume permits another")
	}

	if err := dir.Revoke("bsq-a"); err != nil {
		t.Fatal(err)
	}

	if held, err := dir.Held("bsq-a"); err != nil || held {
		t.Fatalf("after revoke: %v %v", held, err)
	}

	for _, bad := range []string{"", ".", "..", "a/b", "../x"} {
		if err := dir.Grant(bad); !errors.Is(err, permit.ErrBadName) {
			t.Errorf("Grant(%q) = %v", bad, err)
		}
	}
}
