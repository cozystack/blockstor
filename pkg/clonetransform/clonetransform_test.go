// SPDX-License-Identifier: Apache-2.0

/*
Copyright 2026 Cozystack contributors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package clonetransform

import (
	"errors"
	"testing"
	"time"
)

// The vault hands out copies, forgets on request, and drops keys at their
// maximum age, after which the job reads as expired.
func TestVault(t *testing.T) {
	t.Parallel()

	now := time.Unix(1000, 0)
	vault := NewVault(time.Hour)
	vault.now = func() time.Time { return now }

	keys := Keys{Source: []byte("s"), Target: []byte("t")}
	vault.Put("target", "job", keys)
	keys.Clear()

	got, ok, err := vault.Get("job")
	if err != nil || !ok || string(got.Source) != "s" || string(got.Target) != "t" {
		t.Fatalf("Get %q/%q, %v, %v", got.Source, got.Target, ok, err)
	}

	got.Clear()

	again, _, _ := vault.Get("job")
	if string(again.Target) != "t" {
		t.Fatal("clearing a copy cleared the vault's keys")
	}

	vault.Forget("job")

	if _, ok, err := vault.Get("job"); ok || err != nil {
		t.Fatalf("after Forget: %v, %v", ok, err)
	}

	vault.Put("target", "old", Keys{Target: []byte("t")})
	now = now.Add(2 * time.Hour)

	if _, ok, err := vault.Get("old"); ok || !errors.Is(err, ErrKeysExpired) {
		t.Fatalf("past the maximum age: %v, %v, want ErrKeysExpired", ok, err)
	}

	if len(vault.Jobs()) != 0 {
		t.Errorf("jobs %v after expiry", vault.Jobs())
	}
}

func TestSpecRoundTrip(t *testing.T) {
	t.Parallel()

	spec := &Spec{Job: "j", Node: "n1", Snapshot: "src:snap", SourceLUKS: true, PBKDFMemoryKiB: 1024}

	raw, err := spec.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}

	got, found, err := SpecOf(map[string]string{SpecProp: raw})
	if err != nil || !found || *got != *spec {
		t.Fatalf("SpecOf: %+v, %v, %v", got, found, err)
	}

	if _, found, _ := SpecOf(nil); found {
		t.Error("no record read as one")
	}

	for _, bad := range []string{"{", `{"job":"j"}`, `{"job":"j","node":"n","snapshot":"nocolon"}`} {
		if _, found, err := SpecOf(map[string]string{SpecProp: bad}); !found || !errors.Is(err, ErrBadSpec) {
			t.Errorf("%s: %v, %v", bad, found, err)
		}
	}
}
