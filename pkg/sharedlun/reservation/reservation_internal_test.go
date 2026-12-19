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

package reservation

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func TestKeyLayout(t *testing.T) {
	t.Parallel()

	key := Key("Node-A", 3)
	if !Ours(key) || KeyEpoch(key) != 3 || KeyHash(key) != NodeHash("node-a") {
		t.Fatalf("key %s does not split back into marker, hash and epoch", FormatKey(key))
	}

	if Key("node-a", 3) != key {
		t.Fatal("the key must not depend on the case of the node name")
	}

	if Key("node-a", 4) == key || Key("node-b", 3) == key {
		t.Fatal("another epoch or node must give another key")
	}

	if Ours(0x2) {
		t.Fatal("a key without the marker is not ours")
	}

	// The prefix logs show is the marker and the node's hash, every
	// epoch's key starting with it.
	if p := FormatPrefix("Node-A"); p != fmt.Sprintf("0xb5%08x", NodeHash("node-a")) ||
		!strings.HasPrefix(FormatKey(key), p) {
		t.Fatalf("prefix %s of key %s", p, FormatKey(key))
	}
}

// SPC-4, the REGISTER of a registered I_T nexus whose reservation key
// matches: the key changes and the persistent reservation is retained,
// also on the nexus recorded as its holder. A key rotation relies on it.
// A PREEMPT naming the holder's key establishes the reservation for the
// issuer (5.13.11.4.3), as LIO's holder branch does.
func TestAKeyChangeOfTheHolderKeepsTheReservation(t *testing.T) {
	t.Parallel()

	target := NewFakeTarget()
	a, _ := target.Opener("node-a").Open("")
	b, _ := target.Opener("node-b").Open("")
	ka1, ka2, kb := Key("node-a", 1), Key("node-a", 2), Key("node-b", 1)

	for _, step := range []error{a.Register(0, ka1), a.Reserve(ka1), b.Register(0, kb)} {
		if step != nil {
			t.Fatal(step)
		}
	}

	err := a.Register(ka1, ka2)
	if err != nil {
		t.Fatal(err)
	}

	rsv, err := a.ReadReservation()
	if holder, ok := target.Holder(); err != nil || !rsv.Held || rsv.Type != TypeWriteExclusiveAllRegistrants ||
		!ok || holder != ka2 || rsv.Key != ka2 {
		t.Fatalf("the holder's key change must keep the reservation: %+v %v, holder %x", rsv, err, holder)
	}

	if !errors.Is(b.Register(ka1, ka2), ErrConflict) {
		t.Fatal("a register naming another nexus's key must conflict")
	}

	err = b.PreemptAbort(kb, ka2)
	if holder, ok := target.Holder(); err != nil || !ok || holder != kb || !target.Reserved() {
		t.Fatalf("a preempt of the holder's key must make the issuer the holder: %v, holder %x", err, holder)
	}
}

// raw answers a PERSISTENT RESERVE IN with a canned response per service
// action, as a SCSI device would.
func raw(responses map[byte][]byte, status byte, sense []byte) prinCommand {
	return func(cdb, buf []byte) (byte, []byte, int, error) {
		if cdb[0] != opPersistentReserveIn || binary.BigEndian.Uint16(cdb[7:9]) != uint16(len(buf)) {
			return 0, nil, 0, errors.New("bad CDB") //nolint:err113 // test
		}

		resp := responses[cdb[1]]
		n := copy(buf, resp)

		return status, sense, len(buf) - n, nil
	}
}

func TestSCSIReaderDecodesTheStandsAnswers(t *testing.T) {
	t.Parallel()

	keys := []byte{0, 0, 0, 4, 0, 0, 0, 16, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 3}
	res := make([]byte, 24)
	binary.BigEndian.PutUint32(res[4:8], 16)
	binary.BigEndian.PutUint64(res[8:16], 3)
	res[21] = 0x07
	// REPORT CAPABILITIES as istgt answered on the stand: SIP_C and
	// ATP_C, no PTPL, no type mask.
	caps := []byte{0x00, 0x08, 0x0c, 0x00, 0x00, 0x00, 0x00, 0x00}

	r := scsiReader{run: raw(map[byte][]byte{saReadKeys: keys, saReadReservation: res, saReportCapabilities: caps}, 0, nil)}

	got, err := r.ReadKeys()
	if err != nil || !slices.Equal(got, []uint64{1, 3}) {
		t.Fatalf("keys %v, %v", got, err)
	}

	rsv, err := r.ReadReservation()
	if err != nil || !rsv.Held || rsv.Key != 3 || rsv.Type != TypeWriteExclusiveAllRegistrants {
		t.Fatalf("reservation %+v, %v", rsv, err)
	}

	c, err := r.Capabilities()
	if err != nil || c.PTPLCapable || c.PTPLActive || c.TypeMaskValid || c.WriteExclusiveAllRegistrants {
		t.Fatalf("capabilities %+v, %v", c, err)
	}
}

func TestSCSIReaderNoReservationAndErrors(t *testing.T) {
	t.Parallel()

	none := scsiReader{run: raw(map[byte][]byte{saReadReservation: {0, 0, 0, 1, 0, 0, 0, 0}}, 0, nil)}

	rsv, err := none.ReadReservation()
	if err != nil || rsv.Held {
		t.Fatalf("no reservation expected, got %+v, %v", rsv, err)
	}

	illegal := scsiReader{run: raw(nil, scsiStatusCheckCondition, []byte{0x70, 0, senseKeyIllegalRequest})}

	_, err = illegal.Capabilities()
	if !errors.Is(err, ErrNotSupported) {
		t.Fatalf("ILLEGAL REQUEST must be ErrNotSupported, got %v", err)
	}

	// m4 of review r5: the sense keys a retry clears are only transient;
	// any other is transient and ErrSense, which the probe bounds.
	for key, refusing := range map[byte]bool{
		senseKeyNotReady: false, senseKeyUnitAttention: false, senseKeyAbortedCommand: false,
		0x07: true, 0x03: true, 0x04: true, // DATA PROTECT, MEDIUM ERROR, HARDWARE ERROR
	} {
		r := scsiReader{run: raw(nil, scsiStatusCheckCondition, []byte{0x70, 0, key})}

		_, err = r.ReadKeys()
		if !errors.Is(err, ErrTransient) || errors.Is(err, ErrSense) != refusing {
			t.Fatalf("sense key 0x%x: want transient, ErrSense %v, got %v", key, refusing, err)
		}
	}

	conflict := scsiReader{run: raw(nil, scsiStatusReservationConflict, nil)}

	_, err = conflict.ReadKeys()
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("RESERVATION CONFLICT must be ErrConflict, got %v", err)
	}
}

func TestFakeTargetFollowsTheMeasuredRules(t *testing.T) {
	t.Parallel()

	target := NewFakeTarget()
	a, _ := target.Opener("a").Open("")
	b, _ := target.Opener("b").Open("")
	ka, kb := Key("a", 1), Key("b", 1)

	must := func(err error) {
		t.Helper()

		if err != nil {
			t.Fatal(err)
		}
	}

	if !errors.Is(a.Register(ka, ka), ErrConflict) {
		t.Fatal("the registration check must fail on an unregistered port")
	}

	must(a.Register(0, ka))
	must(b.Register(0, kb))
	must(a.Register(ka, ka))
	must(a.Reserve(ka))

	if !target.CanWrite("a") || !target.CanWrite("b") || target.CanWrite("c") {
		t.Fatal("type 7: registrants write, others do not")
	}

	must(a.PreemptAbort(ka, kb))

	if target.CanWrite("b") {
		t.Fatal("a preempted node must not write")
	}

	if !errors.Is(b.Register(kb, kb), ErrConflict) {
		t.Fatal("the preempted node's check must fail")
	}

	// A re-login leaves the registration behind and the node unregistered.
	must(b.Register(0, kb))
	target.Relogin("b")

	if target.CanWrite("b") || !slices.Contains(target.Keys(), kb) {
		t.Fatal("after a re-login the old key stays listed and the node cannot write")
	}

	if !errors.Is(b.Register(kb, kb), ErrConflict) {
		t.Fatal("the check must see through the stale registration")
	}
}
