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
)

// PERSISTENT RESERVE IN (SPC-4 6.16): the command and the three service
// actions read here.
const (
	opPersistentReserveIn = 0x5E
	prinCDBLen            = 10
	serviceActionMask     = 0x1F

	saReadKeys           = 0x00
	saReadReservation    = 0x01
	saReportCapabilities = 0x02

	// prinHeaderLen is the generation and the additional length.
	prinHeaderLen = 8
	// keyLen is one reservation key.
	keyLen = 8
	// reservationDescLen is READ RESERVATION's one descriptor.
	reservationDescLen = 16
	// scopeTypeOffset is the descriptor's scope and type byte.
	scopeTypeOffset = prinHeaderLen + 13
	typeMask        = 0x0F

	// capabilitiesLen is REPORT CAPABILITIES up to the type mask.
	capabilitiesLen = 6
	capFlagsOffset  = 2
	capTMVOffset    = 3
	capTypesOffset  = 4
	bitPTPLC        = 0x01
	bitTMV          = 0x80
	bitPTPLA        = 0x01
	bitWrExAR       = 0x80
)

// SCSI status values and sense data the reads tell apart.
const (
	scsiStatusGood                = 0x00
	scsiStatusCheckCondition      = 0x02
	scsiStatusReservationConflict = 0x18

	senseKeyNotReady       = 0x02
	senseKeyIllegalRequest = 0x05
	senseKeyUnitAttention  = 0x06
	senseKeyAbortedCommand = 0x0B
	senseKeyMask           = 0x0F
	senseResponseMask      = 0x7F
	senseFixedCurrent      = 0x70
	senseFixedDeferred     = 0x71
	senseDescCurrent       = 0x72
	senseDescDeferred      = 0x73
	senseFixedKeyOffset    = 2
	senseDescKeyOffset     = 1
)

// errShort is a response shorter than its header says.
var errShort = errors.New("short PERSISTENT RESERVE IN response")

// prinCDB is the 10-byte CDB of PERSISTENT RESERVE IN.
func prinCDB(serviceAction byte, allocation uint16) []byte {
	cdb := make([]byte, prinCDBLen)
	cdb[0] = opPersistentReserveIn
	cdb[1] = serviceAction & serviceActionMask
	binary.BigEndian.PutUint16(cdb[7:9], allocation)

	return cdb
}

// parseReadKeys decodes READ KEYS: the generation, the additional length
// and eight bytes per key.
func parseReadKeys(buf []byte) ([]uint64, error) {
	if len(buf) < prinHeaderLen {
		return nil, fmt.Errorf("READ KEYS: %w", errShort)
	}

	// The list is cut at the allocation length when it is longer.
	n := min(int(binary.BigEndian.Uint32(buf[4:prinHeaderLen])), len(buf)-prinHeaderLen)

	keys := make([]uint64, 0, n/keyLen)
	for off := prinHeaderLen; off+keyLen <= prinHeaderLen+n; off += keyLen {
		keys = append(keys, binary.BigEndian.Uint64(buf[off:off+keyLen]))
	}

	return keys, nil
}

// parseReadReservation decodes READ RESERVATION: no descriptor when no
// reservation is held, else the key and the scope and type byte.
func parseReadReservation(buf []byte) (Reservation, error) {
	if len(buf) < prinHeaderLen {
		return Reservation{}, fmt.Errorf("READ RESERVATION: %w", errShort)
	}

	n := binary.BigEndian.Uint32(buf[4:prinHeaderLen])
	if n == 0 {
		return Reservation{}, nil
	}

	if n < reservationDescLen || len(buf) < prinHeaderLen+reservationDescLen {
		return Reservation{}, fmt.Errorf("READ RESERVATION: %w", errShort)
	}

	return Reservation{
		Held: true,
		Key:  binary.BigEndian.Uint64(buf[prinHeaderLen : prinHeaderLen+keyLen]),
		Type: buf[scopeTypeOffset] & typeMask,
	}, nil
}

// parseCapabilities decodes REPORT CAPABILITIES.
func parseCapabilities(buf []byte) (Capabilities, error) {
	if len(buf) < capabilitiesLen {
		return Capabilities{}, fmt.Errorf("REPORT CAPABILITIES: %w", errShort)
	}

	return Capabilities{
		PTPLCapable:                  buf[capFlagsOffset]&bitPTPLC != 0,
		TypeMaskValid:                buf[capTMVOffset]&bitTMV != 0,
		PTPLActive:                   buf[capTMVOffset]&bitPTPLA != 0,
		WriteExclusiveAllRegistrants: buf[capTypesOffset]&bitWrExAR != 0,
	}, nil
}

// scsiError turns a command's SCSI status and sense data into an error.
func scsiError(status byte, sense []byte) error {
	switch status {
	case scsiStatusGood:
		return nil
	case scsiStatusReservationConflict:
		return ErrConflict
	case scsiStatusCheckCondition:
		switch key := senseKey(sense); key {
		case senseKeyIllegalRequest:
			return fmt.Errorf("%w: ILLEGAL REQUEST", ErrNotSupported)
		case senseKeyNotReady, senseKeyUnitAttention, senseKeyAbortedCommand:
			// A retry clears these: a LUN becoming ready, the unit
			// attention after a reset or a reservation change, an
			// aborted command.
			return fmt.Errorf("%w: CHECK CONDITION, sense key 0x%x", ErrTransient, key)
		default:
			return fmt.Errorf("%w: %w, sense key 0x%x", ErrTransient, ErrSense, key)
		}
	default:
		return fmt.Errorf("%w: SCSI status 0x%x", ErrTransient, status)
	}
}

// senseKey reads the sense key of fixed or descriptor sense data.
func senseKey(sense []byte) byte {
	if len(sense) <= senseFixedKeyOffset {
		return 0
	}

	switch sense[0] & senseResponseMask {
	case senseFixedCurrent, senseFixedDeferred:
		return sense[senseFixedKeyOffset] & senseKeyMask
	case senseDescCurrent, senseDescDeferred:
		return sense[senseDescKeyOffset] & senseKeyMask
	default:
		return 0
	}
}

// prinAllocation is the response buffer of the reads: the header and up
// to 8190 keys, enough for any LUN a shared space sits on.
const prinAllocation = 0xFFF8

// prinCommand runs one PERSISTENT RESERVE IN with the CDB and the buffer,
// and answers the SCSI status, the sense data and how many bytes the
// device did not fill.
type prinCommand func(cdb, buf []byte) (status byte, sense []byte, resid int, err error)

// scsiReader reads keys, the reservation and the capabilities with
// PERSISTENT RESERVE IN on a SCSI device.
type scsiReader struct {
	run prinCommand
}

func (r scsiReader) ReadKeys() ([]uint64, error) {
	buf, err := r.read(saReadKeys)
	if err != nil {
		return nil, err
	}

	return parseReadKeys(buf)
}

func (r scsiReader) ReadReservation() (Reservation, error) {
	buf, err := r.read(saReadReservation)
	if err != nil {
		return Reservation{}, err
	}

	return parseReadReservation(buf)
}

func (r scsiReader) Capabilities() (Capabilities, error) {
	buf, err := r.read(saReportCapabilities)
	if err != nil {
		return Capabilities{}, err
	}

	return parseCapabilities(buf)
}

func (r scsiReader) read(serviceAction byte) ([]byte, error) {
	buf := make([]byte, prinAllocation)

	status, sense, resid, err := r.run(prinCDB(serviceAction, prinAllocation), buf)
	if err != nil {
		return nil, err
	}

	err = scsiError(status, sense)
	if err != nil {
		return nil, err
	}

	if resid > 0 && resid <= len(buf) {
		buf = buf[:len(buf)-resid]
	}

	return buf, nil
}
