/*
   Copyright 2026 Josh Deprez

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

// Package ddp implements an alternative way to marshal and unmarshal DDP
// packets than sfiera/multitalk.
package ddp

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"

	"drjosh.dev/jrouter/atalk"
	"github.com/sfiera/multitalk/pkg/ddp"
)

const (
	ExtHeaderSize     = 13
	ExtHeaderPartSize = ExtHeaderSize - 4 // 9
	MaxDataSize       = 586

	MaxRouteAge      = 10 * time.Minute // TODO: confirm
	MaxRouteDistance = 15
)

// Aliased types so that multitalk/ddp need not also be imported by callers.
type (
	Network = ddp.Network
	Node    = ddp.Node
	Socket  = ddp.Socket
	Addr    = ddp.Addr
)

const (
	NetworkLocal  = 0x0000 // the local network segment
	NodeAnyRouter = 0x00   // any router on the network segment
	NodeBroadcast = 0xFF   // broadcast to all nodes on the network segment
)

const (
	SocketInvalid = iota
	SocketRTMP
	SocketNBP
	_
	SocketAEP
	_
	SocketZIP
)

const (
	ProtoInvalid = iota
	ProtoRTMPResp
	ProtoNBP
	ProtoATP
	ProtoAEP
	ProtoRTMPReq
	ProtoZIP
	ProtoADSP
)

// ExtHeaderPart contains address-related fields from an extended DDP packet.
// Not included are hop count, data length, and checksum, which are treated
// separately.
type ExtHeaderPart struct {
	// The fields are written in this order in the raw packet.
	DstNet, SrcNet       Network
	DstNode, SrcNode     Node
	DstSocket, SrcSocket Socket
	Proto                uint8
}

// ExtPacket represents contents of an extended DDP packet.
type ExtPacket struct {
	// HopCount describes the number of router hops the packet has traversed so
	// far. In the wire format it is a four-bit value in the middle of the first
	// byte.
	HopCount uint8 // max 15

	// DatagramLength describe the length of the datagram in bytes, starting
	// with the first byte of the header. In the wire format, it is the 10 bits
	// following HopCount.
	// Its existing value is ignored by Marshal, which always writes
	// (headerSize + len(Data)), but the field is set by both Marshal and
	// Unmarshal for debugging purposes.
	// It has a maximum value of 599 (13 header bytes + 586 payload bytes).
	DatagramLength uint16

	// Checksum is an optional checksum of all bytes in the packet following it.
	// If set to 0, Marshal will leave it as 0 and not compute a checksum.
	// Otherwise, Marshal computes a new checksum and sets it both here and in
	// the marshalled output.
	// (This means that a user can lazily copy a Checksum value from an incoming
	// packet to an outgoing packet, preserving "checksummed-ness" while
	// ensuring the checksum is correct.)
	// Unmarshal sets the field to the value in the packet header, and can
	// optionally validate it against the packet contents.
	Checksum uint16

	// ExtHeaderPart contains the source and destination network, node, socket,
	// and the protocol, taking 9 bytes.
	ExtHeaderPart

	// Data is the packet data payload.
	Data []byte
}

// Various sentinel errors.
var (
	ErrDataTooBig      = errors.New("data too big")
	ErrHopCountTooHigh = errors.New("hop count too high")
	ErrPacketTooSmall  = errors.New("packet too small")
	ErrNotEnoughData   = errors.New("not enough data")
	ErrInvalidChecksum = errors.New("invalid checksum")
)

// Marshal mashals an extended DDP packet to bytes. DataLen is ignored, instead,
// headerSize+len(Data) is written. If Checksum is 0, it is left as 0, otherwise
// a new checksum is computed and replaces the old value.
func (p *ExtPacket) Marshal() ([]byte, error) {
	if len(p.Data) > MaxDataSize {
		return nil, fmt.Errorf("marshal: %w [%d > %d]", ErrDataTooBig, len(p.Data), MaxDataSize)
	}
	if p.HopCount > 0xF {
		return nil, fmt.Errorf("marshal: %w [%d > %d]", ErrHopCountTooHigh, p.HopCount, 0xF)
	}

	dataLen := ExtHeaderSize + len(p.Data)
	p.DatagramLength = uint16(dataLen)

	var b bytes.Buffer
	b.Grow(dataLen)

	// First write the hopcount, the data length, and a zero checksum.
	x := uint16(p.HopCount)<<10 + p.DatagramLength
	binary.Write(&b, binary.BigEndian, [2]uint16{x, 0})

	// From this point, with no checksumming, only write to b, otherwise
	// write to both b and h.
	// "FOR each datagram byte starting with the byte immediately following the
	// Checksum field" (pp 4-17)
	var h atalk.Checksum
	o := io.Writer(&b)
	if p.Checksum != 0 {
		o = io.MultiWriter(&b, &h)
	}

	// Neither bytes.Buffer nor atalk.Checksum return an error from Write, so
	// the multiwriter won't error either.
	binary.Write(o, binary.BigEndian, p.ExtHeaderPart)
	o.Write(p.Data)

	out := b.Bytes()
	if p.Checksum != 0 {
		p.Checksum = h.Sum()
		// Replace the checksum with the computed value
		binary.BigEndian.PutUint16(out[2:], p.Checksum)
	}
	return out, nil
}

// Unmarshal unmarshals a raw extended DDP packet. The checksum is only
// validated if validateChecksum is enabled, but the data will be returned
// whether or not the checksum is valid.
func Unmarshal(raw []byte, validateChecksum bool) (*ExtPacket, error) {
	if len(raw) < ExtHeaderSize {
		return nil, fmt.Errorf("unmarshal: %w [len(raw) = %d < header size %d]", ErrPacketTooSmall, len(raw), ExtHeaderSize)
	}

	p := new(ExtPacket)

	// First read the hopcount and datagram length.
	p.HopCount = (raw[0] & 0x3C) >> 2
	p.DatagramLength = binary.BigEndian.Uint16(raw) & 0x03FF
	raw = raw[2:]
	p.Checksum = binary.BigEndian.Uint16(raw)
	raw = raw[2:]

	// Read the rest of the header. Since we checked that there are at least 9
	// bytes remaining in raw, this should never return an error.
	binary.Read(bytes.NewReader(raw), binary.BigEndian, &p.ExtHeaderPart)
	p.Data = raw[ExtHeaderPartSize:]

	// Enough data?
	payloadLen := p.DatagramLength - ExtHeaderSize
	if got, want := len(p.Data), int(payloadLen); got < want {
		return p, fmt.Errorf("unmarshal: %w [len(data) = %d < %d]", ErrNotEnoughData, got, want)
	}
	// Raw data on the wire might be padded up to a minimum frame size, so trim
	// it back down.
	p.Data = p.Data[:payloadLen]
	if !validateChecksum || p.Checksum == 0 {
		return p, nil
	}
	var h atalk.Checksum
	h.Write(raw) // never returns an error
	if got, want := h.Sum(), p.Checksum; got != want {
		return p, fmt.Errorf("unmarshal: %w [computed 0x%04X != header value 0x%04X]", ErrInvalidChecksum, got, want)
	}
	return p, nil
}
