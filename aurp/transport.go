/*
   Copyright 2024 Josh Deprez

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

package aurp

import (
	"encoding/binary"
	"fmt"
	"io"
	"sync"

	"drjosh.dev/jrouter/atalk/ddp"
	"drjosh.dev/jrouter/internal/accio"
)

// TrHeader represent an AURP-Tr packet header. It includes the domain header.
type TrHeader struct {
	DomainHeader

	ConnectionID uint16
	Sequence     uint16
}

// GetTrHeader returns itself. This is here to make it easy to get the
// transport header out of an arbitrary aurp.Packet that embeds it.
func (th *TrHeader) GetTrHeader() *TrHeader { return th }

func (th *TrHeader) String() string {
	return fmt.Sprintf("%s\nconn_id=%d seq=%d",
		&th.DomainHeader,
		th.ConnectionID,
		th.Sequence,
	)
}

// WriteTo writes the encoded form of the header to w, including the domain
// header.
func (th *TrHeader) WriteTo(w io.Writer) (int64, error) {
	a := accio.NewAccWriter(w)
	a.WriteTo(&th.DomainHeader)
	a.Write16(th.ConnectionID)
	a.Write16(th.Sequence)
	return a.State()
}

func parseTrHeader(p []byte) (TrHeader, []byte, error) {
	if len(p) < 4 {
		return TrHeader{}, p, fmt.Errorf("insufficient input length %d for tr header", len(p))
	}
	return TrHeader{
		ConnectionID: binary.BigEndian.Uint16(p[:2]),
		Sequence:     binary.BigEndian.Uint16(p[2:4]),
	}, p[4:], nil
}

// Transport tracks local and remote domain identifiers, connection IDs, and
// sequence numbers for use in a pair of one-way connections.
type Transport struct {
	// mu guards everything
	mu sync.RWMutex

	// LocalDI and RemoteDI are used for producing packets.
	// When sending a packet, we use LocalDI as SourceDI and RemoteDI as
	// DestinationDI.
	// (When receiving a packet, we expect to see LocalDI as DestinationDI
	// - but it might not be - and we expect to see RemoteDI as SourceDI.)
	localDI, remoteDI DomainIdentifier

	// LocalConnID is used for packets sent in the role of data receiver.
	localConnID uint16

	// RemoteConnID is used for packets sent in the role of data sender. It
	// changes when we receive a new Open-Req from the peer.
	remoteConnID uint16

	// LocalSeq is used for packets sent (as data sender). Received RI-Acks
	// should match, otherwise packets went missing and we should either resend
	// the last RI-Upd to the peer, or restart the sender connection.
	localSeq uint16

	// RemoteSeq is used to check RI-Upds received (remote is data sender).
	// If an RI-Upd has a higher number than expected, intervening packets went
	// missing and we should restart the receiver connection.
	remoteSeq uint16
}

// NewTransport creates a new AURP-Tr transport.
func NewTransport(localDI, remoteDI DomainIdentifier, localConnID, remoteConnID uint16) *Transport {
	tr := &Transport{
		localDI:      localDI,
		remoteDI:     remoteDI,
		localConnID:  localConnID,
		remoteConnID: remoteConnID,
		localSeq:     1,
		remoteSeq:    1,
	}
	return tr
}

// RemoteDI returns the domain identifier for the local side of the connection.
func (tr *Transport) LocalDI() DomainIdentifier {
	tr.mu.RLock()
	defer tr.mu.RUnlock()
	return nilToZero[DomainIdentifier](tr.localDI)
}

// RemoteDI returns the domain identifier for the remote side of the connection.
func (tr *Transport) RemoteDI() DomainIdentifier {
	tr.mu.RLock()
	defer tr.mu.RUnlock()
	return nilToZero[DomainIdentifier](tr.remoteDI)
}

// LocalConnID returns the connection ID to supply from this side.
func (tr *Transport) LocalConnID() uint16 {
	tr.mu.RLock()
	defer tr.mu.RUnlock()
	return tr.localConnID
}

// RemoteConnID returns the connection ID supplied by the remote side.
func (tr *Transport) RemoteConnID() uint16 {
	tr.mu.RLock()
	defer tr.mu.RUnlock()
	return tr.remoteConnID
}

// LocalSeq returns the sequence number for data sent by us.
func (tr *Transport) LocalSeq() uint16 {
	tr.mu.RLock()
	defer tr.mu.RUnlock()
	return tr.localSeq
}

// RemoteSeq returns the expected sequence number for data sent by the remote.
func (tr *Transport) RemoteSeq() uint16 {
	tr.mu.RLock()
	defer tr.mu.RUnlock()
	return tr.remoteSeq
}

// SetRemoteDI updates the domain identifier for the remote side.
func (tr *Transport) SetRemoteDI(di DomainIdentifier) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.remoteDI = di
}

// SetRemoteConnID updates the connection ID and resets the local sequence
// number to 1.
func (tr *Transport) SetRemoteConnID(id uint16) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.remoteConnID = id
	tr.localSeq = 1
}

// ResetLocalSeq resets the sequence number back to 1.
func (tr *Transport) ResetLocalSeq() {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.localSeq = 1
}

// ResetRemoteSeq resets the expected sequence number back to 1.
func (tr *Transport) ResetRemoteSeq() {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.remoteSeq = 1
}

// IncLocalConnID increments the local connection ID. It avoids 0, which is
// reserved. It also resets the remote sequence number to 1.
func (tr *Transport) IncLocalConnID() {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.localConnID = Succ(tr.localConnID)
	tr.remoteSeq = 1
}

// IncLocalSeq increments the sequence number. It avoids 0, which is reserved.
func (tr *Transport) IncLocalSeq() {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.localSeq = Succ(tr.localSeq)
}

// IncRemoteSeq increments the expected sequence number. It avoids 0, which is
// reserved.
func (tr *Transport) IncRemoteSeq() {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.remoteSeq = Succ(tr.remoteSeq)
}

// domainHeader returns a new domain header suitable for sending a packet.
func (tr *Transport) domainHeader(pt PacketType) DomainHeader {
	return DomainHeader{
		DestinationDI: tr.RemoteDI(),
		SourceDI:      tr.LocalDI(),
		Version:       1,
		Reserved:      0,
		PacketType:    pt,
	}
}

// transaction returns a new TrHeader, usable for transaction requests or
// responses. Both data senders and data receivers can send transactions.
// It should be given one of tr.LocalConnID (as data receiver) or
// tr.RemoteConnID (as data sender).
func (tr *Transport) transaction(connID uint16) TrHeader {
	return TrHeader{
		DomainHeader: tr.domainHeader(PacketTypeRouting),
		ConnectionID: connID,
		Sequence:     0, // Transaction packets all use sequence number 0.
	}
}

// sequenced returns a new TrHeader usable for sending a sequenced data packet.
// Only data senders send sequenced data.
func (tr *Transport) sequenced(connID, seq uint16) TrHeader {
	return TrHeader{
		DomainHeader: tr.domainHeader(PacketTypeRouting),
		ConnectionID: connID,
		Sequence:     seq,
	}
}

// NewAppleTalkPacket returns a new AppleTalkPacket.
func (tr *Transport) NewAppleTalkPacket(data []byte) *AppleTalkPacket {
	return &AppleTalkPacket{
		DomainHeader: tr.domainHeader(PacketTypeAppleTalk),
		Data:         data,
	}
}

// NewOpenReqPacket returns a new Open-Req packet structure. By default it sets
// all SUI flags and uses version 1.
func (tr *Transport) NewOpenReqPacket(opts Options) *OpenReqPacket {
	return &OpenReqPacket{
		TrHeader:    tr.transaction(tr.LocalConnID()),
		CommandCode: CmdCodeOpenReq,
		Flags:       RoutingFlagAllSUI,
		Version:     1,
		Options:     opts,
	}
}

// NewOpenRspPacket returns a new Open-Rsp packet structure.
func (tr *Transport) NewOpenRspPacket(envFlags RoutingFlag, rateOrErr int16, opts Options) *OpenRspPacket {
	return &OpenRspPacket{
		TrHeader:      tr.transaction(tr.RemoteConnID()),
		CommandCode:   CmdCodeOpenRsp,
		Flags:         envFlags,
		RateOrErrCode: rateOrErr,
		Options:       opts,
	}
}

// NewRIReqPacket returns a new RI-Req packet structure. By default it sets all
// SUI flags.
func (tr *Transport) NewRIReqPacket() *RIReqPacket {
	return &RIReqPacket{
		TrHeader:    tr.transaction(tr.LocalConnID()),
		CommandCode: CmdCodeRIReq,
		Flags:       RoutingFlagAllSUI,
	}
}

// NewRIRspPacket returs a new RI-Rsp packet structure.
func (tr *Transport) NewRIRspPacket(last RoutingFlag, nets NetworkTuples) *RIRspPacket {
	return &RIRspPacket{
		TrHeader:    tr.sequenced(tr.RemoteConnID(), tr.LocalSeq()),
		CommandCode: CmdCodeRIRsp,
		Flags:       last,
		Networks:    nets,
	}
}

// NewRIAckPacket returns a new RI-Ack packet structure.
func (tr *Transport) NewRIAckPacket(connID, seq uint16, szi RoutingFlag) *RIAckPacket {
	return &RIAckPacket{
		TrHeader:    tr.sequenced(connID, seq),
		CommandCode: CmdCodeRIAck,
		Flags:       szi,
	}
}

// NewRIUpdPacket returns a new RI-Upd packet structure.
func (tr *Transport) NewRIUpdPacket(events EventTuples) *RIUpdPacket {
	return &RIUpdPacket{
		TrHeader:    tr.sequenced(tr.RemoteConnID(), tr.LocalSeq()),
		CommandCode: CmdCodeRIUpd,
		Flags:       0,
		Events:      events,
	}
}

// NewZIRspPacket returns a new ZI-Rsp packet structure containing the given
// zone information. It automatically chooses between subcodes 1 or 2 depending
// on whether there is one network ID or more than one network ID.
func (tr *Transport) NewZIRspPacket(zoneLists map[ddp.Network][]string) *ZIRspPacket {
	// Only one zone: use non-extended
	subcode := SubcodeZoneInfoNonExt
	if len(zoneLists) == 1 {
		// Only one network: use extended format
		subcode = SubcodeZoneInfoExt
	}

	// Translate from network->tuples map into zone tuples
	var tuples ZoneTuples
	for nn, zl := range zoneLists {
		for _, z := range zl {
			tuples = append(tuples, ZoneTuple{
				Network: nn,
				Name:    z,
			})
		}
	}

	// TODO: split into multiple packets based on size...

	return &ZIRspPacket{
		TrHeader:    tr.transaction(tr.RemoteConnID()),
		CommandCode: CmdCodeZoneRsp,
		Flags:       0,
		Subcode:     subcode,
		Count:       uint16(len(tuples)),
		Tuples:      tuples,
	}
}

// NewGDZLReqPacket returns a new GDZL-Req packet structure.
func (tr *Transport) NewGDZLReqPacket(startIdx uint16) *GDZLReqPacket {
	return &GDZLReqPacket{
		TrHeader:    tr.transaction(tr.LocalConnID()),
		CommandCode: CmdCodeZoneReq,
		Flags:       0,
		Subcode:     SubcodeGetDomainZoneList,
		StartIndex:  startIdx,
	}
}

// NewGZNRspPacket returns a new GDZL-Rsp packet structure. If GDZL function is
// not supported, startIdx should be set to -1.
func (tr *Transport) NewGDZLRspPacket(startIdx int16, zoneNames []string) *GDZLRspPacket {
	return &GDZLRspPacket{
		TrHeader:    tr.transaction(tr.RemoteConnID()),
		CommandCode: CmdCodeZoneReq,
		Flags:       0,
		Subcode:     SubcodeGetDomainZoneList,
		StartIndex:  startIdx,
		ZoneNames:   zoneNames,
	}
}

// NewGZNReqPacket returns a new GZN-Req packet structure requesting nets for a
// given zone name.
func (tr *Transport) NewGZNReqPacket(zoneName string) *GZNReqPacket {
	return &GZNReqPacket{
		TrHeader:    tr.transaction(tr.LocalConnID()),
		CommandCode: CmdCodeZoneReq,
		Flags:       0,
		Subcode:     SubcodeGetZonesNet,
		ZoneName:    zoneName,
	}
}

// NewGZNRspPacket returns a new GZN-Rsp packet structure.
func (tr *Transport) NewGZNRspPacket(zoneName string, notSupported bool, nets NetworkTuples) *GZNRspPacket {
	return &GZNRspPacket{
		TrHeader:     tr.transaction(tr.RemoteConnID()),
		CommandCode:  CmdCodeZoneReq,
		Flags:        0,
		Subcode:      SubcodeGetZonesNet,
		ZoneName:     zoneName,
		NotSupported: notSupported,
		Networks:     nets,
	}
}

// NewRDPacket returns a new RD packet structure.
func (tr *Transport) NewRDPacket(errCode ErrorCode) *RDPacket {
	return &RDPacket{
		TrHeader:    tr.transaction(tr.LocalConnID()),
		CommandCode: CmdCodeRD,
		Flags:       0,
		ErrorCode:   errCode,
	}
}

// NewTicklePacket returns a new Tickle packet structure.
func (tr *Transport) NewTicklePacket() *TicklePacket {
	return &TicklePacket{
		TrHeader:    tr.transaction(tr.LocalConnID()),
		CommandCode: CmdCodeTickle,
		Flags:       0,
	}
}

// NewTickleAckPacket returns a new Tickle-Ack packet.
func (tr *Transport) NewTickleAckPacket() *TickleAckPacket {
	return &TickleAckPacket{
		TrHeader:    tr.transaction(tr.RemoteConnID()),
		CommandCode: CmdCodeTickleAck,
		Flags:       0,
	}
}
