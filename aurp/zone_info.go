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
	"strconv"
	"strings"

	"drjosh.dev/jrouter/atalk/ddp"
	"drjosh.dev/jrouter/internal/accio"
)

// Subcode is used to distinguish types of zone request/response.
type Subcode uint16

// Various subcodes.
const (
	SubcodeZoneInfoReq       Subcode = 0x0001
	SubcodeZoneInfoNonExt    Subcode = 0x0001
	SubcodeZoneInfoExt       Subcode = 0x0002
	SubcodeGetZonesNet       Subcode = 0x0003
	SubcodeGetDomainZoneList Subcode = 0x0004
)

func parseSubcode(p []byte) (Subcode, []byte, error) {
	if len(p) < 2 {
		return 0, p, fmt.Errorf("insufficient input length %d for subcode", len(p))
	}
	return Subcode(binary.BigEndian.Uint16(p[:2])), p[2:], nil
}

type ZIReqPacket struct {
	Header
	Subcode
	Networks []ddp.Network
}

func (p *ZIReqPacket) String() string {
	subcode := "invalid!"
	if p.Subcode == SubcodeZoneInfoReq {
		subcode = "ZoneInfo-Req"
	}
	return fmt.Sprintf("%s\nsubcode=%d,%s networks=%v",
		&p.Header,
		p.Subcode, subcode, p.Networks,
	)
}

func (p *ZIReqPacket) WriteTo(w io.Writer) (int64, error) {
	a := accio.NewAccWriter(w)
	a.WriteTo(&p.Header)
	a.Write16(uint16(p.Subcode))
	for _, n := range p.Networks {
		a.Write16(uint16(n))
	}
	return a.State()
}

func parseZIReqPacket(p []byte) (*ZIReqPacket, error) {
	if len(p)%2 != 0 {
		return nil, fmt.Errorf("odd number of bytes %d for networks", len(p))
	}
	c := len(p) / 2
	ns := make([]ddp.Network, c)
	for i := range c {
		ns[i] = ddp.Network(binary.BigEndian.Uint16(p[2*i:][:2]))
	}
	return &ZIReqPacket{
		Subcode:  SubcodeZoneInfoReq,
		Networks: ns,
	}, nil
}

// ZIRspPacket represents a ZI-Rsp: a response packet to a ZI-Req.
//
// "When the data sender receives a ZI-Req and the zone list for the network or
// networks for which that ZI-Req requested zone information fits in one ZI-Rsp
// packet, it sends a nonextended ZI-Rsp."
// "When the data sender receives a ZI-Req and the zone list for a network about
// which that ZI-Req requested zone information does not fit in a single ZI-Rsp
// packet, it sends a sequence of extended ZI-Rsp packets."
// "All tuples in a single extended ZI-Rsp packet must contain the same network
// number"
// "Duplicate zone names never exist in extended ZI-Rsp packets"
type ZIRspPacket struct {
	Header
	Subcode
	// Like ZIP Reply, Count varies depending whether the packet is Non-Extended
	// or Extended, but NOTE that it is SUBTLY DIFFERENT to ZIP Reply.
	// Non-Extended: "the number of tuples contained in the packet"
	// Extended: "the total number of tuples in the zone list for the network
	// or networks for which the corresponding ZI-Req requested zone information"
	Count  uint16
	Tuples ZoneTuples
}

func (p *ZIRspPacket) String() string {
	subcode := "invalid!"
	switch p.Subcode {
	case SubcodeZoneInfoNonExt:
		subcode = "ZoneInfo-NonExt"
	case SubcodeZoneInfoExt:
		subcode = "ZoneInfo-Ext"
	}

	return fmt.Sprintf("%s\nsubcode=%d,%s\nzones:\n%s",
		&p.Header,
		p.Subcode, subcode,
		joinStringers(p.Tuples, "\n"),
	)
}

func (p *ZIRspPacket) WriteTo(w io.Writer) (int64, error) {
	a := accio.NewAccWriter(w)
	a.WriteTo(&p.Header)
	a.Write16(uint16(p.Subcode))
	a.Write16(p.Count)
	a.WriteTo(p.Tuples)
	return a.State()
}

func parseZIRspPacket(p []byte) (*ZIRspPacket, error) {
	if len(p) < 2 {
		return nil, fmt.Errorf("insufficient input length %d for ZI-Rsp", len(p))
	}
	count := binary.BigEndian.Uint16(p[:2])
	p = p[2:]

	zs, err := parseZoneTuples(p)
	if err != nil {
		return nil, err
	}
	return &ZIRspPacket{
		// Subcode needs to be provided by layer above
		Count:  count,
		Tuples: zs,
	}, nil
}

type GDZLReqPacket struct {
	Header
	Subcode
	StartIndex uint16
}

func (p *GDZLReqPacket) String() string {
	subcode := "invalid!"
	if p.Subcode == SubcodeGetDomainZoneList {
		subcode = "GetDomainZoneList"
	}
	return fmt.Sprintf("%s\nsubcode=%d,%s start_index=%d",
		&p.Header,
		p.Subcode, subcode, p.StartIndex,
	)
}

func (p *GDZLReqPacket) WriteTo(w io.Writer) (int64, error) {
	a := accio.NewAccWriter(w)
	a.WriteTo(&p.Header)
	a.Write16(uint16(p.Subcode))
	a.Write16(p.StartIndex)
	return a.State()
}

func parseGDZLReqPacket(p []byte) (*GDZLReqPacket, error) {
	if len(p) < 2 {
		return nil, fmt.Errorf("insufficient input length %d for GDZL-Req packet", len(p))
	}
	return &GDZLReqPacket{
		Subcode:    SubcodeGetDomainZoneList,
		StartIndex: binary.BigEndian.Uint16(p[:2]),
	}, nil
}

type GDZLRspPacket struct {
	Header
	Subcode
	StartIndex int16
	ZoneNames  []string
}

func (p *GDZLRspPacket) String() string {
	subcode := "invalid!"
	if p.Subcode == SubcodeGetDomainZoneList {
		subcode = "GetDomainZoneList"
	}
	zones := make([]string, 0, len(p.ZoneNames))
	for _, zn := range p.ZoneNames {
		zones = append(zones, strconv.Quote(zn))
	}
	return fmt.Sprintf("%s\nsubcode=%d,%s start_index=%d\nzone_names:\n%s",
		&p.Header,
		p.Subcode, subcode, p.StartIndex, strings.Join(zones, "\n"),
	)
}

func (p *GDZLRspPacket) WriteTo(w io.Writer) (int64, error) {
	for _, zn := range p.ZoneNames {
		if len(zn) > 127 {
			return 0, fmt.Errorf("zone name %q too long", zn)
		}
	}

	a := accio.NewAccWriter(w)
	a.WriteTo(&p.Header)
	a.Write16(uint16(p.Subcode))
	a.Write16(uint16(p.StartIndex))
	if p.StartIndex == -1 {
		return a.State()
	}
	for _, zn := range p.ZoneNames {
		// The spec is not clear what format these take, and Apple's example
		// implementation always returns -1 (not supported), and I have no
		// packet captures of this subcode.
		// I'm guessing they're Pascal-style (length-prefixed) since that's used
		// in the ZI-Rsp long tuples as well as throughout all the ancient Mac
		// code.
		a.WritePString(zn)
	}
	return a.State()
}

func parseGDZLRspPacket(p []byte) (*GDZLRspPacket, error) {
	if len(p) < 2 {
		return nil, fmt.Errorf("insufficient input length %d for GDZL-Rsp packet", len(p))
	}
	gdzl := &GDZLRspPacket{
		Subcode:    SubcodeGetDomainZoneList,
		StartIndex: int16(binary.BigEndian.Uint16(p[:2])),
	}
	if gdzl.StartIndex == -1 {
		return gdzl, nil
	}
	// See comment in GDZLRspPacket.WriteTo about the assumption here.
	p = p[2:]
	for len(p) > 0 {
		strLen := p[0]
		p = p[1:]
		if len(p) < int(strLen) {
			return nil, fmt.Errorf("insufficient remaining input length %d for zone name with length prefix %d", len(p), strLen)
		}
		gdzl.ZoneNames = append(gdzl.ZoneNames, string(p[:strLen]))
		p = p[strLen:]
	}

	return gdzl, nil
}

type GZNReqPacket struct {
	Header
	Subcode
	ZoneName string
}

func (p *GZNReqPacket) String() string {
	subcode := "invalid!"
	if p.Subcode == SubcodeGetZonesNet {
		subcode = "GetZonesNet"
	}
	return fmt.Sprintf("%s\nsubcode=%d,%s zone_name=%q",
		&p.Header,
		p.Subcode, subcode, p.ZoneName,
	)
}

func (p *GZNReqPacket) WriteTo(w io.Writer) (int64, error) {
	if len(p.ZoneName) > 127 {
		return 0, fmt.Errorf("zone name %q too long", p.ZoneName)
	}

	a := accio.NewAccWriter(w)
	a.WriteTo(&p.Header)
	a.Write16(uint16(p.Subcode))
	a.WritePString(p.ZoneName)
	return a.State()
}

func parseGZNReqPacket(p []byte) (*GZNReqPacket, error) {
	if len(p) < 1 {
		return nil, fmt.Errorf("insufficient input length %d for GZN-Req packet", len(p))
	}
	strLen := p[0]
	p = p[1:]
	if len(p) < int(strLen) {
		return nil, fmt.Errorf("insufficient remaining input length %d for zone name with length prefix %d", len(p), strLen)
	}
	return &GZNReqPacket{
		Subcode:  SubcodeGetZonesNet,
		ZoneName: string(p[:strLen]),
	}, nil
}

type GZNRspPacket struct {
	Header
	Subcode
	ZoneName     string
	NotSupported bool
	Networks     NetworkTuples
}

func (p *GZNRspPacket) String() string {
	subcode := "invalid!"
	if p.Subcode == SubcodeGetZonesNet {
		subcode = "GetZonesNet"
	}
	return fmt.Sprintf("%s\nsubcode=%d,%s zone_name=%q not_supported=%t\nnetworks:\n%s",
		&p.Header,
		p.Subcode, subcode, p.ZoneName, p.NotSupported, joinStringers(p.Networks, "\n"),
	)
}

func (p *GZNRspPacket) WriteTo(w io.Writer) (int64, error) {
	if len(p.ZoneName) > 127 {
		return 0, fmt.Errorf("zone name %q too long", p.ZoneName)
	}

	a := accio.NewAccWriter(w)
	a.WriteTo(&p.Header)
	a.Write16(uint16(p.Subcode))
	a.Write8(uint8(len(p.ZoneName)))
	if p.NotSupported {
		a.Write16(0xffff) // -1
		return a.State()
	}
	a.WriteTo(p.Networks)
	return a.State()
}

func parseGZNRspPacket(p []byte) (*GZNRspPacket, error) {
	if len(p) < 1 {
		return nil, fmt.Errorf("insufficient input length %d for GZN-Rsp packet", len(p))
	}
	gzn := &GZNRspPacket{
		Subcode: SubcodeGetZonesNet,
	}

	strLen := p[0]
	p = p[1:]
	if len(p) < int(strLen) {
		return nil, fmt.Errorf("insufficient remaining input length %d for zone name with length prefix %d", len(p), strLen)
	}
	gzn.ZoneName = string(p[:strLen])
	p = p[strLen:]

	if len(p) < 2 {
		return nil, fmt.Errorf("insufficient remaining input length %d for GZN-Rsp packet", len(p))
	}
	gzn.NotSupported = p[0] == 0xff && p[1] == 0xff
	if gzn.NotSupported {
		return gzn, nil
	}

	ns, err := parseNetworkTuples(p)
	if err != nil {
		return nil, err
	}
	gzn.Networks = ns
	return gzn, nil
}

type ZoneTuples []ZoneTuple

type ZoneTuple struct {
	Network ddp.Network
	Name    string
}

func (zt ZoneTuple) String() string {
	return fmt.Sprintf("(network=%d zone=%q)", zt.Network, zt.Name)
}

func (zs ZoneTuples) WriteTo(w io.Writer) (int64, error) {
	if len(zs) > 65535 {
		return 0, fmt.Errorf("too many zone tuples [%d > 65535]", len(zs))
	}
	for _, zt := range zs {
		if len(zt.Name) > 127 {
			return 0, fmt.Errorf("zone name %q too long", zt.Name)
		}
	}

	a := accio.NewAccWriter(w)
	offsets := make(map[string]uint16)

	for _, zt := range zs {
		a.Write16(uint16(zt.Network))

		if offset, wrote := offsets[zt.Name]; wrote {
			// Write an optimised tuple
			a.Write16(0x8000 | offset)
			continue
		}
		// Long tuple, recording the position for future optimised tuples
		pos, err := a.State()
		if err != nil {
			return pos, err
		}
		// Why pos-2?
		// Offset is relative to the length byte of the first zone name string
		// in the packet. AccWriter started counting from the network number
		// before it, which was 2 bytes.
		offsets[zt.Name] = uint16(pos - 2)
		a.WritePString(zt.Name)
	}

	return a.State()
}

// parseZoneTuples parses zone tuples until the input is exhausted.
func parseZoneTuples(p []byte) (ZoneTuples, error) {
	var zs ZoneTuples
	var fromFirst []byte // the input p, but starting at the length prefix of the first string
	for len(p) > 0 {
		if len(p) < 3 { // need a network number and a string length
			return nil, fmt.Errorf("insufficient remaining input length %d for another zone tuple", len(p))
		}
		var zt ZoneTuple
		zt.Network = ddp.Network(binary.BigEndian.Uint16(p[:2]))
		p = p[2:]
		// The next thing to read is either 1 byte or 2 bytes, depending on the
		// most significant bit...
		if nameLen := p[0]; nameLen&0x80 == 0 {
			// Long tuple - this is a regular Pascal (length-prefixed) string
			if fromFirst == nil {
				// This is the first such string, save the current state of p
				fromFirst = p
			}
			p = p[1:]
			if len(p) < int(nameLen) {
				return nil, fmt.Errorf("insufficient remaining input length %d for zone name of length %d", len(p), nameLen)
			}
			zt.Name = string(p[:nameLen])
			p = p[nameLen:]
		} else {
			// Optimised tuple - the remaining 15 bits are
			// "an offset from the length byte of the first zone name in the
			// packet’s data field to the actual location of the zone name
			// length and the zone name"
			if len(p) < 2 {
				return nil, fmt.Errorf("insufficient remaining input length %d for offset", len(p))
			}
			offset := binary.BigEndian.Uint16(p[:2])
			offset &^= 0x8000
			p = p[2:]
			if int(offset) >= len(fromFirst) {
				return nil, fmt.Errorf("optimized zone tuple offset %d out of range", offset)
			}
			nameLen := fromFirst[offset]
			if len(fromFirst[offset+1:]) < int(nameLen) {
				return nil, fmt.Errorf("insufficient remaining input length %d for zone name of length %d", len(p), nameLen)
			}
			zt.Name = string(fromFirst[offset+1:][:nameLen])
		}

		zs = append(zs, zt)
	}
	return zs, nil
}
