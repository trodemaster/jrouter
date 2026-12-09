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

package zip

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"drjosh.dev/jrouter/atalk/ddp"
)

type QueryPacket struct {
	// Function = 1
	// NetworkCount uint8
	Networks []ddp.Network
}

func (p *QueryPacket) Marshal() ([]byte, error) {
	if len(p.Networks) > 255 {
		return nil, fmt.Errorf("too many networks [%d > 255]", len(p.Networks))
	}
	b := bytes.NewBuffer(nil)
	b.WriteByte(FunctionQuery)
	b.WriteByte(byte(len(p.Networks)))
	for _, n := range p.Networks {
		write16(b, n)
	}
	return b.Bytes(), nil
}

func UnmarshalQueryPacket(data []byte) (*QueryPacket, error) {
	if len(data) < 2 {
		return nil, fmt.Errorf("insufficient input length %d for ZIP Query packet", len(data))
	}
	if data[0] != FunctionQuery {
		return nil, fmt.Errorf("not a ZIP Query packet (funciton = %d)", data[0])
	}
	p := &QueryPacket{
		Networks: make([]ddp.Network, 0, data[1]),
	}
	for range data[1] {
		data = data[2:]
		if len(data) < 2 {
			return nil, fmt.Errorf("insufficient remaining input length %d for network number", len(data))
		}
		p.Networks = append(p.Networks, ddp.Network(binary.BigEndian.Uint16(data[:2])))
	}
	return p, nil
}

type ReplyPacket struct {
	// Function = 2 or 8
	Extended bool
	// Count is "Network count" in the packet diagram, but I've called it Count
	// because the meaning of it depends on whether the packet is Non-Extended
	// or Extended.
	// Non-Extended packets contain 1 or more Zone Lists, and Count is the
	// number of Zone Lists. There is 1 Zone List per network. So in this case
	// it is a "network count".
	// An Extended reply packets contains (part of) 1 zone list, and Count is
	// "the number of zone names in the entire zones list for the requested
	// network, which may span more than one packet." This is how we can tell
	// whether or not we have *all* the zone names for a network.
	Count  uint8
	Tuples []ZoneTuple
}

type ZoneTuple struct {
	Network ddp.Network
	Name    string // Pascal
}

func (zt ZoneTuple) String() string {
	return fmt.Sprintf("(network=%d zone=%q)", zt.Network, zt.Name)
}

func (p *ReplyPacket) Marshal() ([]byte, error) {
	nets := make(map[ddp.Network]struct{})
	for _, zt := range p.Tuples {
		nets[zt.Network] = struct{}{}
	}
	if len(nets) == 0 {
		return nil, fmt.Errorf("reply packet is empty")
	}
	if p.Extended {
		if len(nets) != 1 {
			return nil, fmt.Errorf("extended reply must contain exactly 1 network [%d != 1]", len(nets))
		}
	} else {
		if len(nets) > 255 {
			return nil, fmt.Errorf("non-extended reply contains too many networks [%d > 255]", len(nets))
		}
		if len(nets) != int(p.Count) {
			return nil, fmt.Errorf("non-extended reply network count inconsistent with distinct networks in tuples [%d != %d]", len(nets), p.Count)
		}
	}

	b := bytes.NewBuffer(nil)
	if p.Extended {
		b.WriteByte(FunctionExtendedReply)
	} else {
		b.WriteByte(FunctionReply)
	}
	// NB: Count cannot be deduced from len(p.Tuples) at this layer.
	b.WriteByte(p.Count)
	for _, t := range p.Tuples {
		if len(t.Name) > 32 {
			return nil, fmt.Errorf("len(%q) > 32", t.Name)
		}
		write16(b, t.Network)
		b.WriteByte(byte(len(t.Name)))
		b.WriteString(t.Name)
	}
	return b.Bytes(), nil
}

func UnmarshalReplyPacket(data []byte) (*ReplyPacket, error) {
	if len(data) < 2 {
		return nil, fmt.Errorf("insufficient input length %d for ZIP Reply packet", len(data))
	}
	if data[0] != FunctionReply && data[0] != FunctionExtendedReply {
		return nil, fmt.Errorf("not a Reply or an Extended Reply (function = %d)", data[0])
	}
	p := &ReplyPacket{
		Extended: data[0] == FunctionExtendedReply,
		Count:    data[1],
	}
	data = data[2:]
	for len(data) > 0 {
		if len(data) < 3 {
			return nil, fmt.Errorf("insufficient remaining input length %d for zone tuple", len(data))
		}
		network := ddp.Network(binary.BigEndian.Uint16(data[:2]))
		slen := data[2]
		data = data[3:]
		if len(data) < int(slen) {
			return nil, fmt.Errorf("insufficient remaining input length %d for length-%d prefixed string", len(data), slen)
		}
		p.Tuples = append(p.Tuples, ZoneTuple{
			Network: network,
			Name:    string(data[:slen]),
		})
		data = data[slen:]
	}
	return p, nil
}
