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

package aurp

import (
	"bytes"
	"net"
	"testing"

	"github.com/google/go-cmp/cmp"
)

func TestPacketRoundTrip(t *testing.T) {
	packets := []Packet{
		// ZI-Rsp non-extended with optimised tuples
		&ZIRspPacket{
			DestinationDI: IPDomainIdentifier(net.ParseIP("192.0.2.2").To4()),
			SourceDI:      IPDomainIdentifier(net.ParseIP("192.0.2.1").To4()),
			Version:       1,
			PacketType:    PacketTypeRouting,
			ConnectionID:  0x67,
			Sequence:      0,
			CommandCode:   CmdCodeZoneRsp,
			Subcode:       SubcodeZoneInfoNonExt,
			Count:         4,
			Tuples: ZoneTuples{
				{Network: 0x64, Name: "The Twilight Zone"},
				{Network: 0x65, Name: "The Twilight Zone"},
				{Network: 0xc8, Name: "The Fright Zone"},
				{Network: 0xc9, Name: "The Fright Zone"},
			},
		},
		// ZI-Rsp extended
		&ZIRspPacket{
			DestinationDI: IPDomainIdentifier(net.ParseIP("192.0.2.2").To4()),
			SourceDI:      IPDomainIdentifier(net.ParseIP("192.0.2.1").To4()),
			Version:       1,
			PacketType:    PacketTypeRouting,
			ConnectionID:  0x67,
			Sequence:      0,
			CommandCode:   CmdCodeZoneRsp,
			Subcode:       SubcodeZoneInfoExt,
			Count:         7,
			Tuples: ZoneTuples{
				{Network: 0x64, Name: "The Twilight Zone"},
				{Network: 0x65, Name: "The Fright Zone"},
				{Network: 0x66, Name: "The Friend Zone"},
				{Network: 0x67, Name: "The Enemy Zone"},
				{Network: 0x68, Name: "Danger Zone"},
				{Network: 0x69, Name: "TimeZone"},
				{Network: 0x6a, Name: "A DARK ZONE"},
			},
		},
	}

	for _, in := range packets {
		var b bytes.Buffer
		if _, err := in.WriteTo(&b); err != nil {
			t.Errorf("(%T).WriteTo(*bytes.Buffer) error = %v", in, err)
		}

		_, out, err := ParsePacket(b.Bytes())
		if err != nil {
			t.Errorf("ParsePacket(b.Bytes()) error = %v", err)
			t.Logf("%x", b.Bytes())
			t.Logf("%q", b.Bytes())
		}

		if diff := cmp.Diff(in, out); diff != "" {
			t.Errorf("round-trip packet diff (-in +out)\n%s", diff)
		}
	}
}
