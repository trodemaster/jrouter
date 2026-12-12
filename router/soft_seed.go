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

package router

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"

	"drjosh.dev/jrouter/atalk/ddp"
	"drjosh.dev/jrouter/atalk/zip"
	"drjosh.dev/jrouter/internal/set"
	"github.com/google/gopacket/pcap"
	"github.com/sfiera/multitalk/pkg/ethertalk"
)

const (
	// How long to wait for a GetNetInfo reply.
	getNetInfoTimeout = 10 * time.Second

	// Number of GetNetInfo queries to send.
	getNetInfoRetries = 3

	// Pause between queries.
	getNetInfoRetryInterval = 3 * time.Second
)

// SoftSeedResult contains the network information learned from a seed router.
type SoftSeedResult struct {
	NetStart        ddp.Network
	NetEnd          ddp.Network
	ZoneName        string
	DefaultZoneName string
	OnlyOneZone     bool
}

// InitializeSoftSeed asks the segment's seed router for the network
// configuration (ZIP GetNetInfo), applies it to the port, and adds the port to
// the route table. It must run before the port's packet loops and AARP start:
// it reads the pcap handle directly.
//
// In soft-seed mode, if no seed router answers, the port uses its configured
// network and zone and becomes the seed. In non-seed mode that is an error.
func (port *EtherTalkPort) InitializeSoftSeed(ctx context.Context) error {
	port.logger.Info("Soft-seed: Starting network discovery",
		"mode", port.routerMode,
		"configured-zone", port.configuredZone)

	var lastErr error
	for attempt := 1; attempt <= getNetInfoRetries; attempt++ {
		result, err := port.queryNetInfo(ctx)
		if err == nil {
			port.logger.Info("Soft-seed: Received network configuration",
				"net-start", result.NetStart,
				"net-end", result.NetEnd,
				"zone", result.ZoneName,
				"default-zone", result.DefaultZoneName)

			zone := result.ZoneName
			if result.DefaultZoneName != "" {
				// Our requested zone was invalid; the reply carries the
				// network's default zone.
				zone = result.DefaultZoneName
			}
			port.netStart = result.NetStart
			port.netEnd = result.NetEnd
			port.defaultZoneName = zone
			port.availableZones = set.MakeSSet(zone)
			port.networkLearned = true
			return port.addToRouteTable(ctx)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}

		lastErr = err
		port.logger.Warn("Soft-seed: GetNetInfo query failed", "attempt", attempt, "error", err)

		if attempt < getNetInfoRetries {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(getNetInfoRetryInterval):
			}
		}
	}

	if port.routerMode != RouterModeSoftSeed {
		return fmt.Errorf("%s mode: no seed router responded after %d attempts: %w", port.routerMode, getNetInfoRetries, lastErr)
	}

	// Soft-seed: nobody else is seeding, so seed with the configured values
	// (still in place from NewEtherTalkPort).
	port.logger.Warn("Soft-seed: No seed router found, acting as seed",
		"net-start", port.netStart,
		"net-end", port.netEnd,
		"zone", port.defaultZoneName)
	if port.netStart == 0 || port.netEnd == 0 {
		return errors.New("soft-seed fallback requires net_start and net_end to be configured")
	}
	return port.addToRouteTable(ctx)
}

// queryNetInfo broadcasts one GetNetInfo query and waits for a reply.
func (port *EtherTalkPort) queryNetInfo(ctx context.Context) (*SoftSeedResult, error) {
	query, err := marshalGetNetInfoQuery(port.configuredZone)
	if err != nil {
		return nil, err
	}

	// The port has no address yet: source 0.0, sent to the local network
	// broadcast address.
	ddpOut := &ddp.ExtPacket{
		ExtHeaderPart: ddp.ExtHeaderPart{
			DstNet:    ddp.NetworkLocal,
			DstNode:   ddp.NodeBroadcast,
			DstSocket: ddp.SocketZIP,
			SrcSocket: ddp.SocketZIP,
			Proto:     ddp.ProtoZIP,
		},
		Data: query,
	}
	if err := port.send(ethertalk.AppleTalkBroadcast, ddpOut); err != nil {
		return nil, fmt.Errorf("send GetNetInfo: %w", err)
	}
	port.logger.Debug("Soft-seed: Sent GetNetInfo query, waiting for reply")

	deadline := time.Now().Add(getNetInfoTimeout)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		// The handle's read timeout is 100ms, so this loop stays responsive.
		rawPkt, _, err := port.pcapHandle.ReadPacketData()
		if errors.Is(err, pcap.NextErrorTimeoutExpired) {
			continue
		}
		if errors.Is(err, io.EOF) || errors.Is(err, pcap.NextErrorNoMorePackets) {
			return nil, errors.New("pcap handle closed")
		}
		if err != nil {
			return nil, fmt.Errorf("read packet: %w", err)
		}

		ethFrame := new(ethertalk.Packet)
		if err := ethertalk.Unmarshal(rawPkt, ethFrame); err != nil {
			continue
		}
		if ethFrame.Src == port.ethernetAddr || ethFrame.SNAPProto != ethertalk.AppleTalkProto {
			continue
		}

		ddpIn, err := ddp.Unmarshal(ethFrame.Payload, false)
		if err != nil {
			continue
		}
		if ddpIn.Proto != ddp.ProtoZIP || ddpIn.SrcSocket != ddp.SocketZIP {
			continue
		}
		if len(ddpIn.Data) < 1 || ddpIn.Data[0] != zip.FunctionGetNetInfoReply {
			continue
		}

		reply, err := parseGetNetInfoReply(ddpIn.Data)
		if err != nil {
			port.logger.Debug("Soft-seed: Couldn't parse GetNetInfo reply", "error", err)
			continue
		}
		port.logger.Debug("Soft-seed: Received GetNetInfo reply",
			"from", fmt.Sprintf("%d.%d", ddpIn.SrcNet, ddpIn.SrcNode),
			"net-start", reply.NetStart,
			"net-end", reply.NetEnd,
			"zone", reply.ZoneName)
		return reply, nil
	}
	return nil, errors.New("timeout waiting for GetNetInfo reply")
}

// marshalGetNetInfoQuery builds a ZIP GetNetInfo request (Inside AppleTalk
// 8-20): command 5, flags and four reserved bytes (all zero), then the zone
// name as a Pascal string.
func marshalGetNetInfoQuery(zone string) ([]byte, error) {
	if len(zone) > 32 {
		return nil, fmt.Errorf("zone name %q too long (%d > 32)", zone, len(zone))
	}
	b := make([]byte, 7, 7+len(zone))
	b[0] = zip.FunctionGetNetInfo
	b[6] = byte(len(zone))
	return append(b, zone...), nil
}

// parseGetNetInfoReply parses a ZIP GetNetInfo Reply packet (Inside AppleTalk
// 8-21). Zone names longer than 32 bytes are rejected.
func parseGetNetInfoReply(data []byte) (*SoftSeedResult, error) {
	if len(data) < 8 {
		return nil, fmt.Errorf("insufficient length %d for GetNetInfo reply", len(data))
	}

	result := &SoftSeedResult{}

	flags := data[1]
	zoneInvalid := flags&0x80 != 0
	result.OnlyOneZone = flags&0x20 != 0

	result.NetStart = ddp.Network(binary.BigEndian.Uint16(data[2:4]))
	result.NetEnd = ddp.Network(binary.BigEndian.Uint16(data[4:6]))
	if result.NetStart == 0 || result.NetEnd < result.NetStart {
		return nil, fmt.Errorf("invalid network range %d-%d", result.NetStart, result.NetEnd)
	}

	offset := 6
	zoneLen := int(data[offset])
	offset++
	if zoneLen > 32 || offset+zoneLen > len(data) {
		return nil, fmt.Errorf("invalid zone name length: %d", zoneLen)
	}
	result.ZoneName = string(data[offset : offset+zoneLen])
	offset += zoneLen

	// Multicast address: 1 length byte, then 6 bytes.
	if offset >= len(data) {
		return nil, errors.New("packet too short for multicast address")
	}
	multicastLen := int(data[offset])
	offset++
	if multicastLen != 6 || offset+6 > len(data) {
		return nil, fmt.Errorf("invalid multicast address length: %d", multicastLen)
	}
	offset += 6

	// If our zone was invalid, the network's default zone follows.
	if zoneInvalid {
		if offset >= len(data) {
			return nil, errors.New("packet too short for default zone length")
		}
		defaultZoneLen := int(data[offset])
		offset++
		if defaultZoneLen > 32 || offset+defaultZoneLen > len(data) {
			return nil, fmt.Errorf("invalid default zone name length: %d", defaultZoneLen)
		}
		result.DefaultZoneName = string(data[offset : offset+defaultZoneLen])
	}

	return result, nil
}
