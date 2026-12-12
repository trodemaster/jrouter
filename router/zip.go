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
	"fmt"

	"drjosh.dev/jrouter/atalk"
	"drjosh.dev/jrouter/atalk/atp"
	"drjosh.dev/jrouter/atalk/ddp"
	"drjosh.dev/jrouter/atalk/zip"
	"drjosh.dev/jrouter/router/rtab"
	"github.com/sfiera/multitalk/pkg/ethernet"
)

func (port *EtherTalkPort) HandleZIP(ctx context.Context, ddpIn *ddp.ExtPacket) error {
	switch ddpIn.Proto {
	case ddp.ProtoATP:
		return port.handleZIPATP(ctx, ddpIn)

	case ddp.ProtoZIP:
		return port.handleZIPZIP(ctx, ddpIn)

	default:
		return fmt.Errorf("invalid DDP type %d on socket 6", ddpIn.Proto)
	}
}

func (port *EtherTalkPort) handleZIPZIP(ctx context.Context, ddpIn *ddp.ExtPacket) error {
	zipIn, err := zip.UnmarshalPacket(ddpIn.Data)
	if err != nil {
		return err
	}

	switch zipIn := zipIn.(type) {
	case *zip.QueryPacket:
		return port.handleZIPQuery(ctx, ddpIn, zipIn)

	case *zip.ReplyPacket:
		return port.handleZIPReply(ctx, ddpIn, zipIn)

	case *zip.GetNetInfoPacket:
		return port.handleZIPGetNetInfo(ctx, ddpIn, zipIn)

	default:
		return fmt.Errorf("TODO: handle type %T", zipIn)
	}
}

func (port *EtherTalkPort) handleZIPQuery(ctx context.Context, ddpIn *ddp.ExtPacket, zipIn *zip.QueryPacket) error {
	port.logger.Debug("ZIP: Got Query for networks", "networks", zipIn.Networks)
	zoneInfo := port.router.RouteTable.ZonesForNetworks(zipIn.Networks)

	sendReply := func(resp *zip.ReplyPacket) error {
		respRaw, err := resp.Marshal()
		if err != nil {
			return fmt.Errorf("couldn't marshal %T: %w", resp, err)
		}
		ddpOut := &ddp.ExtPacket{
			Checksum:  ddpIn.Checksum,
			DstNet:    ddpIn.SrcNet,
			DstNode:   ddpIn.SrcNode,
			DstSocket: ddpIn.SrcSocket,
			SrcNet:    port.myAddr.Network,
			SrcNode:   port.myAddr.Node,
			SrcSocket: ddp.SocketZIP,
			Proto:     ddp.ProtoZIP,
			Data:      respRaw,
		}
		return port.Send(ctx, ddpOut)
	}

	// Inside AppleTalk SE, pp 8-11:
	//
	// "Replies (but not Extended Replies) can contain any number of
	// zones lists, as long as the zones list for each network is
	// entirely contained in the Reply packet."
	//
	// and
	//
	// "The zones list for a given network must be contiguous in the
	// packet, with each zone name in that list preceded by the first
	// network number in the range of the requested network."
	size := 2
	for _, zl := range zoneInfo {
		for _, z := range zl {
			size += 3 + len(z) // Network number, length byte, string
		}
	}

	if size <= ddp.MaxDataSize {
		// Send one non-extended reply packet with all the data
		port.logger.Debug("ZIP: Replying with non-extended Reply", "zoneInfo", zoneInfo)
		var tuples []zip.ZoneTuple
		for n, zs := range zoneInfo {
			for _, z := range zs {
				tuples = append(tuples, zip.ZoneTuple{
					Network: n,
					Name:    z,
				})
			}
		}
		return sendReply(&zip.ReplyPacket{
			Extended: false,
			// "Replies contain the number of zones lists indicated in
			// the Reply header."
			Count:  uint8(len(zoneInfo)),
			Tuples: tuples,
		})
	}

	// Send Extended Reply packets, 1 or more for each network.
	//
	// "Extended Replies can contain only one zones list."
	for nn, zl := range zoneInfo {
		rem := zl // rem: remaining zone names to send for this network
		for len(rem) > 0 {
			size := 2
			var tuples []zip.ZoneTuple
			for _, z := range rem {
				size += 3 + len(z)
				if size > ddp.MaxDataSize {
					break
				}
				tuples = append(tuples, zip.ZoneTuple{
					Network: nn,
					Name:    z,
				})
			}
			rem = rem[len(tuples):]

			port.logger.Debug("ZIP: Replying with Extended Reply", "tuples", tuples)
			err := sendReply(&zip.ReplyPacket{
				Extended: true,
				// "The network count in the header indicates, not the
				// number of zones names in the packet, but the number
				// of zone names in the entire zones list for the
				// requested network, which may span more than one
				// packet."
				Count:  uint8(len(zl)),
				Tuples: tuples,
			})
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func (port *EtherTalkPort) handleZIPReply(ctx context.Context, ddpIn *ddp.ExtPacket, zipIn *zip.ReplyPacket) error {
	port.logger.Debug("ZIP: Got Reply", "extended", zipIn.Extended, "count", zipIn.Count, "tuples", zipIn.Tuples)
	peer := EtherTalkPeer{
		Port:     port,
		PeerAddr: ddp.Addr{Network: ddpIn.SrcNet, Node: ddpIn.SrcNode},
	}

	// Obtain an accumulator for the zone information.
	acc := port.ziAccumulators[peer.PeerAddr]
	if acc == nil {
		acc = rtab.NewZIAccumulator(int(zipIn.Count))
		port.ziAccumulators[peer.PeerAddr] = acc
	}
	// Add the zone tuples to the accumulator.
	acc.Add(zipIn.Tuples)

	// If it's a non-extended reply, we can assume the zone lists are complete,
	// or at least ready for processing:
	// "Replies (but not Extended Replies) can contain any number of zones
	// lists, as long as the zones list for each network is entirely contained
	// in the Reply packet."
	//
	// OTOH if it's an extended packet, we need a complete collection first.
	if zipIn.Extended && !acc.Done() {
		return nil
	}

	// Integrate new zone information into route table.
	for n, zs := range acc.All {
		port.router.RouteTable.SetZones(ctx, peer, n, zs)
	}

	// We're done with the accumulator
	delete(port.ziAccumulators, peer.PeerAddr)
	return nil
}

func (port *EtherTalkPort) handleZIPGetNetInfo(ctx context.Context, ddpIn *ddp.ExtPacket, zipIn *zip.GetNetInfoPacket) error {
	port.logger.Debug("ZIP: Got GetNetInfo", "zone", zipIn.ZoneName, "router-mode", port.routerMode)

	// Only a seed router answers GetNetInfo. A soft-seed port that learned
	// its network from another seed router, or a non-seed port, stays quiet.
	if !port.IsSeedRouter() {
		port.logger.Debug("ZIP: Ignoring GetNetInfo request (not a seed router)")
		return nil
	}

	// The request is zoneValid if the zone name is available on this network.
	zoneValid := port.availableZones.Contains(zipIn.ZoneName)

	// The multicast address we return depends on the validity of the zone
	// name.
	var mcastAddr ethernet.Addr
	if zoneValid {
		mcastAddr = atalk.MulticastAddr(zipIn.ZoneName)
	} else {
		mcastAddr = atalk.MulticastAddr(port.defaultZoneName)
	}

	resp := &zip.GetNetInfoReplyPacket{
		ZoneInvalid:   !zoneValid,
		UseBroadcast:  false,
		OnlyOneZone:   port.availableZones.Len() == 1,
		NetStart:      port.netStart,
		NetEnd:        port.netEnd,
		ZoneName:      zipIn.ZoneName, // has to match request
		MulticastAddr: mcastAddr,
	}
	// The default zone name is only returned if the requested zone name is
	// invalid.
	if !zoneValid {
		resp.DefaultZoneName = port.defaultZoneName
	}
	port.logger.Debug("ZIP: Replying with GetNetInfo-Reply", "response-data", resp)

	respRaw, err := resp.Marshal()
	if err != nil {
		return fmt.Errorf("couldn't marshal %T: %w", resp, err)
	}

	// "In cases where a node's provisional address is
	// invalid, routers will not be able to respond to
	// the node in a directed manner. An address is
	// invalid if the network number is neither in the
	// startup range nor in the network number range
	// assigned to the node's network. In these cases,
	// if the request was sent via a broadcast, the
	// routers should respond with a broadcast."
	ddpOut := &ddp.ExtPacket{
		Checksum:  ddpIn.Checksum,
		DstNet:    ddpIn.SrcNet,
		DstNode:   ddpIn.SrcNode,
		DstSocket: ddpIn.SrcSocket,
		SrcNet:    port.myAddr.Network,
		SrcNode:   port.myAddr.Node,
		SrcSocket: ddp.SocketZIP,
		Proto:     ddp.ProtoZIP,
		Data:      respRaw,
	}
	// If it arrived as a broadcast, send the reply as a broadcast.
	if ddpIn.DstNet == ddp.NetworkLocal {
		ddpOut.DstNet = ddp.NetworkLocal
	}
	if ddpIn.DstNode == ddp.NodeBroadcast {
		ddpOut.DstNode = ddp.NodeBroadcast
	}
	return port.Send(ctx, ddpOut)
}

func (port *EtherTalkPort) handleZIPATP(ctx context.Context, ddpIn *ddp.ExtPacket) error {
	atpkt, err := atp.UnmarshalPacket(ddpIn.Data)
	if err != nil {
		return err
	}
	switch atpkt := atpkt.(type) {
	case *atp.TReq:
		return port.handleZIPTReq(ctx, ddpIn, atpkt)

	case *atp.TResp:
		return fmt.Errorf("TODO: support handling ZIP ATP replies?")

	default:
		return fmt.Errorf("unsupported ATP packet type %T for ZIP", atpkt)
	}
}

func (port *EtherTalkPort) handleZIPTReq(ctx context.Context, ddpIn *ddp.ExtPacket, atpIn *atp.TReq) error {
	gzl, err := zip.UnmarshalTReq(atpIn)
	if err != nil {
		return err
	}
	if gzl.StartIndex == 0 {
		return fmt.Errorf("ZIP ATP: received request with StartIndex = 0 (invalid)")
	}

	resp := &zip.GetZonesReplyPacket{
		TID:      gzl.TID,
		LastFlag: true,
	}

	switch gzl.Function {
	case zip.FunctionGetZoneList:
		resp.Zones = port.router.RouteTable.AllZoneNames(ctx)

	case zip.FunctionGetLocalZones:
		resp.Zones = port.availableZones.ToSlice()

	case zip.FunctionGetMyZone:
		// Note: This shouldn't happen on extended networks (e.g. EtherTalk)
		resp.Zones = []string{port.defaultZoneName}
	}

	// Inside AppleTalk SE, pp 8-8
	if int(gzl.StartIndex) > len(resp.Zones) {
		// "Note: A 0-byte response will be returned by a router if the
		// index specified in the request is greater than the index of
		// the last zone in the list (and the user bytes field will
		// indicate no more zones)."
		resp.Zones = nil
	} else {
		// Trim the zones list
		// "zone names in the router are assumed to be numbered starting
		// with 1"
		// and note we checked for 0 above
		resp.Zones = resp.Zones[gzl.StartIndex-1:]
		size := 0
		for i, z := range resp.Zones {
			size += 1 + len(z) // length prefix plus string
			if size > atp.MaxDataSize {
				resp.LastFlag = false
				resp.Zones = resp.Zones[:i]
				break
			}
		}
	}

	respATP, err := resp.MarshalTResp()
	if err != nil {
		return err
	}
	ddpBody, err := respATP.Marshal()
	if err != nil {
		return err
	}
	ddpOut := &ddp.ExtPacket{
		Checksum:  ddpIn.Checksum,
		DstNet:    ddpIn.SrcNet,
		DstNode:   ddpIn.SrcNode,
		DstSocket: ddpIn.SrcSocket,
		SrcNet:    port.myAddr.Network,
		SrcNode:   port.myAddr.Node,
		SrcSocket: ddp.SocketZIP,
		Proto:     ddp.ProtoATP,
		Data:      ddpBody,
	}

	return port.Send(ctx, ddpOut)
}
