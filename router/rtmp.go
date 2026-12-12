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
	"time"

	"drjosh.dev/jrouter/atalk/ddp"
	"drjosh.dev/jrouter/atalk/rtmp"
	"drjosh.dev/jrouter/atalk/zip"
	"drjosh.dev/jrouter/status"
	"github.com/sfiera/multitalk/pkg/ethertalk"
)

// RTMPMachine implements RTMP on an AppleTalk network attached to the router.
func (port *EtherTalkPort) HandleRTMP(ctx context.Context, ddpIn *ddp.ExtPacket) error {
	switch ddpIn.Proto {
	case ddp.ProtoRTMPReq:
		// I can answer RTMP requests!
		req, err := rtmp.UnmarshalRequestPacket(ddpIn.Data)
		if err != nil {
			return fmt.Errorf("unmarshal Request packet: %w", err)
		}

		switch req.Function {
		case rtmp.FunctionRequest:
			// Respond with RTMP Response
			respPkt := &rtmp.ResponsePacket{
				SenderAddr: port.myAddr,
				Extended:   true,
				RangeStart: port.netStart,
				RangeEnd:   port.netEnd,
			}
			respPktRaw, err := respPkt.Marshal()
			if err != nil {
				return fmt.Errorf("marshal RTMP Response packet: %w", err)
			}
			ddpOut := &ddp.ExtPacket{
				Checksum:  ddpIn.Checksum,
				DstNet:    ddpIn.SrcNet,
				DstNode:   ddpIn.SrcNode,
				DstSocket: ddp.SocketRTMP,
				SrcNet:    port.myAddr.Network,
				SrcNode:   port.myAddr.Node,
				SrcSocket: ddp.SocketRTMP,
				Proto:     ddp.ProtoRTMPResp,
				Data:      respPktRaw,
			}

			if err := port.router.Output(ctx, ddpOut); err != nil {
				return fmt.Errorf("send Response: %w", err)
			}

		case rtmp.FunctionRDRSplitHorizon, rtmp.FunctionRDRComplete:
			// Like the Data broadcast, but solicited by a request (RDR).
			splitHorizon := req.Function == rtmp.FunctionRDRSplitHorizon
			for _, dataPkt := range port.rtmpDataPackets(ctx, splitHorizon) {
				dataPktRaw, err := dataPkt.Marshal()
				if err != nil {
					return fmt.Errorf("marshal RTMP Data packet: %w", err)
				}

				ddpOut := &ddp.ExtPacket{
					Checksum:  ddpIn.Checksum,
					DstNet:    ddpIn.SrcNet,
					DstNode:   ddpIn.SrcNode,
					DstSocket: ddp.SocketRTMP,
					SrcNet:    port.myAddr.Network,
					SrcNode:   port.myAddr.Node,
					SrcSocket: ddp.SocketRTMP,
					Proto:     ddp.ProtoRTMPResp,
					Data:      dataPktRaw,
				}

				if err := port.router.Output(ctx, ddpOut); err != nil {
					return fmt.Errorf("send Data: %w", err)
				}
			}

		case rtmp.FunctionLoopProbe:
			return fmt.Errorf("TODO: handle Loop Probes")
		}

	case ddp.ProtoRTMPResp:
		// It's a peer router on the AppleTalk network!
		port.logger.Debug("RTMP: Got Response or Data")
		dataPkt, err := rtmp.UnmarshalDataPacket(ddpIn.Data)
		if err != nil {
			return fmt.Errorf("unmarshal RTMP Data packet: %w", err)
		}
		peer := EtherTalkPeer{
			Port:     port,
			PeerAddr: dataPkt.RouterAddr,
		}

		var noZones []ddp.Network
		for _, nt := range dataPkt.NetworkTuples {
			// Tuples at or beyond the maximum distance mean "unreachable"
			// (e.g. distance 31 = notify-neighbor, which atalkd sends to poison
			// routes it learned from us). UpsertRoute rejects them, which would
			// abandon the rest of the packet, so skip them instead.
			if nt.Distance+1 > ddp.MaxRouteDistance {
				port.logger.Debug("RTMP: Skipping unreachable tuple",
					"net-start", nt.RangeStart, "net-end", nt.RangeEnd, "distance", nt.Distance)
				continue
			}
			route, err := port.router.RouteTable.UpsertRoute(
				ctx,
				peer,
				nt.Extended,
				nt.RangeStart,
				nt.RangeEnd,
				nt.Distance+1,
			)
			if err != nil {
				return fmt.Errorf("upsert EtherTalk route: %v", err)
			}
			if route.ZoneCount() == 0 {
				noZones = append(noZones, route.NetStart())
			}
		}
		if len(noZones) > 0 {
			// Send a ZIP Query for all networks we don't have zone names for.
			// TODO: split networks to fit in multiple packets as needed
			qryPkt, err := (&zip.QueryPacket{Networks: noZones}).Marshal()
			if err != nil {
				return fmt.Errorf("marshal ZIP Query packet: %w", err)
			}
			ddpOut := &ddp.ExtPacket{
				Checksum:  ddpIn.Checksum,
				SrcNet:    port.myAddr.Network,
				SrcNode:   port.myAddr.Node,
				SrcSocket: ddp.SocketZIP,
				DstNet:    ddpIn.SrcNet,
				DstNode:   ddpIn.SrcNode,
				DstSocket: ddp.SocketZIP,
				Proto:     ddp.ProtoZIP,
				Data:      qryPkt,
			}

			if err := port.Send(ctx, ddpOut); err != nil {
				return fmt.Errorf("sending ZIP Query: %w", err)
			}
		}

	default:
		return fmt.Errorf("invalid DDP type %d on socket 1", ddpIn.Proto)
	}

	return nil
}

// RunRTMP makes periodic RTMP Data broadcasts on this port. It waits until the
// port is ready (the DDP address is assigned / no longer tentative).
func (port *EtherTalkPort) RunRTMP(ctx context.Context) (err error) {
	ctx, setStatus, _ := status.AddSimpleItem(ctx, fmt.Sprintf("RTMP on %s", port.device))
	defer func() {
		setStatus(fmt.Sprintf("Run loop stopped! Return: %v", err))
	}()

	setStatus("Awaiting DDP address assignment")

	// Await the port becoming ready before doing anything
	select {
	case <-port.readyCh:
		// continue below
	case <-ctx.Done():
		return ctx.Err()
	}

	setStatus("Starting broadcast loop")

	first := make(chan struct{}, 1)
	first <- struct{}{}

	bcastTicker := time.Tick(10 * time.Second)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()

		case <-bcastTicker:
			// continue below
		case <-first:
			// continue below
		}
		setStatus("Broadcasting RTMP Data")
		if err := port.broadcastRTMPData(ctx); err != nil {
			setStatus(fmt.Sprintf("Couldn't broadcast Data: %v", err))
			port.logger.Error("RTMP: Couldn't broadcast Data", "error", err)
		}
	}
}

func (port *EtherTalkPort) broadcastRTMPData(ctx context.Context) error {
	for _, dataPkt := range port.rtmpDataPackets(ctx, true) {
		dataPktRaw, err := dataPkt.Marshal()
		if err != nil {
			return fmt.Errorf("marshal Data packet: %v", err)
		}

		ddpPkt := &ddp.ExtPacket{
			DstNet:    ddp.NetworkLocal,
			DstNode:   ddp.NodeBroadcast,
			DstSocket: ddp.SocketRTMP,
			SrcNet:    port.myAddr.Network,
			SrcNode:   port.myAddr.Node,
			SrcSocket: ddp.SocketRTMP,
			Proto:     ddp.ProtoRTMPResp,
			Data:      dataPktRaw,
		}

		if err := port.send(ethertalk.AppleTalkBroadcast, ddpPkt); err != nil {
			return err
		}
	}
	return nil
}

func (port *EtherTalkPort) rtmpDataPackets(ctx context.Context, splitHorizon bool) []*rtmp.DataPacket {
	// Build up a slice of routing tuples.
	var tuples []rtmp.NetworkTuple
	for _, r := range port.router.RouteTable.BestRoutes(ctx) {
		if r.Target == port {
			// If the route is actually a direct connection to this port,
			// don't include it.
			// (It's manually set as the first tuple anyway.)
			continue
		}
		etPeer, _ := r.Target.(EtherTalkPeer)
		if splitHorizon && etPeer.Port == port {
			// If the route is through a peer accessible on this port, don't
			// include it.
			continue
		}
		tuples = append(tuples, r.RTMPNetworkTuple())
	}
	// "The first tuple in RTMP Data packets sent on extended
	// networks ... indicates the network number range assigned
	// to that network."
	// TODO: support non-extended local networks (LocalTalk)
	first := rtmp.NetworkTuple{
		Extended:   true,
		RangeStart: port.netStart,
		RangeEnd:   port.netEnd,
		Distance:   0,
	}

	var packets []*rtmp.DataPacket
	rem := tuples
	for len(rem) > 0 {
		chunk := []rtmp.NetworkTuple{first}

		size := 10 // router network + 1 + router node ID + first tuple
		for _, nt := range rem {
			size += nt.Size()
			if size > ddp.MaxDataSize {
				break
			}
			chunk = append(chunk, nt)
		}
		rem = rem[len(chunk)-1:]

		packets = append(packets, &rtmp.DataPacket{
			RouterAddr:    port.myAddr,
			Extended:      true,
			NetworkTuples: chunk,
		})
	}
	return packets
}
