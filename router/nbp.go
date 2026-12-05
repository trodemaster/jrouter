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

	"drjosh.dev/jrouter/atalk/ddp"
	"drjosh.dev/jrouter/atalk/nbp"
	"drjosh.dev/jrouter/meta"
)

func (port *EtherTalkPort) HandleNBP(ctx context.Context, ddpIn *ddp.ExtPacket) error {
	if ddpIn.Proto != ddp.ProtoNBP {
		return fmt.Errorf("invalid DDP type %d on socket 2", ddpIn.Proto)
	}

	nbpIn, err := nbp.Unmarshal(ddpIn.Data)
	if err != nil {
		return fmt.Errorf("invalid packet: %w", err)
	}

	port.logger.Debug(fmt.Sprintf("NBP: Got %v id %d with tuples %v", nbpIn.Function, nbpIn.NBPID, nbpIn.Tuples))

	switch nbpIn.Function {
	case nbp.FunctionLkUp:
		// when in AppleTalk, do as Apple Internet Router does...
		ddpOut, err := port.helloWorldThisIsMe(nbpIn.NBPID, &nbpIn.Tuples[0])
		if err != nil || ddpOut == nil {
			return err
		}
		port.logger.Debug("NBP: Replying to LkUp with LkUp-Reply for myself")
		return port.Send(ctx, ddpOut)

	case nbp.FunctionFwdReq:
		return port.router.handleNBPFwdReq(ctx, ddpIn, nbpIn)

	case nbp.FunctionBrRq:
		return port.handleNBPBrRq(ctx, ddpIn, nbpIn)

	default:
		return fmt.Errorf("TODO: handle function %v", nbpIn.Function)
	}
}

func (port *EtherTalkPort) handleNBPBrRq(ctx context.Context, ddpIn *ddp.ExtPacket, nbpIn *nbp.Packet) error {
	// A BrRq was addressed to us. The sender (on a local network) is aware that
	// the network is extended and routed, and instead of broadcasting a LkUp
	// itself, is asking us to do it.

	// There must be 1!
	tuple := &nbpIn.Tuples[0]

	// This logic would be required on a non-extended network:
	// if tuple.Zone == "" || tuple.Zone == "*" {
	// 	tuple.Zone = port.DefaultZoneName
	// }

	routes := port.router.RouteTable.RoutesForZone(ctx, tuple.Zone)

	for _, route := range routes {

		if etPort, isETPort := route.Target.(*EtherTalkPort); isETPort {
			// If it's for a local zone, translate it to a LkUp and broadcast
			// out the corresponding EtherTalk port.
			// "Note: On an internet, nodes on extended networks performing lookups in
			// their own zone must replace a zone name of asterisk (*) with their actual
			// zone name before sending the packet to A-ROUTER. All nodes performing
			// lookups in their own zone will receive LkUp packets from themselves
			// (actually sent by a router). The node's NBP process should expect to
			// receive these packets and must reply to them."
			nbpIn.Function = nbp.FunctionLkUp
			nbpRaw, err := nbpIn.Marshal()
			if err != nil {
				return fmt.Errorf("couldn't marshal LkUp: %v", err)
			}

			ddpOut := &ddp.ExtPacket{
				Checksum:  ddpIn.Checksum,
				SrcNet:    port.myAddr.Network,
				SrcNode:   port.myAddr.Node,
				SrcSocket: ddp.SocketNBP,
				DstNet:    ddp.NetworkLocal,
				DstNode:   ddp.NodeBroadcast,
				DstSocket: ddp.SocketNBP,
				Proto:     ddp.ProtoNBP,
				Data:      nbpRaw,
			}

			port.logger.Debug("NBP: zone multicasting LkUp", "tuple", tuple)
			if err := etPort.ZoneMulticast(tuple.Zone, ddpOut); err != nil {
				return err
			}

			// But also...if we match the query, reply as though it was a LkUp
			// This uses the *input* port information.
			ddpOut2, err := port.helloWorldThisIsMe(nbpIn.NBPID, tuple)
			if err != nil {
				return err
			}
			if ddpOut2 == nil {
				continue
			}
			ddpOut2.Checksum = ddpIn.Checksum
			port.logger.Debug("NBP: Replying to BrRq directly with LkUp-Reply for myself")
			// Can reply to this BrRq on the same port we got it, because it
			// wasn't routed
			if err := port.Send(ctx, ddpOut2); err != nil {
				return err
			}

			continue
		}

		// The zone table row is *not* for a local network.
		// Translate it into a FwdReq and route that to the routers that do have
		// that zone as a local network.
		nbpIn.Function = nbp.FunctionFwdReq
		nbpRaw, err := nbpIn.Marshal()
		if err != nil {
			return fmt.Errorf("couldn't marshal FwdReq: %v", err)
		}

		ddpOut := &ddp.ExtPacket{
			Checksum:  ddpIn.Checksum,
			SrcNet:    ddpIn.SrcNet,
			SrcNode:   ddpIn.SrcNode,
			SrcSocket: ddpIn.SrcSocket,
			DstNet:    route.NetStart(),
			DstNode:   ddp.NodeAnyRouter,
			DstSocket: ddp.SocketNBP,
			Proto:     ddp.ProtoNBP,
			Data:      nbpRaw,
		}

		if err := port.router.Output(ctx, ddpOut); err != nil {
			return err
		}
	}
	return nil
}

func (rtr *Router) handleNBPFwdReq(ctx context.Context, ddpIn *ddp.ExtPacket, nbpIn *nbp.Packet) error {
	// A FwdReq was addressed to us. That means a remote router thinks the
	// zone is available on one or more of our local networks.

	// There must be 1!
	tuple := &nbpIn.Tuples[0]

	for _, outPort := range rtr.Ports {
		if !outPort.availableZones.Contains(tuple.Zone) {
			continue
		}
		rtr.Logger.Debug("NBP: Converting FwdReq to LkUp", "tuple", tuple)

		// Convert it to a LkUp and broadcast on the corresponding port
		nbpIn.Function = nbp.FunctionLkUp
		nbpRaw, err := nbpIn.Marshal()
		if err != nil {
			return fmt.Errorf("couldn't marshal LkUp: %v", err)
		}

		// Inside AppleTalk SE, pp 8-20:
		// "If the destination network is extended, however, the router must also
		// change the destination network number to $0000, so that the packet is
		// received by all nodes on the network (within the correct zone multicast
		// address)."
		// Reuse the same structure, since most of the fields are the same.
		ddpOut := ddpIn
		ddpOut.DstNet = ddp.NetworkLocal
		ddpOut.DstNode = ddp.NodeBroadcast
		ddpOut.Data = nbpRaw

		if err := outPort.ZoneMulticast(tuple.Zone, ddpIn); err != nil {
			return err
		}

		// But also... if it matches us, reply directly with a LkUp-Reply of our own
		ddpOut2, err := outPort.helloWorldThisIsMe(nbpIn.NBPID, tuple)
		if err != nil || ddpOut2 == nil {
			return err
		}
		ddpOut2.Checksum = ddpIn.Checksum

		if err := rtr.Output(ctx, ddpOut2); err != nil {
			return err
		}
	}
	return nil
}

// Returns an NBP LkUp-Reply for the router itself, with the address from this port.
func (port *EtherTalkPort) helloWorldThisIsMe(nbpID uint8, tuple *nbp.Tuple) (*ddp.ExtPacket, error) {
	if tuple.Object != meta.NameVersion && tuple.Object != "=" {
		return nil, nil
	}
	if tuple.Type != "AppleRouter" && tuple.Type != "=" {
		return nil, nil
	}
	if tuple.Zone != port.defaultZoneName && tuple.Zone != "*" && tuple.Zone != "" {
		return nil, nil
	}
	nbpOut := &nbp.Packet{
		Function: nbp.FunctionLkUpReply,
		NBPID:    nbpID,
		Tuples: []nbp.Tuple{
			{
				Network:    port.myAddr.Network,
				Node:       port.myAddr.Node,
				Socket:     253,
				Enumerator: 0,
				Object:     meta.NameVersion,
				Type:       "AppleRouter",
				Zone:       port.defaultZoneName,
			},
		},
	}
	respRaw, err := nbpOut.Marshal()
	if err != nil {
		return nil, fmt.Errorf("couldn't marshal LkUp-Reply: %v", err)
	}

	// Inside AppleTalk SE, pp 7-16:
	// "In BrRq, FwdReq, and LkUp packets, which carry only a single tuple, the
	// address field contains the internet address of the requester, allowing
	// the responder to address the LkUp-Reply datagram."
	// Inside AppleTalk SE, pp 8-20:
	// "Note: NBP is defined so that the router's NBP process does not
	// participate in the NBP response process; the response is sent directly to
	// the original requester through DDP. It is important that the original
	// requester's field be obtained from the address field of the NBP tuple."
	return &ddp.ExtPacket{
		DstNet:    tuple.Network,
		DstNode:   tuple.Node,
		DstSocket: tuple.Socket,
		SrcNet:    port.myAddr.Network,
		SrcNode:   port.myAddr.Node,
		SrcSocket: ddp.SocketNBP,
		Proto:     ddp.ProtoNBP,
		Data:      respRaw,
	}, nil
}
