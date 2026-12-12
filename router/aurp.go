/*
   Copyright 2025 Josh Deprez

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
	"errors"
	"fmt"
	"log/slog"
	"net"
	"reflect"
	"sync"
	"time"

	"drjosh.dev/jrouter/atalk/ddp"
	"drjosh.dev/jrouter/aurp"
	"drjosh.dev/jrouter/router/aurppeer"
	"drjosh.dev/jrouter/status"
	"github.com/prometheus/client_golang/prometheus"
)

// AURPInput is a packet listening loop on a UDP connection for AURP.
func (r *Router) AURPInput(ctx context.Context, logger *slog.Logger, wg *sync.WaitGroup, udpConn *net.UDPConn) {
	ctx, setStatus, _ := status.AddSimpleItem(ctx, "AURP inbound")
	defer setStatus("Not running!")
	setStatus(fmt.Sprintf("Listening on UDP port %d", r.Config.ListenPort))

	for {
		if ctx.Err() != nil {
			return
		}
		udpConn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
		pktbuf := make([]byte, 4096)
		pktlen, raddr, readErr := udpConn.ReadFromUDP(pktbuf)

		var operr *net.OpError
		if errors.As(readErr, &operr) && operr.Timeout() {
			continue
		}

		promLabels := prometheus.Labels{"peer": raddr.IP.String()}
		aurpPacketsInCounter.With(promLabels).Inc()
		aurpBytesInCounter.With(promLabels).Add(float64(pktlen))

		// logger.Debug("AURP: Received packet", "pktlen", pktlen, "raddr", raddr)

		dh, pkt, parseErr := aurp.ParsePacket(pktbuf[:pktlen])
		if parseErr != nil {
			logger.Warn("AURP: Failed to parse packet", "error", parseErr, "pktlen", pktlen, "raddr", raddr)
			aurpInvalidPacketsInCounter.With(promLabels).Inc()
			continue
		}
		if readErr != nil {
			logger.Warn("AURP: Failed to read packet", "error", readErr, "pktlen", pktlen, "raddr", raddr)
			return
		}

		logger.Debug("AURP: Read packet from peer", "pkt-type", reflect.TypeOf(pkt), "raddr", raddr, "sourceDI", dh.SourceDI)

		// A packet bearing our own DI is from us: e.g. a peer list entry for
		// our own public name, reached via hairpin NAT. Peering with ourselves
		// loops routes, so drop it.
		if isSelfDI(dh.SourceDI, r.Identity) {
			logger.Debug("AURP: Dropping packet with our own source DI", "raddr", raddr, "sourceDI", dh.SourceDI)
			continue
		}

		var peer *aurppeer.AURPPeer
		if r.Config.OpenPeering {
			p, err := r.AURPPeers.LookupOrCreate(
				ctx,
				logger,
				wg,
				raddr.IP.String(),
				false,       /* not configured, we learned about this peer because they sent a packet to us */
				dh.SourceDI, /* we do know how they refer to themselves though */
				true,        /* start enabled; no need to delay */
			)
			if err != nil {
				logger.Warn("AURP: peer LookupOrCreate", "error", err)
				continue
			}
			peer = p
		} else {
			p, err := r.AURPPeers.Lookup(raddr.IP)
			if err != nil {
				logger.Error("AURP: peer Lookup", "error", err)
				continue
			}
			if p == nil {
				logger.Warn("AURP: Got packet from peer not in config and open peering is disabled; dropping the packet", "raddr", raddr)
				continue
			}
			peer = p
		}

		// The "call you by what you call yourself" doctrine
		peer.Transport.SetRemoteDI(dh.SourceDI)

		switch tpkt := pkt.(type) {
		case aurp.RoutingPacket:
			if dh.PacketType != aurp.PacketTypeRouting {
				logger.Error("AURP: Packet and domain header type conflict", "pkt-type", reflect.TypeOf(pkt), "dh-packettype", dh.PacketType)
				continue
			}
			// It's AURP routing data.
			// Pass the packet to the goroutine in charge of this peer.
			peer.Input(ctx, tpkt)
			// That's it for us.
			continue

		case *aurp.AppleTalkPacket:
			if dh.PacketType != aurp.PacketTypeAppleTalk {
				logger.Error("AURP: Packet and domain header type conflict", "pkt-type", reflect.TypeOf(pkt), "dh-packettype", dh.PacketType)
				continue
			}

			// Route or otherwise handle the encapsulated AppleTalk traffic
			ddpIn, err := ddp.Unmarshal(tpkt.Data, false)
			if err != nil {
				logger.Error("AURP: Couldn't unmarshal encapsulated DDP packet", "error", err)
				continue
			}
			// logger.Debug(fmt.Sprintf("DDP/AURP: Got %d.%d.%d -> %d.%d.%d proto %d data len %d",
			//  ddpIn.SrcNet, ddpIn.SrcNode, ddpIn.SrcSocket,
			// 	ddpIn.DstNet, ddpIn.DstNode, ddpIn.DstSocket,
			// 	ddpIn.Proto, len(ddpIn.Data)))

			// TODO: disabled for testing putting all the packets through the port
			// Is it addressed to me?
			var localPort *EtherTalkPort
			for _, port := range r.Ports {
				if ddpIn.DstNet >= port.netStart && ddpIn.DstNet <= port.netEnd {
					localPort = port
					break
				}
			}
			if localPort != nil {
				// Is the packet for me specifically?
				me, ready := localPort.Address()
				if ready {
					if ddpIn.DstNode == ddp.NodeAnyRouter || (ddpIn.DstNet == me.Network && ddpIn.DstNode == me.Node) {
						switch ddpIn.DstSocket {
						case ddp.SocketAEP:
							// We should respond to pings received over AURP.
							if err := r.HandleAEP(ctx, ddpIn); err != nil {
								logger.Error("AEP/DDP/AURP handling", "error", err)
							}

						case ddp.SocketNBP:
							// Is it NBP? FwdReq needs translating.
							// It's NBP, specifically it should be a FwdReq
							if err := r.HandleNBPFromAURP(ctx, ddpIn); err != nil {
								logger.Error("NBP/DDP/AURP handling", "error", err)
							}

						default:
							logger.Debug("DDP/AURP: I don't have anything 'listening' on that socket, dropping packet", "dst-socket", ddpIn.DstSocket)
						}
						continue
					}
				}
			}

			// Output the packet!
			// Note that AIR does not increment the hop count for packets
			// flowing from AURP->local, probably because the hop count was
			// incremented when it was sent by the remote peer. (To put it
			// another way, the whole network of AURP nodes acts as one huge
			// "router".) Hence rooter.Output and not rooter.Forward.
			if err := r.Output(ctx, ddpIn); err != nil {
				logger.Error("DDP/AURP: Couldn't route packet", "error", err)
			}

		default:
			logger.Error("AURP: Unknown packet type", "dh-packettype", dh.PacketType)
		}
	}
}

// isSelfDI reports whether di is the same IP domain identifier as local.
// (IPDomainIdentifier is a slice, so the interfaces can't be compared with ==.)
func isSelfDI(di aurp.DomainIdentifier, local aurp.IPDomainIdentifier) bool {
	a, ok := di.(aurp.IPDomainIdentifier)
	if !ok || local == nil {
		return false
	}
	return net.IP(a).Equal(net.IP(local))
}
