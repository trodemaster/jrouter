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

package aurppeer

// This file contains the packet-handling methods where this router is on the
// "(route) data receiver" side of the connection.

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"drjosh.dev/jrouter/atalk/ddp"
	"drjosh.dev/jrouter/aurp"
	"drjosh.dev/jrouter/router/debugutil"
	"drjosh.dev/jrouter/router/rtab"
)

// ReceiverState is the enum of AURP data receiver states, corresponding to
// the diagram on page 102 of AURP Enhanced AppleTalk Routing.
type ReceiverState byte

const (
	ReceiverUnconnected ReceiverState = iota
	ReceiverConnected
	ReceiverWaitForOpenRsp
	ReceiverWaitForRIRsp
	ReceiverWaitForTickleAck
)

func (rs ReceiverState) String() string {
	switch rs {
	case ReceiverUnconnected:
		return "unconnected"
	case ReceiverConnected:
		return "connected"
	case ReceiverWaitForOpenRsp:
		return "waiting for Open-Rsp"
	case ReceiverWaitForRIRsp:
		return "waiting for RI-Rsp"
	case ReceiverWaitForTickleAck:
		return "waiting for Tickle-Ack"
	default:
		return "unknown"
	}
}

func (p *AURPPeer) rtickerTasks(ctx context.Context) error {
	dog := debugutil.Watchdog(ctx, p.logger, "AURPPeer rtickerTasks taking a long time!")
	defer dog()

	switch p.state.ReceiverState {
	case ReceiverWaitForOpenRsp:
		if time.Since(p.state.LastSend) <= sendRetryTimer {
			break
		}
		if p.state.SendRetries >= sendRetryLimit {
			p.logger.Warn("AURP Peer: Send retry limit reached while waiting for Open-Rsp, closing connection")
			p.disconnectReceiver()
			break
		}

		// Send another Open-Req
		if _, err := p.send(p.Transport.NewOpenReqPacket(nil)); err != nil {
			p.logger.Error("AURP Peer: Couldn't send Open-Req packet", "error", err)
			return err
		}
		p.state.SendRetries++
		p.state.LastSend = time.Now()

	case ReceiverConnected:
		// Check LHFT, send tickle?
		if time.Since(p.state.LastHeardFrom) <= lastHeardFromTimer {
			break
		}
		if _, err := p.send(p.Transport.NewTicklePacket()); err != nil {
			p.logger.Error("AURP Peer: Couldn't send Tickle", "error", err)
			return err
		}
		p.state.SendRetries = 0
		p.state.LastSend = time.Now()
		p.state.ReceiverState = ReceiverWaitForTickleAck

	case ReceiverWaitForTickleAck:
		if time.Since(p.state.LastSend) <= sendRetryTimer {
			break
		}
		if p.state.SendRetries >= tickleRetryLimit {
			p.logger.Warn("AURP Peer: Send retry limit reached while waiting for Tickle-Ack, closing connection")
			p.disconnectReceiver()
			p.RouteTable.DeleteTarget(ctx, p)
			break
		}

		if _, err := p.send(p.Transport.NewTicklePacket()); err != nil {
			p.logger.Error("AURP Peer: Couldn't send Tickle", "error", err)
			return err
		}
		p.state.SendRetries++
		p.state.LastSend = time.Now()
		// still in Wait For Tickle-Ack

	case ReceiverWaitForRIRsp:
		if time.Since(p.state.LastSend) <= sendRetryTimer {
			break
		}
		if p.state.SendRetries >= sendRetryLimit {
			p.logger.Warn("AURP Peer: Send retry limit reached while waiting for RI-Rsp, closing connection")
			p.disconnectReceiver()
			p.RouteTable.DeleteTarget(ctx, p)
			break
		}

		// RI-Req is stateless, so we don't need to cache the one we
		// sent earlier just to send it again
		if _, err := p.send(p.Transport.NewRIReqPacket()); err != nil {
			p.logger.Error("AURP Peer: Couldn't send RI-Req packet", "error", err)
			return err
		}
		p.state.SendRetries++
		p.state.LastSend = time.Now()
		// still in Wait For RI-Rsp

	case ReceiverUnconnected:
		// Data receiver is unconnected. If data sender is connected,
		// send a null RI-Upd to check if the sender is also unconnected
		if p.state.SenderState != SenderConnected || time.Since(p.state.LastSend) < sendRetryTimer {
			break
		}
		// Sender is connected, and it's been a while since the last send
		if p.state.SendRetries >= sendRetryLimit {
			p.logger.Warn("AURP Peer: Send retry limit reached while probing sender connect, closing connection")
			p.disconnectSender(ctx)
			break
		}
		p.Transport.IncLocalSeq()
		events := aurp.EventTuples{{
			EventCode: aurp.EventCodeNull,
		}}
		p.lastRISent = p.Transport.NewRIUpdPacket(events)
		if _, err := p.send(p.lastRISent); err != nil {
			p.logger.Error("AURP Peer: Couldn't send RI-Upd packet: %v", "error", err)
			return err
		}
		p.state.SendRetries++
		p.state.LastSend = time.Now()
		p.state.SenderState = SenderWaitForRIUpdAck
	}
	return nil
}

func (p *AURPPeer) handleOpenRsp(logger *slog.Logger, pkt *aurp.OpenRspPacket) error {
	// We are: receiver
	// They are: sender

	if err := p.checkLocalConnID(logger, &pkt.TrHeader); err != nil {
		if errors.Is(err, errDropPacket) {
			return nil
		}
		return err
	}

	if rstate := p.state.ReceiverState; rstate != ReceiverWaitForOpenRsp {
		logger.Warn("AURP Peer: Received Open-Rsp but was not waiting for one")
	}
	if pkt.RateOrErrCode < 0 {
		// It's an error code.
		logger.Warn("AURP Peer: Open-Rsp error code from peer", "code", pkt.RateOrErrCode, "error", aurp.ErrorCode(pkt.RateOrErrCode))
		p.disconnectReceiver()
		return nil
	}
	//logger.Debug("AURP Peer: Data receiver is connected!")

	// Send an RI-Req
	if _, err := p.send(p.Transport.NewRIReqPacket()); err != nil {
		logger.Error("AURP Peer: Couldn't send RI-Req packet", "error", err)
		return err
	}
	p.state.SendRetries = 0
	p.state.ReceiverState = ReceiverWaitForRIRsp
	p.Transport.ResetRemoteSeq()

	return nil
}

func (p *AURPPeer) handleRIRsp(ctx context.Context, logger *slog.Logger, pkt *aurp.RIRspPacket) error {
	// We are: receiver
	// They are: sender

	if err := p.checkLocalConnID(logger, &pkt.TrHeader); err != nil {
		if errors.Is(err, errDropPacket) {
			return nil
		}
		return err
	}

	if p.state.ReceiverState != ReceiverWaitForRIRsp {
		logger.Warn("Received RI-Rsp but was not waiting for one")
	}

	if err := p.checkRemoteSeq(logger, &pkt.TrHeader); err != nil {
		if errors.Is(err, errDropPacket) {
			return nil
		}
		return err
	}

	logger.Debug("AURP Peer: Learned about these networks", "networks", pkt.Networks)

	for _, nt := range pkt.Networks {
		logger := logger.With(
			"extended", nt.Extended,
			"net-start", nt.RangeStart,
			"net-end", nt.RangeEnd,
			"distance", nt.Distance,
		)

		if nt.Distance >= ddp.MaxRouteDistance {
			logger.Info("AURP Peer: RI-Rsp: skipping adding route because distance is too high")
			break
		}
		_, err := p.RouteTable.UpsertRoute(
			ctx,
			p,
			nt.Extended,
			nt.RangeStart,
			nt.RangeEnd,
			nt.Distance+1,
		)
		if err != nil {
			logger.Error("AURP Peer: RI-Rsp: couldn't upsert a route", "error", err)
		}
	}

	// Always set SZI, so that old zones get replaced with current zones (in
	// case they ever change).
	if _, err := p.send(p.Transport.NewRIAckPacket(pkt.ConnectionID, pkt.Sequence, aurp.RoutingFlagSendZoneInfo)); err != nil {
		logger.Error("AURP Peer: Couldn't send RI-Ack packet", "error", err)
		return err
	}
	if pkt.Flags&aurp.RoutingFlagLast != 0 {
		// No longer waiting for an RI-Rsp
		p.state.ReceiverState = ReceiverConnected
	}
	p.Transport.IncRemoteSeq()
	return nil
}

func (p *AURPPeer) handleRIUpd(ctx context.Context, logger *slog.Logger, pkt *aurp.RIUpdPacket) error {
	// We are: receiver
	// They are: sender

	if err := p.checkLocalConnID(logger, &pkt.TrHeader); err != nil {
		if errors.Is(err, errDropPacket) {
			return nil
		}
		return err
	}

	switch rstate := p.state.ReceiverState; rstate {
	case ReceiverConnected:
		// Business as usual.

	case ReceiverUnconnected, ReceiverWaitForOpenRsp:
		logger.Error("AURP Peer: Got an RI-Upd while not in Connected state")
		// Remote thinks we are connected, but we are not, or we are starting
		// from the beginning. Try an RI-Req, jump to WaitForRIRsp state, and
		// don't ack or use the RI-Upd.
		if _, err := p.send(p.Transport.NewRIReqPacket()); err != nil {
			logger.Error("AURP Peer: Couldn't send RI-Req", "error", err)
		}
		p.state.ReceiverState = ReceiverWaitForOpenRsp
		// restart the receiving sequence
		p.Transport.ResetRemoteSeq()
		return nil

	case ReceiverWaitForRIRsp, ReceiverWaitForTickleAck:
		logger.Error("AURP Peer: Got an RI-Upd while not in Connected state")
		return nil
	}

	if err := p.checkRemoteSeq(logger, &pkt.TrHeader); err != nil {
		if errors.Is(err, errDropPacket) {
			return nil
		}
		return err
	}

	var ackFlag aurp.RoutingFlag

	for _, et := range pkt.Events {
		logger := logger.With(
			"event-code", et.EventCode,
			"extended", et.Extended,
			"net-start", et.RangeStart,
			"net-end", et.RangeEnd,
			"distance", et.Distance,
		)
		logger.Debug("AURP Peer: RI-Upd event")

		switch et.EventCode {
		case aurp.EventCodeNull:
			// This is a liveness test.
			// Do nothing except respond with RI-Ack

		case aurp.EventCodeNA:
			if et.Distance >= ddp.MaxRouteDistance {
				logger.Info("AURP Peer: RI-Upd NA event: skipping adding because distance is too high")
				break
			}

			if _, err := p.RouteTable.UpsertRoute(
				ctx,
				p,
				et.Extended,
				et.RangeStart,
				et.RangeEnd,
				et.Distance+1,
			); err != nil {
				logger.Error("AURP Peer: RI-Upd NA event: couldn't upsert route", "error", err)
				break
			}
			// Always set SZI even if we already have zones for
			// the network, in case zones have been added since
			// first learning about the network.
			ackFlag = aurp.RoutingFlagSendZoneInfo

		case aurp.EventCodeND:
			if err := p.RouteTable.DeleteRoute(ctx, p, et.RangeStart); err != nil {
				logger.Error("AURP Peer: ND event: couldn't delete route", "error", err)
			}

		case aurp.EventCodeNDC:
			// "The exterior router that receives an NDC event with
			// a hop count of 15 should process that event just as
			// it would an ND event."
			if et.Distance >= ddp.MaxRouteDistance {
				if err := p.RouteTable.DeleteRoute(ctx, p, et.RangeStart); err != nil {
					logger.Error("AURP Peer: NDC event: couldn't delete route", "error", err)
				}
				break
			}
			if err := p.RouteTable.UpdateDistance(ctx, p, et.RangeStart, et.Distance+1); err != nil {
				logger.Error("AURP Peer: NDC event: couldn't update route", "error", err)
			}

		case aurp.EventCodeNRC:
			// "An exterior router sends a Network Route Change
			// (NRC) event if the path to an exported network
			// through its local internet changes to a path through
			// a tunneling port, causing split-horizoned processing
			// to eliminate that network's routing information."
			if err := p.RouteTable.DeleteRoute(ctx, p, et.RangeStart); err != nil {
				logger.Error("AURP Peer: NRC event: couldn't delete route", "error", err)
			}
		case aurp.EventCodeZC:
			// "This event is reserved for future use."
		}
	}

	if _, err := p.send(p.Transport.NewRIAckPacket(pkt.ConnectionID, pkt.Sequence, ackFlag)); err != nil {
		logger.Error("AURP Peer: Couldn't send RI-Ack", "error", err)
		return err
	}
	p.Transport.IncRemoteSeq()

	return nil
}

func (p *AURPPeer) handleZIRsp(ctx context.Context, logger *slog.Logger, pkt *aurp.ZIRspPacket) error {
	// We are: receiver
	// They are: sender

	if err := p.checkLocalConnID(logger, &pkt.TrHeader); err != nil {
		if errors.Is(err, errDropPacket) {
			return nil
		}
		return err
	}

	logger.Debug("AURP Peer: Learned about these zones", "zones", pkt.Tuples)

	// Accumulate the zone information into a more useful structure
	if p.ziAccumulator == nil {
		p.ziAccumulator = rtab.NewZIAccumulator(int(pkt.Count))
	}
	acc := p.ziAccumulator

	for _, zt := range pkt.Tuples {
		acc.Add(zt.Network, zt.Name)
	}

	// If it's a non-extended reply, we can assume the zone lists are complete,
	// or at least ready for processing:
	// "Note When sending a nonextended ZI-Rsp packet, an exterior router
	// should attempt to specify the correct number of zone tuples. However,
	// an exterior router receiving a nonextended ZI-Rsp packet should process
	// all tuples contained in the packet, regardless of the number indicated in
	// the header."
	//
	// OTOH if it's an extended packet, we need a complete collection first.
	if pkt.Subcode == aurp.SubcodeZoneInfoExt && !acc.Done() {
		return nil
	}

	for n, zns := range acc.All {
		// Only add the zones to routes targeting this peer.
		p.RouteTable.SetZones(ctx, p, n, zns)
	}
	p.ziAccumulator = nil
	return nil
}

func (p *AURPPeer) handleGDZLRsp(logger *slog.Logger, pkt *aurp.GDZLRspPacket) error {
	// We are: receiver
	// They are: sender

	if err := p.checkLocalConnID(logger, &pkt.TrHeader); err != nil {
		if errors.Is(err, errDropPacket) {
			return nil
		}
		return err
	}

	logger.Warn("AURP Peer: Received a GDZL-Rsp, but I wouldn't have sent a GDZL-Req - so that's weird")
	return nil
}

func (p *AURPPeer) handleGZNRsp(logger *slog.Logger, pkt *aurp.GZNRspPacket) error {
	// We are: receiver
	// They are: sender

	if err := p.checkLocalConnID(logger, &pkt.TrHeader); err != nil {
		if errors.Is(err, errDropPacket) {
			return nil
		}
		return err
	}

	logger.Warn("AURP Peer: Received a GZN-Rsp, but I wouldn't have sent a GZN-Req - so that's weird")
	return nil
}

func (p *AURPPeer) handleTickleAck(logger *slog.Logger, pkt *aurp.TickleAckPacket) error {
	// We are: receiver
	// They are: sender

	if err := p.checkLocalConnID(logger, &pkt.TrHeader); err != nil {
		if errors.Is(err, errDropPacket) {
			return nil
		}
		return err
	}

	if p.state.ReceiverState != ReceiverWaitForTickleAck {
		logger.Warn("AURP Peer: Received Tickle-Ack but was not waiting for one")
	}
	p.state.ReceiverState = ReceiverConnected
	return nil
}

// checkRemoteSeq checks the sequence number in the packet against the expected
// sequence number from the transport.
func (p *AURPPeer) checkRemoteSeq(logger *slog.Logger, trheader *aurp.TrHeader) error {
	switch got, want := trheader.Sequence, p.Transport.RemoteSeq(); got {
	case aurp.Pred(want):
		// "If the data receiver expects sequence number n and
		// receives a packet with the sequence number n–1, that
		// packet was delayed and is a duplicate of another packet
		// already received. The data receiver must retransmit an
		// RI-Ack packet, because the data sender may not have
		// received the RI-Ack packet previously sent—that is, the
		// RI-Ack may have been lost."
		logger.Warn("AURP Peer: repeated routing information packet", "want-seq", want)
		if _, err := p.send(p.Transport.NewRIAckPacket(trheader.ConnectionID, trheader.Sequence, aurp.RoutingFlagSendZoneInfo)); err != nil {
			logger.Error("AURP Peer: Couldn't send RI-Ack packet", "error", err)
			return err
		}
		return errDropPacket

	case want:
		// "Whenever the data receiver receives an RI-Rsp, RI-Upd,
		// or RD packet that has the expected sequence number and
		// connection ID..."
		// As expected. Continue.
		return nil

	case aurp.Succ(want):
		// "If the data receiver expects sequence number n and
		// receives a packet with the sequence number n+1, it should
		// discard the packet and terminate the one-way connection
		// on which it is the data receiver. Because AURP-Tr
		// supports only one outstanding transaction at a time, the
		// receipt of such a packet indicates that the connection is
		// out of sync."

		logger.Warn("AURP Peer: routing information packet out of sequence, resetting connection", "want-seq", want)
		p.disconnectReceiver()
		return errDropPacket

	default:
		// "If the data receiver expects sequence number n and
		// receives a packet with a sequence number other than n–1,
		// n, or n+1, the packet was delayed and is a duplicate of
		// another packet already received. The data receiver need
		// not send an RI-Ack, because the data sender must have
		// received an RI-Ack for that sequence number prior to
		// sending a packet with the sequence number n–1. The data
		// receiver should discard the packet."
		logger.Warn("AURP Peer: routing information packet out of sequence, discarding packet", "want-seq", want)
		return errDropPacket
	}
}

// checkLocalConnID checks that the ConnectionID in the header matches the
// transport's LocalConnID.
func (p *AURPPeer) checkLocalConnID(logger *slog.Logger, trheader *aurp.TrHeader) error {
	got, want := trheader.ConnectionID, p.Transport.LocalConnID()
	// LocalConnID should always be set to something
	if got != want {
		// "If the packet contains a connection ID that does not
		// match that expected for the connection, the exterior
		// outer discards the packet."
		logger.Warn("AURP Peer: connection ID mismatch, dropping packet", "want-conn-id", want)
		return errDropPacket
	}
	return nil
}
