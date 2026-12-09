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
// "(route) data sender" side of the connection.

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"time"

	"drjosh.dev/jrouter/atalk/ddp"
	"drjosh.dev/jrouter/aurp"
	"drjosh.dev/jrouter/router/debugutil"
	"drjosh.dev/jrouter/router/rtab"
)

// SenderState is the enum of AURP data sender states, corresponding to
// the diagram on page 103 of AURP Enhanced AppleTalk Routing.
type SenderState byte

const (
	SenderUnconnected SenderState = iota
	SenderConnected
	SenderWaitForRIRspAck
	SenderWaitForRIUpdAck
	SenderWaitForRDAck
)

func (ss SenderState) String() string {
	switch ss {
	case SenderUnconnected:
		return "unconnected"
	case SenderConnected:
		return "connected"
	case SenderWaitForRIRspAck:
		return "waiting for RI-Ack for RI-Rsp"
	case SenderWaitForRIUpdAck:
		return "waiting for RI-Ack for RI-Upd"
	case SenderWaitForRDAck:
		return "waiting for RI-Ack for RD"
	default:
		return "unknown"
	}
}

func (p *AURPPeer) stickerTasks(ctx context.Context) error {
	dog := debugutil.Watchdog(ctx, p.logger, "AURPPeer stickerTasks taking a long time!")
	defer dog()

	switch p.state.SenderState {
	case SenderUnconnected:
		// Do nothing

	case SenderConnected:
		if time.Since(p.state.LastUpdate) <= updateTimer {
			break
		}

		// Are there routing updates to send?
		if len(p.pendingEvents) == 0 {
			break
		}
		// Yes - swap the slices, then send them
		pending := p.pendingEvents
		p.pendingEvents = make(aurp.EventTuples, 0, cap(pending))

		// TODO: eliminate events that cancel out (e.g. NA then ND)
		// TODO: split pending events to fit within a packet

		p.Transport.IncLocalSeq()
		p.lastRISent = p.Transport.NewRIUpdPacket(pending)
		if _, err := p.send(p.lastRISent); err != nil {
			p.logger.Error("AURP Peer: Couldn't send RI-Upd packet", "error", err)
			return err
		}
		p.state.SenderState = SenderWaitForRIUpdAck

	case SenderWaitForRIRspAck, SenderWaitForRIUpdAck:
		if time.Since(p.state.LastSend) <= sendRetryTimer {
			break
		}
		if p.lastRISent == nil {
			p.logger.Error("AURP Peer: sender retry: lastRISent = nil?")
			break
		}
		if p.state.SendRetries >= sendRetryLimit {
			p.logger.Warn("AURP Peer: Send retry limit reached, closing connection")
			p.disconnectSender(ctx)
			break
		}
		p.state.SendRetries++
		p.state.LastSend = time.Now()
		if _, err := p.send(p.lastRISent); err != nil {
			p.logger.Error("AURP Peer: Couldn't re-send", "last-RI-sent-type", reflect.TypeOf(p.lastRISent), "error", err)
			return err
		}

	case SenderWaitForRDAck:
		if time.Since(p.state.LastSend) <= sendRetryTimer {
			break
		}
		p.disconnectSender(ctx)
	}

	return nil
}

func (p *AURPPeer) handleOpenReq(ctx context.Context, logger *slog.Logger, pkt *aurp.OpenReqPacket) error {
	// We are: sender
	// They are: receiver

	if p.state.SenderState != SenderUnconnected {
		logger.Warn("AURP Peer: Open-Req received but sender state is not unconnected")
	}

	// TODO: implement the following
	//
	// "If a data sender receives an Open-Req from an exterior router with which
	// it already has a connection and the connection ID does not match that for
	// the connection already established, it should not discard the packet
	// without verifying whether the connection is still active. The receipt of
	// such a packet may indicate that the data receiver on the connection has
	// been restarted and has opened a new one-way connection, without first
	// terminating its original connection. The exterior router acting as the
	// data sender should send a null RI-Upd over the connection to determine
	// whether it is still active. If the data sender receives an RI-Ack in
	// response to the null RI-Upd, it discards the Open-Req and the original
	// connection remains active. If the data sender receives no RI-Ack after
	// retransmitting the null RI-Upd, it closes the original connection, then
	// sends an Open-Rsp to the next Open-Req received."

	// The peer tells us their connection ID in Open-Req.
	p.Transport.SetRemoteConnID(pkt.ConnectionID)

	// Formulate a response.
	var orsp *aurp.OpenRspPacket
	switch {
	case pkt.Version != 1:
		// Respond with Open-Rsp with unknown version error.
		orsp = p.Transport.NewOpenRspPacket(0, int16(aurp.ErrCodeInvalidVersion), nil)

	case len(pkt.Options) > 0:
		// Options? OPTIONS? We don't accept no stinkin' _options_
		orsp = p.Transport.NewOpenRspPacket(0, int16(aurp.ErrCodeOptionNegotiation), nil)

	default:
		// Accept it I guess.
		orsp = p.Transport.NewOpenRspPacket(0, 1, nil)
	}

	if _, err := p.send(orsp); err != nil {
		logger.Error("AURP Peer: Couldn't send Open-Rsp", "error", err)
		return err
	}
	if orsp.RateOrErrCode >= 0 {
		// Data sender is successfully in connected state
		p.state.SenderState = SenderConnected
		p.RouteTable.AddObserver(ctx, p)
	}

	// If receiver is unconnected, commence connecting.
	if p.state.ReceiverState == ReceiverUnconnected {
		return p.connect()
	}

	return nil
}

func (p *AURPPeer) handleRIReq(ctx context.Context, logger *slog.Logger, pkt *aurp.RIReqPacket) error {
	// We are: sender
	// They are: receiver

	if err := p.checkRemoteConnID(logger, &pkt.TrHeader); err != nil {
		if errors.Is(err, errDropPacket) {
			return nil
		}
		return err
	}

	if p.state.SenderState != SenderConnected {
		logger.Warn("AURP Peer: Received RI-Req but was not expecting one")
	}

	// TODO: Load ExtraAdvertisedZones and HiddenZones

	// Build up the slice of network tuples
	var nets aurp.NetworkTuples

	// TODO: filter these by ExtraAdvertisedZones and HiddenZones
	for _, r := range p.RouteTable.BestRoutes(ctx) {
		// Only include routes configured directly or learned over local
		// AppleTalk networks.
		switch r.Target.Class() {
		case rtab.TargetClassDirect:
			// Being direct, the best route should be the direct, and
			// the best distance should always be 0.
			nets = append(nets, r.AURPNetworkTuple())

		case rtab.TargetClassAppleTalkPeer:
			// Filter routes where the metric is so high that the peer
			// won't be able to use it
			if r.Distance() >= ddp.MaxRouteDistance {
				continue
			}
			nets = append(nets, r.AURPNetworkTuple())
		}
	}
	p.Transport.ResetLocalSeq()
	// TODO: Split tuples across multiple packets as required
	p.lastRISent = p.Transport.NewRIRspPacket(aurp.RoutingFlagLast, nets)
	if _, err := p.send(p.lastRISent); err != nil {
		logger.Error("AURP Peer: Couldn't send RI-Rsp packet", "error", err)
		return err
	}
	p.state.SenderState = SenderWaitForRIRspAck

	return nil
}

func (p *AURPPeer) handleRIAck(ctx context.Context, logger *slog.Logger, pkt *aurp.RIAckPacket) error {
	// We are: sender
	// They are: receiver

	if err := p.checkRemoteConnID(logger, &pkt.TrHeader); err != nil {
		if errors.Is(err, errDropPacket) {
			return nil
		}
		return err
	}

	// "When the data sender receives an RI-Ack, it verifies that the RI-Ack
	// corresponds to the outstanding RI-Rsp—that is, both packets have the same
	// connection ID and sequence number. Once the data sender has verified the
	// information in the RI-Ack, it responds by sending the next RI-Rsp in the
	// sequence, if any."
	// So I think this is the most reasonable behaviour.
	if got, want := pkt.Sequence, p.Transport.LocalSeq(); got != want {
		logger.Warn("AURP Peer: RI-Ack out of sequence, discarding packet", "want-seq", want)
		return nil
	}

	// The receiver acknowleged the update, so it has been updated!
	p.state.LastUpdate = time.Now()

	switch p.state.SenderState {
	case SenderWaitForRIRspAck:
		// We sent an RI-Rsp, this is the RI-Ack we expected.

	case SenderWaitForRIUpdAck:
		// We sent an RI-Upd, this is the RI-Ack we expected.

	case SenderWaitForRDAck:
		// We sent an RD, this is the RI-Ack we... wait, why are we here?
		return nil

	default:
		logger.Warn("AURP Peer: Received RI-Ack but was not waiting for one")
	}

	p.state.SenderState = SenderConnected
	p.state.SendRetries = 0
	p.RouteTable.AddObserver(ctx, p)

	// If SZI flag is set, send ZI-Rsp (transaction)
	if pkt.Flags&aurp.RoutingFlagSendZoneInfo != 0 {
		// Inspect last routing info packet sent to determine
		// networks to gather names for
		var nets []ddp.Network
		switch last := p.lastRISent.(type) {
		case *aurp.RIRspPacket:
			for _, nt := range last.Networks {
				nets = append(nets, nt.RangeStart)
			}

		case *aurp.RIUpdPacket:
			for _, et := range last.Events {
				// Only networks that were added
				if et.EventCode != aurp.EventCodeNA {
					continue
				}
				nets = append(nets, et.RangeStart)
			}

		}
		zones := p.RouteTable.ZonesForNetworks(nets)
		// TODO: split ZI-Rsp packets similarly to ZIP Replies
		if _, err := p.send(p.Transport.NewZIRspPacket(zones)); err != nil {
			logger.Error("AURP Peer: Couldn't send ZI-Rsp packet", "error", err)
		}
	}

	// TODO: Continue sending next RI-Rsp (streamed)?

	if p.state.ReceiverState == ReceiverUnconnected {
		// Receiver is unconnected, but their receiver sent us an RI-Ack for
		// something. Try to reconnect?
		return p.connect()
	}
	return nil
}

func (p *AURPPeer) handleRD(ctx context.Context, logger *slog.Logger, pkt *aurp.RDPacket) error {
	// We are: sender
	// They are: receiver

	if err := p.checkRemoteConnID(logger, &pkt.TrHeader); err != nil {
		if errors.Is(err, errDropPacket) {
			return nil
		}
		return err
	}

	switch p.state.ReceiverState {
	case ReceiverUnconnected, ReceiverWaitForOpenRsp:
		logger.Error("AURP Peer: Received RD but was not expecting one")
	}

	// TODO: check sequence number
	// "Whenever the data receiver receives an RI-Rsp, RI-Upd, or RD packet
	// that has the expected sequence number and connection ID..."

	logger.Info("AURP Peer: Router Down", "code", int(pkt.ErrorCode), "code-str", pkt.ErrorCode)
	p.RouteTable.DeleteTarget(ctx, p)

	// Respond with RI-Ack
	if _, err := p.send(p.Transport.NewRIAckPacket(pkt.ConnectionID, pkt.Sequence, 0)); err != nil {
		logger.Error("AURP Peer: Couldn't send RI-Ack", "error", err)
		return err
	}
	// Connections closed
	p.disconnect(ctx)
	return nil
}

func (p *AURPPeer) handleZIReq(logger *slog.Logger, pkt *aurp.ZIReqPacket) error {
	// We are: sender
	// They are: receiver

	if err := p.checkRemoteConnID(logger, &pkt.TrHeader); err != nil {
		if errors.Is(err, errDropPacket) {
			return nil
		}
		return err
	}

	// TODO: split ZI-Rsp packets similarly to ZIP Replies
	zones := p.RouteTable.ZonesForNetworks(pkt.Networks)
	if _, err := p.send(p.Transport.NewZIRspPacket(zones)); err != nil {
		logger.Error("AURP Peer: Couldn't send ZI-Rsp packet", "error", err)
		return err
	}
	return nil
}

func (p *AURPPeer) handleGDZLReq(logger *slog.Logger, pkt *aurp.GDZLReqPacket) error {
	// We are: sender
	// They are: receiver

	if err := p.checkRemoteConnID(logger, &pkt.TrHeader); err != nil {
		if errors.Is(err, errDropPacket) {
			return nil
		}
		return err
	}

	if _, err := p.send(p.Transport.NewGDZLRspPacket(-1, nil)); err != nil {
		logger.Error("AURP Peer: Couldn't send GDZL-Rsp packet", "error", err)
		return err
	}
	return nil
}

func (p *AURPPeer) handleGZNReq(logger *slog.Logger, pkt *aurp.GZNReqPacket) error {
	// We are: sender
	// They are: receiver

	if err := p.checkRemoteConnID(logger, &pkt.TrHeader); err != nil {
		if errors.Is(err, errDropPacket) {
			return nil
		}
		return err
	}

	if _, err := p.send(p.Transport.NewGZNRspPacket(pkt.ZoneName, false, nil)); err != nil {
		logger.Error("AURP Peer: Couldn't send GZN-Rsp packet", "error", err)
		return err
	}
	return nil
}

func (p *AURPPeer) handleTickle(logger *slog.Logger, pkt *aurp.TicklePacket) error {
	// We are: sender
	// They are: receiver

	if err := p.checkRemoteConnID(logger, &pkt.TrHeader); err != nil {
		if errors.Is(err, errDropPacket) {
			return nil
		}
		return err
	}

	// Immediately respond with Tickle-Ack
	if _, err := p.send(p.Transport.NewTickleAckPacket()); err != nil {
		logger.Error("AURP Peer: Couldn't send Tickle-Ack", "error", err)
		return err
	}
	return nil
}

// checkRemoteConnID checks that the ConnectionID in the header matches the
// transport's RemoteConnID.
func (p *AURPPeer) checkRemoteConnID(logger *slog.Logger, trheader *aurp.TrHeader) error {
	got, want := trheader.ConnectionID, p.Transport.RemoteConnID()
	if want == 0 {
		// Connection not established yet, so it can be anything
		return nil
	}
	if got != want {
		// "If the packet contains a connection ID that does not
		// match that expected for the connection, the exterior
		// outer discards the packet."
		logger.Warn("AURP Peer: connection ID mismatch, dropping packet", "want-conn-id", want)
		return errDropPacket
	}
	return nil
}
