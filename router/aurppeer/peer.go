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

// Package aurppeer has the data structure for managing each individual AURP
// peer router.
package aurppeer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"reflect"
	"slices"
	"time"

	"drjosh.dev/jrouter/atalk/ddp"
	"drjosh.dev/jrouter/aurp"
	"drjosh.dev/jrouter/internal/chutil"
	"drjosh.dev/jrouter/router/debugutil"
	"drjosh.dev/jrouter/router/rtab"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	lastHeardFromTimer = 90 * time.Second
	tickleRetryLimit   = 10
	sendRetryTimer     = 10 * time.Second
	sendRetryLimit     = 5
	reconnectTimer     = 10 * time.Minute
	updateTimer        = 10 * time.Second

	chatLogLimit = 200
)

var errDropPacket = errors.New("drop packet")

// AURPPeer handles the peering with a peer AURP router.
type AURPPeer struct {
	// Route table (the peer will add/remove/update routes and zones)
	RouteTable *rtab.RouteTable

	// AURP-Tr state for producing packets.
	Transport *aurp.Transport

	// Connection to reply to packets on.
	udpConn *net.UDPConn

	// Incoming packet channel.
	receiveCh chan aurp.RoutingPacket

	// Instructions for the loop.
	commandCh chan aurpPeerCommand

	// The logger.
	logger *slog.Logger

	// "Live" internal state. The status page / metrics / etc only read a copy.
	state AURPPeerState

	// Other bits of internal state
	lastRISent aurp.RoutingPacket // needed for retries

	// Event tuples yet to be sent to this peer in an RI-Upd. Added to through
	// route table observation, periodically drained by stickerTasks.
	pendingEvents aurp.EventTuples

	// For combining successive extended ZI-Rsp packets. Only used within
	// handleZIRsp.
	ziAccumulator *rtab.ZIAccumulator
}

// New creates a new AURPPeer.
func New(logger *slog.Logger, routes *rtab.RouteTable, tr *aurp.Transport, confAddr string, raddr net.IP, udpConn *net.UDPConn, enable bool) *AURPPeer {
	return &AURPPeer{
		RouteTable: routes,
		Transport:  tr,
		udpConn:    udpConn,
		receiveCh:  make(chan aurp.RoutingPacket, 1024),
		commandCh:  make(chan aurpPeerCommand, 64), // should be drained quickly!
		logger:     logger.With("raddr", raddr, "remote-di", tr.RemoteDI().String()),
		state: AURPPeerState{
			ConfiguredAddr: confAddr,
			RemoteAddr:     raddr,
			Enabled:        enable,
		},
	}
}

// Input provides the handler with an AURP routing packet.
func (p *AURPPeer) Input(ctx context.Context, pkt aurp.RoutingPacket) {
	chutil.Send(ctx, p.receiveCh, pkt)
}

// RemoteAddr returns the IPv4 address of the peer. This is fixed when the
// peer is created and does not change.
func (p *AURPPeer) RemoteAddr() net.IP {
	return p.state.RemoteAddr
}

// DumpState returns a clone of the internal state, mainly for status page
// purposes.
func (p *AURPPeer) DumpState(ctx context.Context, withChatLog bool) *AURPPeerState {
	dog := debugutil.Watchdog(ctx, p.logger, "AURPPeer DumpState taking a long time!", "with-chat-log", withChatLog)
	defer dog()

	ret := make(chan *AURPPeerState, 1)
	p.commandCh <- apCmdDumpState{withChatLog: withChatLog, ret: ret}
	return chutil.Recv(ctx, ret)
}

func (p *AURPPeer) dumpState(withChatLog bool) *AURPPeerState {
	s := p.state
	s.ReceiveChLen = len(p.receiveCh)
	if withChatLog {
		s.ChatLog = slices.Clone(p.state.ChatLog)
	} else {
		s.ChatLog = nil
	}
	return &s
}

// AURPPeerState represents the internal state of a peer.
type AURPPeerState struct {
	// The string that appeared in the config file / peer list file.
	// May be empty if this peer was not configured (it connected to us, with
	// open_peering enabled).
	// Nothing within AURPPeer uses this value, it exists for the status page.
	ConfiguredAddr string

	// The resolved address of the peer.
	// NOTE: The UDP port is always assumed to be 387.
	// Because this uniquely identifies the peer, it never changes.
	RemoteAddr net.IP

	Enabled       bool
	Running       bool
	ReceiverState ReceiverState
	SenderState   SenderState
	LastReconnect time.Time
	LastHeardFrom time.Time
	LastSend      time.Time
	LastUpdate    time.Time
	SendRetries   int

	ReceiveChLen int // only set in dumpState, not used within Handle

	// Used for debugging AURP conversations.
	ChatLog []ChatLogEntry
}

// ReceiverConnected returns a simple bool reflecting whether the receiver is
// properly connected.
func (s *AURPPeerState) ReceiverConnected() bool {
	return s.ReceiverState != ReceiverUnconnected && s.ReceiverState != ReceiverWaitForOpenRsp
}

// SenderConnected returns a simple bool reflecting whether the sender is
// properly connected.
func (s *AURPPeerState) SenderConnected() bool {
	return s.SenderState != SenderUnconnected && s.SenderState != SenderWaitForRDAck
}

// ChatLogEntry is a record of a packet either sent or received and a timestamp.
// It's used for logging AURP conversations for diagnosis.
type ChatLogEntry struct {
	Packet    aurp.RoutingPacket
	Sent      bool // as opposed to Received
	Timestamp time.Time
}

// NetworkAdded implements RouteTableObserver.
func (p *AURPPeer) NetworkAdded(ctx context.Context, newBest *rtab.Route) {
	p.AddPendingEvent(ctx, aurp.EventCodeNA, newBest)
}

// NetworkDeleted implements RouteTableObserver.
func (p *AURPPeer) NetworkDeleted(ctx context.Context, oldBest *rtab.Route) {
	p.AddPendingEvent(ctx, aurp.EventCodeND, oldBest)
}

// BestNetworkChanged implements RouteTableObserver.
func (p *AURPPeer) BestNetworkChanged(ctx context.Context, oldBest, newBest *rtab.Route) {
	switch {
	case oldBest.Target.Class() != rtab.TargetClassAURPPeer && newBest.Target.Class() == rtab.TargetClassAURPPeer:
		// NRC is a fancy variation on ND.
		p.AddPendingEvent(ctx, aurp.EventCodeNRC, newBest)

	case oldBest.Distance() != newBest.Distance():
		p.AddPendingEvent(ctx, aurp.EventCodeNDC, newBest)
	}
}

// AddPendingEvent causes the Handle loop to add a new pending event.
// It does not wait for the event to be added, because this leads to a command
// deadlock, and also because (in distributed systems terms) pending events get
// sent to the peer "eventually" (by stickerTasks).
func (p *AURPPeer) AddPendingEvent(ctx context.Context, ec aurp.EventCode, route *rtab.Route) {
	p.commandCh <- apCmdAddPendingEvent{
		ec:    ec,
		route: route,
	}
}

func (p *AURPPeer) addPendingEvent(ec aurp.EventCode, route *rtab.Route) {
	if !p.state.Enabled {
		return
	}

	// Don't save up route updates happening while sender is unconnected
	if p.state.SenderState == SenderUnconnected {
		return
	}
	// Don't advertise routes to AURP peers to other AURP peers
	// NRC is effectively an ND where the route is now available by a different
	// AURP peer
	if _, isAURP := route.Target.(*AURPPeer); isAURP && ec != aurp.EventCodeNRC {
		return
	}
	et := route.AURPEventTuple(ec)
	switch ec {
	case aurp.EventCodeND, aurp.EventCodeNRC:
		et.Distance = 0 // "The distance field does not apply to ND or NRC event tuples and should be set to 0."
	}
	p.pendingEvents = append(p.pendingEvents, et)
}

// Forward encapsulates the DDP packet in an AURP AppleTalkPacket and sends it
// to the remote peer router.
func (p *AURPPeer) Forward(_ context.Context, ddpOut *ddp.ExtPacket) error {
	outPkt, err := ddpOut.Marshal()
	if err != nil {
		return err
	}
	_, err = p.send(p.Transport.NewAppleTalkPacket(outPkt))
	return err
}

// RouteTargetKey returns "AURPPeer|peer's IP address".
func (p *AURPPeer) RouteTargetKey() string {
	return "AURPPeer|" + p.String()
}

// Class returns TargetClassAURPPeer.
func (p *AURPPeer) Class() rtab.TargetClass { return rtab.TargetClassAURPPeer }

func (p *AURPPeer) String() string {
	return p.state.RemoteAddr.String()
}

// Handle handles incoming packets, maintains the connections, and runs periodic
// tasks for this peer. It is safe to call multiple times concurrently - only
// one will run.
func (p *AURPPeer) Handle(ctx context.Context) {
	p.state.Running = true
	defer func() {
		defer p.logger.Debug("AURPPeer Handle goroutine exited!")
		// Stop listening to events if the goroutine exits
		p.RouteTable.RemoveObserver(ctx, p)
	}()

	rticker := time.Tick(1 * time.Second)
	sticker := time.Tick(1 * time.Second)

	// If we begin in the enabled state...
	if p.state.Enabled {
		// Connect to the peer immediately
		if err := p.connect(); err != nil {
			p.logger.Error("AURPPeer couldn't connect", "error", err)
			// return // packet send error
		}
	}

	for {
		select {
		case <-ctx.Done():
			if !p.state.Enabled || p.state.SenderState == SenderUnconnected {
				// Return immediately
				p.logger.Debug("AURPPeer context done, already disabled or unconnected")
				return
			}
			// Send a best-effort Router Down before returning
			p.lastRISent = p.Transport.NewRDPacket(aurp.ErrCodeNormalClose)
			if _, err := p.send(p.lastRISent); err != nil {
				p.logger.Error("Couldn't send RD packet", "error", err)
			}
			return

		case <-rticker:
			if err := p.rtickerTasks(ctx); err != nil {
				p.logger.Error("AURPPeer rtickerTasks error", "error", err)
			}

		case <-sticker:
			if err := p.stickerTasks(ctx); err != nil {
				p.logger.Error("AURPPeer stickerTasks error", "error", err)
			}

		case pkt := <-p.receiveCh:
			if err := p.handlePacket(ctx, pkt); err != nil {
				p.logger.Error("AURPPeer handlePacket error", "error", err)
			}

		case cmd := <-p.commandCh:
			if err := p.handleCommand(ctx, cmd); err != nil {
				p.logger.Error("AURPPeer handleCommand error", "error", err)
			}
		}
	}
}

func (p *AURPPeer) handleCommand(ctx context.Context, cmd aurpPeerCommand) error {
	p.logger.Debug("AURPPeer command received", "command", reflect.TypeOf(cmd).String())
	dog := debugutil.Watchdog(ctx, p.logger, "AURPPeer command taking a long time!", "command", reflect.TypeOf(cmd).String())
	defer dog()

	switch cmd := cmd.(type) {
	case apCmdSetEnable:
		defer close(cmd.done)
		if err := p.setEnable(ctx, cmd.enable); err != nil {
			return err
		}

	case apCmdDumpState:
		chutil.Send(ctx, cmd.ret, p.dumpState(cmd.withChatLog))

	case apCmdAddPendingEvent:
		p.addPendingEvent(cmd.ec, cmd.route)

	case apCmdReconnect:
		defer close(cmd.done)
		if err := p.reconnect(); err != nil {
			return err
		}

	default:
		panic(fmt.Sprintf("unimplemented internal command %T", cmd))
	}
	p.logger.Debug("AURPPeer command completed", "command", reflect.TypeOf(cmd).String())
	return nil
}

// Enable puts the handler in a mode that accepts packets, and opens a new
// connection.
func (p *AURPPeer) Enable(ctx context.Context) {
	dog := debugutil.Watchdog(ctx, p.logger, "AURPPeer Enable taking a long time!")
	defer dog()

	done := make(chan struct{})
	p.commandCh <- apCmdSetEnable{enable: true, done: done}
	chutil.Wait(ctx, done)
}

// Disable disconnects from the peer and puts the handler in a mode that drops
// all packets.
func (p *AURPPeer) Disable(ctx context.Context) {
	dog := debugutil.Watchdog(ctx, p.logger, "AURPPeer Disable taking a long time!")
	defer dog()

	done := make(chan struct{})
	p.commandCh <- apCmdSetEnable{enable: false, done: done}
	chutil.Wait(ctx, done)
}

func (p *AURPPeer) setEnable(ctx context.Context, enable bool) error {
	if p.state.Enabled == enable {
		return nil
	}
	// "enabled" state has changed
	p.state.Enabled = enable
	// Do tasks related to enabling / disabling
	return iif(enable, p.enable, p.disable)(ctx)
}

func (p *AURPPeer) enable(context.Context) error {
	// We should only get here if we were disabled before, thus, open a new
	// connection.
	return p.connect()
}

func (p *AURPPeer) disable(ctx context.Context) error {
	// We were enabled before, but could have disconnected already.
	if p.state.SenderState != SenderUnconnected {
		// Send Router Down
		p.lastRISent = p.Transport.NewRDPacket(aurp.ErrCodeNormalClose)
		if _, err := p.send(p.lastRISent); err != nil {
			p.logger.Error("Couldn't send RD packet", "error", err)
			return err
		}
		p.disconnectSender(ctx)
	}
	if p.state.ReceiverState != ReceiverUnconnected {
		p.disconnectReceiver()
	}
	return nil
}

// Reconnect asks the handle loop to attempt to reconnect with the peer,
// which happens if peer is enabled, the receiver is currently unconnected, and
// it has been at least 10 minutes (reconnectTimer) since the last reconnect.
func (p *AURPPeer) Reconnect(ctx context.Context) {
	dog := debugutil.Watchdog(ctx, p.logger, "AURPPeer Reconnect taking a long time!")
	defer dog()

	done := make(chan struct{})
	p.commandCh <- apCmdReconnect{done: done}
	chutil.Wait(ctx, done)
}

func (p *AURPPeer) reconnect() error {
	if !p.state.Enabled {
		return nil
	}
	if p.state.ReceiverState != ReceiverUnconnected {
		return nil
	}
	if time.Since(p.state.LastReconnect) <= reconnectTimer {
		return nil
	}
	if err := p.connect(); err != nil {
		return err
	}
	return nil
}

// connect unconditionally sends an OpenReq packet and resets the receiver state.
func (p *AURPPeer) connect() error {
	now := time.Now()
	if _, err := p.send(p.Transport.NewOpenReqPacket(nil)); err != nil {
		p.logger.Error("AURP Peer: Couldn't send Open-Req packet", "error", err)
		return err
	}
	// TODO: clarify use of lastSend / sendRetries
	p.state.LastSend = now
	p.state.LastReconnect = now
	p.state.SendRetries = 0
	p.state.ReceiverState = ReceiverWaitForOpenRsp
	return nil
}

func (p *AURPPeer) handlePacket(ctx context.Context, pkt aurp.RoutingPacket) error {
	if !p.state.Enabled {
		return nil
	}

	dog := debugutil.Watchdog(ctx, p.logger, "AURPPeer handlePacket taking a long time!", "packet-type", reflect.TypeOf(pkt))
	defer dog()

	p.state.LastHeardFrom = time.Now()

	p.addToChatLog(pkt, false /* received */)

	header := pkt.AURPHeader()
	logger := p.logger.With(
		"conn-id", header.ConnectionID,
		"seq", header.Sequence,
		"cmd-code", header.CommandCode,
		"flags", header.Flags,
		"receiver-state", p.state.ReceiverState,
		"sender-state", p.state.SenderState,
	)

	switch pkt := pkt.(type) {
	case *aurp.OpenReqPacket:
		return p.handleOpenReq(ctx, logger, pkt)

	case *aurp.OpenRspPacket:
		return p.handleOpenRsp(logger, pkt)

	case *aurp.RIReqPacket:
		return p.handleRIReq(ctx, logger, pkt)

	case *aurp.RIRspPacket:
		return p.handleRIRsp(ctx, logger, pkt)

	case *aurp.RIAckPacket:
		return p.handleRIAck(ctx, logger, pkt)

	case *aurp.RIUpdPacket:
		return p.handleRIUpd(ctx, logger, pkt)

	case *aurp.RDPacket:
		return p.handleRD(ctx, logger, pkt)

	case *aurp.ZIReqPacket:
		return p.handleZIReq(logger, pkt)

	case *aurp.ZIRspPacket:
		return p.handleZIRsp(ctx, logger, pkt)

	case *aurp.GDZLReqPacket:
		return p.handleGDZLReq(logger, pkt)

	case *aurp.GDZLRspPacket:
		return p.handleGDZLRsp(logger, pkt)

	case *aurp.GZNReqPacket:
		return p.handleGZNReq(logger, pkt)

	case *aurp.GZNRspPacket:
		return p.handleGZNRsp(logger, pkt)

	case *aurp.TicklePacket:
		return p.handleTickle(logger, pkt)

	case *aurp.TickleAckPacket:
		return p.handleTickleAck(logger, pkt)

	default:
		logger.Error("AURP Peer: unknown routing information packet; dropping", "type", reflect.TypeOf(pkt))
		return nil
	}
}

func (p *AURPPeer) disconnectReceiver() {
	// "When establishing a one-way connection with a given data sender, a
	// data receiver using AURP-Tr must send an Open-Req that has a
	// different connection ID from that used in its last connection with
	// the data sender."
	// Hence, IncLocalConnID.
	p.Transport.IncLocalConnID()
	p.state.ReceiverState = ReceiverUnconnected
}

func (p *AURPPeer) disconnectSender(ctx context.Context) {
	p.Transport.SetRemoteConnID(0)
	p.state.SenderState = SenderUnconnected
	p.RouteTable.RemoveObserver(ctx, p)
}

func (p *AURPPeer) disconnect(ctx context.Context) {
	p.disconnectReceiver()
	p.disconnectSender(ctx)
}

// send encodes and sends pkt to the remote host.
func (p *AURPPeer) send(pkt aurp.Packet) (int, error) {
	// Record routing-type packets into the chatlog
	if rpkt, ok := pkt.(aurp.RoutingPacket); ok {
		p.addToChatLog(rpkt, true /* sent */)
	}

	var b bytes.Buffer
	if _, err := pkt.WriteTo(&b); err != nil {
		return 0, err
	}

	promLabels := prometheus.Labels{"peer": p.state.RemoteAddr.String()}
	aurpPacketsOutCounter.With(promLabels).Inc()
	aurpBytesOutCounter.With(promLabels).Add(float64(b.Len()))

	p.logger.Debug("AURP Peer: Sending", "pkt-type", reflect.TypeOf(pkt), "length", b.Len())
	return p.udpConn.WriteToUDP(b.Bytes(), &net.UDPAddr{IP: p.state.RemoteAddr, Port: 387})
}

func (p *AURPPeer) addToChatLog(pkt aurp.RoutingPacket, sent bool) {
	now := time.Now()
	p.state.ChatLog = append(p.state.ChatLog, ChatLogEntry{
		Packet:    pkt,
		Sent:      sent,
		Timestamp: now,
	})
	p.state.ChatLog = p.state.ChatLog[max(0, len(p.state.ChatLog)-chatLogLimit):]
}

type aurpPeerCommand interface {
	tagAURPPeerCommand()
}

type apCmdSetEnable struct {
	aurpPeerCommand
	enable bool
	done   chan<- struct{}
}

type apCmdDumpState struct {
	aurpPeerCommand
	withChatLog bool
	ret         chan<- *AURPPeerState
}

type apCmdAddPendingEvent struct {
	aurpPeerCommand
	ec    aurp.EventCode
	route *rtab.Route
}

type apCmdReconnect struct {
	aurpPeerCommand
	done chan<- struct{}
}
