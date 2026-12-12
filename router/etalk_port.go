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
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"reflect"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"drjosh.dev/jrouter/atalk"
	"drjosh.dev/jrouter/atalk/ddp"
	"drjosh.dev/jrouter/internal/mutil"
	"drjosh.dev/jrouter/internal/set"
	"drjosh.dev/jrouter/router/rtab"
	"drjosh.dev/jrouter/status"
	"github.com/google/gopacket/pcap"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sfiera/multitalk/pkg/ethernet"
	"github.com/sfiera/multitalk/pkg/ethertalk"
)

// Limit on number of packets buffered while AARP resolves an address
const maxOutboxSize = 1000

// Buffered packets that are too old are dropped.
const outboxTimeout = 10 * time.Second

const outboxStatusTemplate = `
Status: {{.Status}}<br/>
{{with .Outboxes}}
<table>
	<thead><tr>
		<th>DDP addr</th>
		<th>Last packet</th>
		<th>Outbox size</th>
	</tr></thead>
	<tbody>
{{range .}}
		<tr>
			<td>{{.Addr.Network}}.{{.Addr.Node}}</td>
			<td>{{.LastTS | ago}}</td>
			<td>{{.Len}}</td>
		</tr>
{{end}}
	</tbody>
</table>
{{end}}
`

var errPortNotReady = errors.New("port not ready")

// RouterMode defines how an EtherTalk port learns its network configuration.
type RouterMode string

const (
	// RouterModeSeed means this port is authoritative for network/zone config.
	RouterModeSeed RouterMode = "seed"

	// RouterModeSoftSeed means this port asks a seed router for the config,
	// but acts as the seed itself if none answers.
	RouterModeSoftSeed RouterMode = "soft-seed"

	// RouterModeNonSeed means this port must learn the config from a seed
	// router, and fails if none answers.
	RouterModeNonSeed RouterMode = "non-seed"
)

// EtherTalkPort is all the data and helpers needed for EtherTalk on one port.
type EtherTalkPort struct {
	// General references to broader things
	router *Router

	// Port-specific things
	logger          *slog.Logger
	pcapHandle      *pcap.Handle
	aarpMachine     *AARPMachine
	incomingCh      chan *ddp.ExtPacket
	myAddr          ddp.Addr
	device          string
	ethernetAddr    ethernet.Addr
	netStart        ddp.Network
	netEnd          ddp.Network
	defaultZoneName string
	availableZones  *set.SSet[string]
	ziAccumulators  map[ddp.Addr]*rtab.ZIAccumulator // peer router -> zone info

	// Router mode. In soft-seed and non-seed modes, netStart, netEnd,
	// defaultZoneName and availableZones are replaced by InitializeSoftSeed
	// with what the segment's seed router reports, before the port runs.
	routerMode     RouterMode
	configuredZone string // zone_name from the config, asked for in GetNetInfo
	networkLearned bool   // network info came from another seed router

	// Closed when the port is ready to send general traffic
	readyCh chan struct{}

	// Outbound packet queueing
	outboxesMu        sync.Mutex
	outboxes          map[<-chan struct{}]*outbox
	outboxesChangedCh chan struct{}
}

// NewEtherTalkPort defines a new EtherTalk port for the router.
func (router *Router) NewEtherTalkPort(
	ctx context.Context,
	device string,
	ethernetAddr ethernet.Addr,
	netStart ddp.Network,
	netEnd ddp.Network,
	defaultZoneName string,
	availableZones set.Set[string],
	pcapHandle *pcap.Handle,
	routerMode RouterMode,
) *EtherTalkPort {
	if routerMode == "" {
		routerMode = RouterModeSeed
	}

	port := &EtherTalkPort{
		// Add router to port
		router: router,

		incomingCh:      make(chan *ddp.ExtPacket, 1024), // arbitrary capacity
		logger:          router.Logger.With("device", device),
		device:          device,
		ethernetAddr:    ethernetAddr,
		netStart:        netStart,
		netEnd:          netEnd,
		defaultZoneName: defaultZoneName,
		availableZones:  set.MakeSSet[string](),
		pcapHandle:      pcapHandle,
		ziAccumulators:  map[ddp.Addr]*rtab.ZIAccumulator{},
		routerMode:      routerMode,
		configuredZone:  defaultZoneName,

		readyCh: make(chan struct{}),

		outboxes:          make(map[<-chan struct{}]*outbox),
		outboxesChangedCh: make(chan struct{}, 1),
	}
	port.availableZones.Add(availableZones)

	// Add port to router
	router.Ports = append(router.Ports, port)

	// Add AARP to port
	port.aarpMachine = NewAARPMachine(port.logger, port, ethernetAddr)

	// Seed ports know their network now. Soft-seed and non-seed ports add
	// their route in InitializeSoftSeed, once the network is known.
	if routerMode == RouterModeSeed {
		if err := port.addToRouteTable(ctx); err != nil {
			port.logger.Error("Couldn't add EtherTalk port to the route table", "error", err)
			os.Exit(1)
		}
	}
	return port
}

// addToRouteTable adds the port's network and zones to the route table.
func (port *EtherTalkPort) addToRouteTable(ctx context.Context) error {
	if _, err := port.router.RouteTable.UpsertRoute(ctx, port, true /* extended */, port.netStart, port.netEnd, 0); err != nil {
		return fmt.Errorf("creating route for EtherTalk port: %w", err)
	}
	if err := port.router.RouteTable.SetZones(ctx, port, port.netStart, port.availableZones.ToSet()); err != nil {
		return fmt.Errorf("setting zones for EtherTalk port: %w", err)
	}
	return nil
}

// RouterMode returns the port's configured router mode.
func (port *EtherTalkPort) RouterMode() RouterMode { return port.routerMode }

// Device returns the port's network device name.
func (port *EtherTalkPort) Device() string { return port.device }

// IsSeedRouter reports whether this port answers ZIP GetNetInfo requests:
// always in seed mode, and in soft-seed mode only if no other seed router
// answered at startup.
func (port *EtherTalkPort) IsSeedRouter() bool {
	return port.routerMode == RouterModeSeed ||
		(port.routerMode == RouterModeSoftSeed && !port.networkLearned)
}

// SendPackets runs a loop that waits for AARP resolutions to complete, and once
// they are, transmit packets that were buffered.
func (port *EtherTalkPort) SendPackets(ctx context.Context) {
	var statusStr atomic.Value
	statusStr.Store("Initialising")
	ctx, _ = status.AddItem(ctx,
		"Send packets (Outbox)",
		outboxStatusTemplate,
		func(ctx context.Context) (any, error) {
			return map[string]any{
				"Status":   statusStr.Load(),
				"Outboxes": port.dumpOutboxes(),
			}, nil
		},
	)
	defer statusStr.Store("EtherTalkPort SendPackets goroutine exited!")

	resolveTicker := time.Tick(aarpRequestRetransmit)

	for {
		// First time I'm using [reflect.Select]!
		cases := []reflect.SelectCase{
			0: {Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ctx.Done())},
			1: {Dir: reflect.SelectRecv, Chan: reflect.ValueOf(port.outboxesChangedCh)},
		}
		mutil.WithLock(&port.outboxesMu, func() {
			if len(port.outboxes) == 0 {
				statusStr.Store("No outboxes pending")
				return
			}

			statusStr.Store(fmt.Sprintf("Waiting on %d address resolutions", len(port.outboxes)))
			// 2: case <-resolveTicker
			cases = append(cases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(resolveTicker)})
			// 3 to N: case <-waitCh
			for waitCh := range port.outboxes {
				cases = append(cases, reflect.SelectCase{
					Dir: reflect.SelectRecv, Chan: reflect.ValueOf(waitCh),
				})
			}
		})

		chosen, _, _ := reflect.Select(cases)
		switch chosen {
		case 0: // <-ctx.Done()
			statusStr.Store("Context cancelled!")
			return

		case 1: // <-port.outboxesChangedCh:
			// Rebuild the list of channels to wait on.
			statusStr.Store("Refreshing pending outboxes...")
			continue

		case 2: // <-resolveTicker.C
			statusStr.Store("Resending AARP requests...")
			if err := port.resendAARPRequests(); err != nil {
				port.logger.Error("EtherTalk/AARP: broadcasting request", "error", err)
				return
			}
			continue

		default:
			// continue below
		}

		ob, destEth := port.outboxPop(cases[chosen].Chan.Interface().(<-chan struct{}))
		if ob == nil || len(ob.packets) == 0 {
			continue
		}

		statusStr.Store(fmt.Sprintf("Sending buffered packets to %d.%d at %v...", ob.addr.Network, ob.addr.Node, destEth))
		for _, pkt := range ob.packets {
			if err := port.send(destEth, pkt); err != nil {
				port.logger.Error("EtherTalk: couldn't send packet", "error", err)
				return
			}
		}
	}
}

// ProcessPackets handles AppleTalk packets. It waits for AARP to settle on an address
// before handling packets.
func (port *EtherTalkPort) ProcessPackets(ctx context.Context) {
	ctx, setStatus, _ := status.AddSimpleItem(ctx, "Process packets")
	defer setStatus("EtherTalkPort ProcessPackets goroutine exited!")
	setStatus("Awaiting startup")

	assignedCh := port.aarpMachine.Assigned() // set to nil once ready
	for {
		select {
		case <-ctx.Done():
			return

		case <-assignedCh:
			setStatus("Marking port ready")
			myAddr, _ := port.aarpMachine.Address()
			port.myAddr = myAddr.Proto
			// We can now handle more interesting traffic now that we have a
			// non-tentative address.
			close(port.readyCh)
			assignedCh = nil // skip this case in future

		case ddpIn := <-port.incomingCh:
			// Wait for the port to become ready
			select {
			case <-port.readyCh:
				// continue below
			default:
				port.logger.Debug("Received a DDP packet, but port is not yet ready for general traffic. Dropping")
				continue
			}

			setStatus("Handling DDP packet")

			// Packet for our network, or some other network?
			// "The network number 0 is reserved to mean unknown; by default
			// it specifies the local network to which the node is
			// connected. Packets whose destination network number is 0 are
			// addressed to a node on the local network."
			if ddpIn.DstNet != ddp.NetworkLocal && !(ddpIn.DstNet >= port.netStart && ddpIn.DstNet <= port.netEnd) {
				// Is it for a network in the routing table?
				if err := port.router.Forward(ctx, ddpIn); err != nil {
					port.logger.Error("DDP: Couldn't forward packet", "error", err)
				}
				continue
			}

			// Input the packet, might be for us.
			port.input(ctx, ddpIn)
		}
	}
}

// input handles packets addressed to the router itself (including broadcast).
func (port *EtherTalkPort) input(ctx context.Context, ddpIn *ddp.ExtPacket) {
	// To me?
	// "Node ID 0 indicates any router on the network"- I'm a router
	// "node ID $FF indicates either a network-wide or zone-specific
	// broadcast"- that's relevant
	switch ddpIn.DstNode {
	case ddp.NodeAnyRouter, ddp.NodeBroadcast:
		// Any-router or broadcast on any network in the network range.
		// continue below

	case port.myAddr.Node:
		// Addressed to us (as in our network/node) specifically?
		if ddpIn.DstNet != port.myAddr.Network {
			// no, drop the packet
			return
		}
		// yes, continue below

	default:
		// otherwise drop the packet.
		return
	}

	switch ddpIn.DstSocket {
	case ddp.SocketRTMP:
		if err := port.HandleRTMP(ctx, ddpIn); err != nil {
			port.logger.Error("RTMP: Couldn't handle packet", "error", err)
		}

	case ddp.SocketNBP:
		if err := port.HandleNBP(ctx, ddpIn); err != nil {
			port.logger.Error("NBP: Couldn't handle packet", "error", err)
		}

	case ddp.SocketAEP:
		if err := port.router.HandleAEP(ctx, ddpIn); err != nil {
			port.logger.Error("AEP: Couldn't handle packet", "error", err)
		}

	case ddp.SocketZIP:
		if err := port.HandleZIP(ctx, ddpIn); err != nil {
			port.logger.Error("ZIP: Couldn't handle packet", "error", err)
		}

	default:
		port.logger.Error("DDP: No handler for socket", "dst-socket", ddpIn.DstSocket)
	}
}

// ReadPackets runs a loop that reads AARP or AppleTalk packets from the network
// device, and sends them either to the AARP machine or to the Run goroutine.
func (port *EtherTalkPort) ReadPackets(ctx context.Context) {
	ctx, setStatus, _ := status.AddSimpleItem(ctx, "Read packets")
	defer setStatus("EtherTalkPort ReadPackets goroutine exited!")
	setStatus(fmt.Sprintf("Listening on %s", port.device))

	for {
		if ctx.Err() != nil {
			return
		}

		rawPkt, _, err := port.pcapHandle.ReadPacketData()
		if errors.Is(err, pcap.NextErrorTimeoutExpired) {
			continue
		}
		if errors.Is(err, io.EOF) || errors.Is(err, pcap.NextErrorNoMorePackets) {
			return
		}
		if err != nil {
			port.logger.Error("Couldn't read AppleTalk / AARP packet data", "error", err)
			return
		}

		ethFrame := new(ethertalk.Packet)
		if err := ethertalk.Unmarshal(rawPkt, ethFrame); err != nil {
			atalkInvalidPacketsInCounter.With(prometheus.Labels{"port": port.device}).Inc()
			port.logger.Error("Couldn't unmarshal EtherTalk frame", "error", err)
			continue
		}

		// Ignore if sent by me
		if ethFrame.Src == port.ethernetAddr {
			continue
		}

		switch ethFrame.SNAPProto {
		case ethertalk.AARPProto:
			promLabels := prometheus.Labels{"port": port.device}
			aarpPacketsInCounter.With(promLabels).Inc()
			aarpBytesInCounter.With(promLabels).Add(float64(len(rawPkt)))

			port.aarpMachine.Handle(ctx, ethFrame)

		case ethertalk.AppleTalkProto:
			payload := ethFrame.Payload

			ddpIn, err := ddp.Unmarshal(payload, false)
			if err != nil {
				port.logger.Error("Couldn't unmarshal DDP packet", "error", err)
				continue
			}

			promLabels := prometheus.Labels{
				"port":       port.device,
				"src_net":    strconv.Itoa(int(ddpIn.SrcNet)),
				"src_node":   strconv.Itoa(int(ddpIn.SrcNode)),
				"src_socket": strconv.Itoa(int(ddpIn.SrcSocket)),
				"dst_net":    strconv.Itoa(int(ddpIn.DstNet)),
				"dst_node":   strconv.Itoa(int(ddpIn.DstNode)),
				"dst_socket": strconv.Itoa(int(ddpIn.DstSocket)),
				"proto":      strconv.Itoa(int(ddpIn.Proto)),
			}
			atalkPacketsInCounter.With(promLabels).Inc()
			atalkBytesInCounter.With(promLabels).Add(float64(len(rawPkt)))

			// port.Logger.Debug(fmt.Sprintf("DDP: src (%d.%d s %d) dst (%d.%d s %d) proto %d data len %d",
			// 	ddpIn.SrcNet, ddpIn.SrcNode, ddpIn.SrcSocket,
			// 	ddpIn.DstNet, ddpIn.DstNode, ddpIn.DstSocket,
			// 	ddpIn.Proto, len(ddpIn.Data)))

			// Glean address info for AMT, but only if SrcNet is our net
			// (If it's not our net, then it was routed from elsewhere, and
			// we'd be filling the AMT with entries for a router.)
			if ddpIn.SrcNet >= port.netStart && ddpIn.SrcNet <= port.netEnd {
				srcAddr := ddp.Addr{Network: ddpIn.SrcNet, Node: ddpIn.SrcNode}
				port.aarpMachine.learn(srcAddr, ethFrame.Src)
				// port.Logger.Debug(fmt.Sprintf("DDP: Gleaned that %d.%d -> %v", srcAddr.Network, srcAddr.Node, ethFrame.Src))
			}

			// Accept the packet for processing.
			select {
			case <-ctx.Done():
				return
			case port.incomingCh <- ddpIn:
				// handed over to ProcessPackets
			}

		default:
			port.logger.Error("Read unknown packet",
				"ethernet-src", ethFrame.Src,
				"ethernet-dst", ethFrame.Dst,
				"payload", ethFrame.Payload,
			)
		}
	}
}

// Send sends a DDP packet out this port to the destination node.
// If the destination address matches the router itself, it skips the network
// and is added to incomingCh directly.
// If pkt.DstNode = 0xFF, then the packet is broadcast.
func (port *EtherTalkPort) Send(ctx context.Context, pkt *ddp.ExtPacket) error {
	select {
	case <-port.readyCh:
		// continue below
	default:
		return errPortNotReady
	}

	// TODO: remove this hack !
	if pkt.DstNet == port.myAddr.Network && pkt.DstNode == port.myAddr.Node {
		port.incomingCh <- pkt
		return nil
	}

	if pkt.DstNode == ddp.NodeBroadcast {
		return port.send(ethertalk.AppleTalkBroadcast, pkt)
	}

	addr := ddp.Addr{Network: pkt.DstNet, Node: pkt.DstNode}
	destEth, waitCh := port.aarpMachine.lookupOrWait(addr)
	if waitCh == nil {
		// Cached address still valid
		return port.send(destEth, pkt)
	}

	port.outboxPush(waitCh, addr, pkt)
	return nil
}

// Address returns the router's DDP address in the network on this port.
// port is not yet ready, it returns the zero address and false.
func (port *EtherTalkPort) Address() (ddp.Addr, bool) {
	select {
	case <-port.readyCh:
		return port.myAddr, true
	default:
		return ddp.Addr{}, false
	}
}

// RunAARP runs the AARP state machine.
func (port *EtherTalkPort) RunAARP(ctx context.Context) (err error) {
	return port.aarpMachine.Run(ctx)
}

// ZoneMulticast broadcasts the DDP packet to a zone multicast hwaddr.
// The specific address used is computed from the zone name.
func (port *EtherTalkPort) ZoneMulticast(zone string, pkt *ddp.ExtPacket) error {
	select {
	case <-port.readyCh:
		return port.send(atalk.MulticastAddr(zone), pkt)
	default:
		return errPortNotReady
	}
}

// Forward is another name for Send.
// (EtherTalk ports can be used as a route target.)
func (port *EtherTalkPort) Forward(ctx context.Context, pkt *ddp.ExtPacket) error {
	return port.Send(ctx, pkt)
}

// RouteTargetKey returns "EtherTalkPort|device name".
func (port *EtherTalkPort) RouteTargetKey() string {
	return "EtherTalkPort|" + port.device
}

// Class returns TargetClassDirect.
func (port *EtherTalkPort) Class() rtab.TargetClass { return rtab.TargetClassDirect }

func (port *EtherTalkPort) String() string {
	return port.device
}

const portStatusTmpl = `Device: {{.Device}}<br/>
Router mode: {{.RouterMode}}{{if .Learned}} (network learned from seed router){{else if .Seed}} (acting as seed){{end}}<br/>
Ethernet address: {{.EthernetAddr}}<br/>
AppleTalk network: {{.NetStart}}{{if ne .NetStart .NetEnd}}-{{.NetEnd}}{{end}} (extended)<br/>
Available zones (default zone in bold): <ul>{{range .AvailZones}}<li{{if eq . $.DefaultZone}} style="font-weight:bold"{{end}}>{{.}}</li>{{end}}</ul><br/>`

// StatusCtx returns a context with a new status grouping specifically for this
// port.
func (port *EtherTalkPort) StatusCtx(ctx context.Context) context.Context {
	ctx, _ = status.AddItem(ctx, "EtherTalk on "+port.device, portStatusTmpl, func(context.Context) (any, error) {
		return map[string]any{
			"Device":       port.device,
			"RouterMode":   port.routerMode,
			"Learned":      port.networkLearned,
			"Seed":         port.IsSeedRouter(),
			"EthernetAddr": port.ethernetAddr,
			"NetStart":     port.netStart,
			"NetEnd":       port.netEnd,
			"DefaultZone":  port.defaultZoneName,
			"AvailZones":   port.availableZones.ToSlice(),
		}, nil
	},
	)
	return ctx
}

// send is used to send EtherTalk packets. dstEth is either the destination node
// or another AppleTalk router that will forward the packet. Or it's a broadcast
// packet and dstEth should be a broadcast hwaddr.
func (port *EtherTalkPort) send(dstEth ethernet.Addr, ddpOut *ddp.ExtPacket) error {
	payload, err := ddpOut.Marshal()
	frameOut := ethertalk.Packet{
		Dst:        dstEth,
		Src:        port.ethernetAddr,
		Size:       ethertalk.LinkHeaderSize + ethertalk.SNAPProtoSize + uint16(len(payload)),
		LinkHeader: ethertalk.SNAP,
		SNAPProto:  ethertalk.AppleTalkProto,
		Payload:    payload,
	}

	frameOutRaw, err := ethertalk.Marshal(frameOut)
	if err != nil {
		return err
	}
	if len(frameOutRaw) < 64 {
		frameOutRaw = append(frameOutRaw, make([]byte, 64-len(frameOutRaw))...)
	}

	promLabels := prometheus.Labels{
		"port":       port.device,
		"src_net":    strconv.Itoa(int(ddpOut.SrcNet)),
		"src_node":   strconv.Itoa(int(ddpOut.SrcNode)),
		"src_socket": strconv.Itoa(int(ddpOut.SrcSocket)),
		"dst_net":    strconv.Itoa(int(ddpOut.DstNet)),
		"dst_node":   strconv.Itoa(int(ddpOut.DstNode)),
		"dst_socket": strconv.Itoa(int(ddpOut.DstSocket)),
		"proto":      strconv.Itoa(int(ddpOut.Proto)),
	}
	atalkPacketsOutCounter.With(promLabels).Inc()
	atalkBytesOutCounter.With(promLabels).Add(float64(len(frameOutRaw)))

	return port.pcapHandle.WritePacketData(frameOutRaw)
}

type outbox struct {
	packets []*ddp.ExtPacket
	addr    ddp.Addr // may the packet address or next-hop router address
	lastTS  time.Time
}

// outboxPush adds packets to the outbox.
func (port *EtherTalkPort) outboxPush(waitCh <-chan struct{}, addr ddp.Addr, pkt *ddp.ExtPacket) {
	now := time.Now()

	port.outboxesMu.Lock()
	defer port.outboxesMu.Unlock()
	ob := port.outboxes[waitCh]
	if ob != nil {
		// Add more packets to the existing outbox.
		ob.packets = append(ob.packets, pkt)
		ob.lastTS = now

		// Drop packets to remain within max size.
		if obLen := len(ob.packets); obLen > maxOutboxSize {
			drop := obLen - maxOutboxSize
			ob.packets = ob.packets[drop:]
			port.logger.Warn("EtherTalk: packet outbox overflow, dropping packets to stay within max size",
				"dst-net", addr.Network,
				"dst-node", addr.Node,
				"drop", drop,
			)
		}
		return
	}

	// Create a new outbox
	ob = &outbox{
		packets: []*ddp.ExtPacket{pkt},
		addr:    addr,
		lastTS:  now,
	}
	port.outboxes[waitCh] = ob

	// New outbox pending AARP resolution, so get the ball rolling.
	if err := port.aarpMachine.request(addr); err != nil {
		port.logger.Error("EtherTalk/AARP: broadcasting request", "error", err)
	}

	// Notify the Outbox goroutine that there's a new outbox.
	// Don't block (when the channel is full, there's already a new outbox,
	// and it creates the whole slice each time).
	select {
	case port.outboxesChangedCh <- struct{}{}:
	default:
	}
}

// outboxPop retrieves an outbox that can be processed.
func (port *EtherTalkPort) outboxPop(waitCh <-chan struct{}) (*outbox, ethernet.Addr) {
	port.outboxesMu.Lock()
	defer port.outboxesMu.Unlock()

	ob := port.outboxes[waitCh]
	delete(port.outboxes, waitCh)

	// it was resolved!
	destEth, newWaitCh := port.aarpMachine.lookupOrWait(ob.addr)
	if newWaitCh == nil {
		return ob, destEth
	}

	// oh no! actually it wasn't resolved...
	// this should pretty much never happen because the AARP
	// timeout is 10x longer than the outbox ticker
	// But drop the outbox if it is stale.
	if time.Since(ob.lastTS) > outboxTimeout {
		port.logger.Warn("EtherTalk: dropping stale buffered packets",
			"dst-net", ob.addr.Network,
			"dst-node", ob.addr.Node,
			"drop", len(ob.packets),
		)
		return nil, destEth
	}
	// Put the outbox back, under the new wait channel.
	port.outboxes[newWaitCh] = ob
	return nil, destEth
}

// resendAARPRequests removes stale outboxes, and retransmits AARP requests for
// every remaining pending outbox.
func (port *EtherTalkPort) resendAARPRequests() error {
	port.outboxesMu.Lock()
	defer port.outboxesMu.Unlock()
	for waitCh, ob := range port.outboxes {
		// Drop stale outboxes.
		if time.Since(ob.lastTS) > outboxTimeout {
			delete(port.outboxes, waitCh)
			port.logger.Warn("EtherTalk: dropping stale buffered packets",
				"dst-net", ob.addr.Network,
				"dst-node", ob.addr.Node,
				"drop", len(ob.packets),
			)
			return nil
		}
		// Outbox not stale, so re-send AARP request.
		if err := port.aarpMachine.request(ob.addr); err != nil {
			return err
		}
	}
	return nil
}

type outboxSummary struct {
	Addr   ddp.Addr
	LastTS time.Time
	Len    int
}

// dumpOutboxes creates a slice of outbox summaries.
func (port *EtherTalkPort) dumpOutboxes() []outboxSummary {
	port.outboxesMu.Lock()
	defer port.outboxesMu.Unlock()
	obs := make([]outboxSummary, 0, len(port.outboxes))
	for _, ob := range port.outboxes {
		obs = append(obs, outboxSummary{
			Addr:   ob.addr,
			LastTS: ob.lastTS,
			Len:    len(ob.packets),
		})
	}
	return obs
}
