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

// Package aurptab has the AURP peer table data structure.
package aurptab

import (
	"cmp"
	"context"
	_ "embed"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"slices"
	"sync"
	"text/template"
	"time"

	"drjosh.dev/jrouter/aurp"
	"drjosh.dev/jrouter/internal/mutil"
	"drjosh.dev/jrouter/router/aurppeer"
	"drjosh.dev/jrouter/router/rtab"
	"drjosh.dev/jrouter/status"
	"github.com/prometheus/client_golang/prometheus"
)

//go:embed chatlog.html.tmpl
var chatLogTmplSrc string

var chatLogTmpl = template.Must(template.New("chatlog").Funcs(status.FuncMap()).Parse(chatLogTmplSrc))

//go:embed peertable.html.tmpl
var peerTableTmplSrc string

var (
	ErrResolutionFailure = errors.New("failed to resolve address")
	ErrNotIPv4           = errors.New("not an IPv4 address")
	ErrLoopback          = errors.New("address matches our address")
)

// AURPPeerTable tracks connections to AURP peers.
type AURPPeerTable struct {
	logger *slog.Logger

	// shared amongst all peers, so convenient to have refs here
	udpConn   *net.UDPConn
	waitGroup *sync.WaitGroup
	routes    *rtab.RouteTable
	identity  aurp.IPDomainIdentifier

	mu            sync.RWMutex
	peersByIP     map[[4]byte]*aurppeer.AURPPeer // for dispatching packets
	peersByConfig map[string]*aurppeer.AURPPeer  // for reconnecting
	nextConnID    uint16
}

// NewAURPPeerTable creates a new AURP peer table.
func NewAURPPeerTable(ctx context.Context, logger *slog.Logger, udpConn *net.UDPConn, waitGroup *sync.WaitGroup, routes *rtab.RouteTable, identity aurp.IPDomainIdentifier) *AURPPeerTable {
	t := &AURPPeerTable{
		logger:        logger,
		udpConn:       udpConn,
		waitGroup:     waitGroup,
		routes:        routes,
		identity:      identity,
		peersByIP:     make(map[[4]byte]*aurppeer.AURPPeer),
		peersByConfig: make(map[string]*aurppeer.AURPPeer),
	}
	for t.nextConnID == 0 {
		t.nextConnID = uint16(rand.UintN(0x10000))
	}
	status.AddItem(ctx, "AURP Peers", peerTableTmplSrc, t.status)
	prometheus.MustRegister(t)
	return t
}

// EnableAll enables all peer handlers (thus creating connections, etc).
func (t *AURPPeerTable) EnableAll(ctx context.Context) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, peer := range t.peersByIP {
		peer.Enable(ctx)
	}
}

// LookupOrCreate resolves the address to an IP address and then looks for an
// existing peer with that IP adddress. If it is not found if creates a new
// peer. It returns an error if the address does not resolve to an IPv4 address,
// or it matches the identity of the router (so we don't connect to ourself).
func (t *AURPPeerTable) LookupOrCreate(
	ctx context.Context,
	logger *slog.Logger,
	wg *sync.WaitGroup,
	address string,
	fromConfig bool,
	remoteDI aurp.DomainIdentifier,
	startEnabled bool,
) (*aurppeer.AURPPeer, error) {

	// Do a DNS lookup to convert the address into an IP address
	raddr, err := net.ResolveIPAddr("ip4", address)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrResolutionFailure, err)
	}
	logger.Debug("Resolved address", "configured-addr", address, "raddr", raddr)

	// Conversion using To4 is necessary so that peers don't all collide in
	// the peersByIP map.
	raddr4 := raddr.IP.To4()
	if raddr4 == nil {
		logger.Warn("Resolved peer address is not an IPv4 address, skipping", "configured-addr", address, "raddr", raddr)
		return nil, fmt.Errorf("%v is %w", raddr.IP, ErrNotIPv4)
	}

	if raddr4.Equal(net.IP(t.identity)) {
		return nil, fmt.Errorf("%w [%v]", ErrLoopback, raddr.IP)
	}

	key := [4]byte(raddr4)

	// Start by referring to the remote side as the IP address we're about to
	// connect to.
	if remoteDI == nil {
		remoteDI = aurp.IPDomainIdentifier(raddr.IP)
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	// Already exists?
	if peer := t.peersByIP[key]; peer != nil {
		// TODO: anything missing here?
		if fromConfig {
			t.peersByConfig[address] = peer
		}
		return peer, nil
	}

	// Does not exist
	peer := aurppeer.New(
		logger,
		t.routes,
		aurp.NewTransport(t.identity, remoteDI, t.nextConnID, 0),
		address,
		raddr.IP,
		t.udpConn,
		startEnabled,
	)
	t.peersByIP[key] = peer
	if fromConfig {
		t.peersByConfig[address] = peer
	}
	t.nextConnID = aurp.Succ(t.nextConnID)

	// Every peer gets a goroutine
	wg.Go(func() { peer.Handle(ctx) })

	return peer, nil
}

// Lookup looks up the peer associated with this IP address. It returns an error
// if the address is not an IPv4 address.
func (t *AURPPeerTable) Lookup(raddr net.IP) (*aurppeer.AURPPeer, error) {
	raddr4 := raddr.To4()
	if len(raddr4) != 4 {
		return nil, fmt.Errorf("%v is %w", raddr, ErrNotIPv4)
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.peersByIP[[4]byte(raddr4)], nil
}

// ServeHTTP serves diagnostic pages for AURP peers, such as the chatlog.
func (t *AURPPeerTable) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Only the chat log so far
	ipStr := r.PathValue("ip")
	peer, err := t.Lookup(net.ParseIP(ipStr))
	if err != nil {
		http.Error(w, fmt.Sprintf("invalid address %q: %v", ipStr, err), http.StatusNotFound)
		return
	}
	if peer == nil {
		http.Error(w, fmt.Sprintf("peer %q not found", ipStr), http.StatusNotFound)
		return
	}
	state := peer.DumpState(context.TODO())

	if err := chatLogTmpl.Execute(w, state); err != nil {
		t.logger.Error("Executing chatlog template", "error", err)
	}
}

func (t *AURPPeerTable) status(ctx context.Context) (any, error) {
	var states []*aurppeer.AURPPeerState
	mutil.WithRLock(&t.mu, func() {
		for raddr, peer := range t.peersByIP {
			// DumpState should be snappy. If it's not, something weird is
			// happening with the peer goroutine.
			ctx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
			state := peer.DumpState(ctx)
			cancel()

			if state == nil {
				// Say it isn't running.
				// (It may actually be running, but perhaps deadlocked.)
				state = &aurppeer.AURPPeerState{
					Running:    false,
					RemoteAddr: net.IP(raddr[:]),
				}
			}
			states = append(states, state)
		}
	})
	slices.SortFunc(states, func(pa, pb *aurppeer.AURPPeerState) int {
		return cmp.Or(
			-cmp.Compare(
				bool2Int(pa.ReceiverState == aurppeer.ReceiverConnected),
				bool2Int(pb.ReceiverState == aurppeer.ReceiverConnected),
			),
			-cmp.Compare(
				bool2Int(pa.SenderState == aurppeer.SenderConnected),
				bool2Int(pb.SenderState == aurppeer.SenderConnected),
			),
			cmp.Compare(pa.ConfiguredAddr, pb.ConfiguredAddr),
			cmp.Compare(
				binary.BigEndian.Uint32(pa.RemoteAddr),
				binary.BigEndian.Uint32(pb.RemoteAddr),
			),
		)
	})
	return states, nil
}

// PeriodicallyAttemptConnections scans the peer table every 10 seconds looking
// for configured peers that are disconnected, and attempts to connect them.
func (t *AURPPeerTable) PeriodicallyAttemptConnections(ctx context.Context, logger *slog.Logger, wg *sync.WaitGroup) {
	ctx, setStatus, _ := status.AddSimpleItem(ctx, "Periodically Attempt Connections")
	setStatus("Running")
	defer setStatus("Stopped!")

	scanTicker := time.Tick(10 * time.Second)

	for {
		select {
		case <-ctx.Done():
			return

		case <-scanTicker:
			// continue below
		}

		t.mu.RLock()
		peers := maps.Clone(t.peersByConfig)
		t.mu.RUnlock()

		for confAddr, peer := range peers {
			// DumpState should be snappy. If it's not, don't bother.
			ctx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
			state := peer.DumpState(ctx)
			cancel()

			if state == nil || state.ReceiverState != aurppeer.ReceiverUnconnected {
				// It's connected, skip it.
				continue
			}

			if err := t.resolveAndReconnect(ctx, logger, wg, peer, confAddr); err != nil {
				t.logger.Warn("Couldn't attempt reconnection", "configured-addr", confAddr, "error", err)
			}
		}
	}
}

func (t *AURPPeerTable) resolveAndReconnect(ctx context.Context, logger *slog.Logger, wg *sync.WaitGroup, oldPeer *aurppeer.AURPPeer, confAddr string) error {
	// Resolve the address, see if we have it in stock.
	newPeer, err := t.LookupOrCreate(ctx, logger, wg,
		confAddr,
		true, /* it was originally from config */
		oldPeer.Transport.RemoteDI(),
		true, /* start enabled; there's nothing to delay for */
	)
	if err != nil {
		return err
	}

	if oldPeer == newPeer {
		// Great, just tell it to try reconnecting.
		oldPeer.Reconnect(ctx)
		return nil
	}

	// The resolved address changed. The old peer is probably disconnected
	// (think dynamic IP / dynamic DNS scenario).
	// Disable the old peer and enable the new peer.
	oldPeer.Disable(ctx)
	newPeer.Enable(ctx)

	return nil
}

// bool2Int maps false to 0 and true to 1.
func bool2Int(b bool) int {
	if b {
		return 1
	}
	return 0
}
