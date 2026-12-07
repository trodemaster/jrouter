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
	"log/slog"

	"drjosh.dev/jrouter/atalk/ddp"
	"drjosh.dev/jrouter/aurp"
	"drjosh.dev/jrouter/router/aurptab"
	"drjosh.dev/jrouter/router/rtab"
)

// Router implements the core routing logic.
type Router struct {
	// Utility
	Logger *slog.Logger

	// (Mostly) static configuration
	Config   *Config
	Identity aurp.IPDomainIdentifier // resolved from configuration or default

	// Dynamic information
	RouteTable *rtab.RouteTable
	Ports      []*EtherTalkPort
	AURPPeers  *aurptab.AURPPeerTable
}

// Forward increments the hop count, then outputs the packet in the direction
// of the destination.
func (rtr *Router) Forward(ctx context.Context, ddpOut *ddp.ExtPacket) error {
	// Check and adjust the Hop Count
	if ddpOut.HopCount >= ddp.MaxRouteDistance {
		return fmt.Errorf("hop count exceeded limit (%d >= %d)", ddpOut.HopCount, ddp.MaxRouteDistance)
	}
	ddpOut.HopCount++

	return rtr.Output(ctx, ddpOut)
}

// Output outputs the packet in the direction of the destination.
// (It does not check or adjust the hop count.)
func (rtr *Router) Output(ctx context.Context, ddpOut *ddp.ExtPacket) error {
	route := rtr.RouteTable.Lookup(ddpOut.DstNet)
	if route == nil {
		return fmt.Errorf("no route for packet (dstnet %d); dropping packet", ddpOut.DstNet)
	}

	return route.Target.Forward(ctx, ddpOut)
}
