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

package rtab

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"

	"drjosh.dev/jrouter/atalk/ddp"
	"drjosh.dev/jrouter/internal/chutil"
	"drjosh.dev/jrouter/internal/mutil"
	"drjosh.dev/jrouter/internal/set"
)

// ZIAccumulator combines the information from multiple extended ZIP Reply
// or ZI-Rsp packets.
type ZIAccumulator struct {
	mu           sync.Mutex
	have, target int
	zonesByNet   map[ddp.Network]set.Set[string]
}

// NewZIAccumulator creates a new ZIAccumulator.
func NewZIAccumulator(target int) *ZIAccumulator {
	return &ZIAccumulator{
		target:     target,
		zonesByNet: make(map[ddp.Network]set.Set[string]),
	}
}

func (a *ZIAccumulator) Add(n ddp.Network, z string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.have++
	if a.zonesByNet[n] == nil {
		a.zonesByNet[n] = set.MakeSet(z)
		return
	}
	a.zonesByNet[n].Insert(z)
}

func (a *ZIAccumulator) All(yield func(ddp.Network, set.Set[string]) bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	maps.All(a.zonesByNet)(yield)
}

func (a *ZIAccumulator) Done() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.have >= a.target
}

// SetZones sets the zones associated with a route. It assumes the list of
// zone names is complete.
func (rt *RouteTable) SetZones(ctx context.Context, target RouteTarget, netStart ddp.Network, zones set.Set[string]) error {
	ret := make(chan error)
	rt.commands <- rtCmdSetZones{
		target:   target,
		netStart: netStart,
		zones:    zones,
		ret:      ret,
	}
	return chutil.RecvErr(ctx, ret)
}

func (rt *RouteTable) setZones(ctx context.Context, target RouteTarget, netStart ddp.Network, zones set.Set[string]) error {
	oldBest := rt.Lookup(netStart).Clone()

	r := rt.byKey[routeKey{target, netStart}]
	if r == nil {
		return fmt.Errorf("route (%v, %d) not found", target, netStart)
	}

	// Replace the zones in the route
	var oldZones set.Set[string]
	mutil.WithLock(&r.mu, func() {
		oldZones, r.zones = r.zones, zones
	})

	// Update reference counts
	for z := range zones {
		if oldZones.Contains(z) {
			// z was in the route before, it is still present.
			delete(oldZones, z)
			continue
		}
		// z is a new addition to the route. Increment the reference count.
		rt.netsByZoneRetain(z, r.NetStart())
	}
	for z := range oldZones {
		// z was removed from the route. Decrement the reference count.
		rt.netsByZoneRelease(z, r.NetStart())
	}

	// Setting the zones usually makes a route valid.
	rt.informObservers(ctx, oldBest, rt.updateBest(r.network))
	return nil
}

// ZonesForNetworks returns a map of network numbers to zone names in each.
// It only considers valid routes.
// This is used for handling ZIP Query and AURP ZI-Req.
// TODO: filter the responses depending who we're talking to
func (rt *RouteTable) ZonesForNetworks(networks []ddp.Network) map[ddp.Network][]string {
	zs := make(map[ddp.Network][]string)

	for _, n := range networks {
		best := rt.Lookup(n)
		if best == nil {
			continue
		}
		zs[n] = best.ZoneNames()
	}

	return zs
}

// RoutesForZone returns best routes for the zone name.
// (Zones can span multiple different networks.) This is used for handling
// NBP BrRq.
func (rt *RouteTable) RoutesForZone(ctx context.Context, zone string) []*Route {
	ret := make(chan []*Route, 1)
	rt.commands <- rtCmdRoutesForZone{
		zone: zone,
		ret:  ret,
	}
	return chutil.Recv(ctx, ret)
}

func (rt *RouteTable) routesForZone(zone string) []*Route {
	netsRC := rt.netsRCByZone[zone]
	if netsRC == nil {
		return nil
	}

	var out []*Route

	// We want routes we can actually use, but perhaps more importantly, only
	// the best (lowest distance) valid route per network. This may mean some
	// networks where _some_ route has the zone will be filtered out, because
	// the _best_ route for the network _isn't_ advertising the zone.
	for n := range netsRC {
		// rc itself will be at least 1, otherwise release deletes it
		if best := rt.Lookup(n); best.HasZone(zone) {
			out = append(out, best)
		}
	}
	return out
}

// AllZoneNames returns all zone names known to the router where the best route
// for each network is advertising the zone. This is used by the ZIP
// GetZoneList function.
func (rt *RouteTable) AllZoneNames(ctx context.Context) []string {
	ret := make(chan []string, 1)
	rt.commands <- rtCmdAllZoneNames{ret: ret}
	return chutil.Recv(ctx, ret)
}

func (rt *RouteTable) allZoneNames() []string {
	return slices.Sorted(func(yield func(string) bool) {
		// For all zones and their supporting networks...
		for zn, netsRC := range rt.netsRCByZone {
			// Check that at least one of the networks has a best route that is
			// advertising the zone.
			for n := range netsRC {
				// rc itself will be at least 1, otherwise release deletes it
				if rt.Lookup(n).HasZone(zn) {
					if !yield(zn) {
						return
					}
					break
				}
			}
		}
	})
}
