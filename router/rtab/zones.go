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
	"reflect"
	"slices"
	"sync"

	"drjosh.dev/jrouter/atalk/ddp"
	"drjosh.dev/jrouter/atalk/zip"
	"drjosh.dev/jrouter/internal/chutil"
	"drjosh.dev/jrouter/internal/mutil"
	"drjosh.dev/jrouter/internal/set"
	"drjosh.dev/jrouter/router/debugutil"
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

// Add accumulates all the tuples in the slice.
func (a *ZIAccumulator) Add[S ~[]zip.ZoneTuple](tuples S) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.have += len(tuples)
	for _, zt := range tuples {
		if a.zonesByNet[zt.Network] == nil {
			a.zonesByNet[zt.Network] = set.MakeSet(zt.Name)
			continue
		}
		a.zonesByNet[zt.Network].Insert(zt.Name)
	}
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
	dog := debugutil.Watchdog(ctx, rt.logger, "RouteTable SetZones taking a long time!", "target", reflect.TypeOf(target), "net-start", netStart)
	defer dog()

	ret := make(chan error, 1)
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
	mutil.WithLock(&r.mu, func() {
		r.zones = zones
	})

	// Update netsByZone
	for z := range zones {
		// Ensure the network is present in the zone.
		if rt.netsByZone[z] == nil {
			rt.netsByZone[z] = make(set.Set[ddp.Network])
		}
		rt.netsByZone[z].Insert(r.NetStart())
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
	dog := debugutil.Watchdog(ctx, rt.logger, "RouteTable RoutesForZone taking a long time!", "zone", zone)
	defer dog()

	ret := make(chan []*Route, 1)
	rt.commands <- rtCmdRoutesForZone{
		zone: zone,
		ret:  ret,
	}
	return chutil.Recv(ctx, ret)
}

func (rt *RouteTable) routesForZone(zone string) []*Route {
	nets := rt.netsByZone[zone]
	var out []*Route

	// We want routes we can actually use, but perhaps more importantly, only
	// the best (lowest distance) valid route per network. This may mean some
	// networks where _some_ route has the zone will be filtered out, because
	// the _best_ route for the network _isn't_ advertising the zone.
	for n := range nets {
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
	dog := debugutil.Watchdog(ctx, rt.logger, "RouteTable AllZoneNames taking a long time!")
	defer dog()

	ret := make(chan []string, 1)
	rt.commands <- rtCmdAllZoneNames{ret: ret}
	return chutil.Recv(ctx, ret)
}

func (rt *RouteTable) allZoneNames() []string {
	return slices.Sorted(func(yield func(string) bool) {
		// For all zones and their supporting networks...
		for zn, nets := range rt.netsByZone {
			// Check that at least one of the networks has a best route that is
			// advertising the zone.
			for n := range nets {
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
