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
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"drjosh.dev/jrouter/atalk/ddp"
	"drjosh.dev/jrouter/status"
	"github.com/puzpuzpuz/xsync/v4"
)

const routingTableTemplate = `
<table>
	<thead><tr>
		<th>Network range</th>
		<th>Extended?</th>
		<th>Zone names</th>
		<th>Distance</th>
		<th>Last seen</th>
		<th>Valid?</th>
		<th>Target</th>
	</tr></thead>
	<tbody>
{{range $route := . }}
	<tr>
		<td>{{$route.NetStart}}{{if not (eq $route.NetStart $route.NetEnd)}} - {{$route.NetEnd}}{{end}}</td>
		<td>{{if $route.Extended}}extended{{else}}non-extended{{end}}</td>
		<td><ul>{{range $route.ZoneNames}}<li>{{.}}</li>{{end}}</ul></td>
		<td>{{$route.Distance}}</td>
		<td>{{$route.LastSeen | ago}}</td>
		<td class="{{if $route.Valid}}green{{else}}red{{end}}">{{if $route.Valid}}valid{{else}}stale{{end}}</td>
		<td>{{$route.Target}}</td>
	</tr>
{{end}}
	</tbody>
</table>
`

// RouteTable is an in-memory database of routes.
type RouteTable struct {
	// byNetwork is used for packet forwarding, so it uses very fine-
	// grained locking and structures per network number. (There are only 2^16
	// of them, on a modern system that's tiny.)
	byNetwork [1 << 16]network

	// byKey is the primary store of current routes.
	byKey *xsync.Map[RouteKey, *Route]

	// byTarget collects routes by target.
	byTarget *xsync.Map[RouteTarget, *SSet[*Route]]

	// netsRCByZone provides a reverse mapping of zone names to networks.
	// A zone can be present in multiple networks.
	// (Whether or not a network can actually handle a zone depends on whether
	// the best route for that network is advertising the zone.)
	// Each network is represented by a reference count of routes supplying the
	// zone/network combination.
	netsRCByZone *xsync.Map[string, *xsync.Map[ddp.Network, int]]

	// observers can observe changes to routing information
	observers *SSet[RouteTableObserver]
}

// NewRouteTable initialises a new empty route table.
func NewRouteTable(ctx context.Context) *RouteTable {
	rt := &RouteTable{
		observers:    MakeSSet[RouteTableObserver](),
		byKey:        xsync.NewMap[RouteKey, *Route](),
		byTarget:     xsync.NewMap[RouteTarget, *SSet[*Route]](),
		netsRCByZone: xsync.NewMap[string, *xsync.Map[ddp.Network, int]](),
	}

	status.AddItem(ctx, "Routing table", routingTableTemplate, func(context.Context) (any, error) {
		rs := rt.Dump()
		slices.SortFunc(rs, func(ra, rb *Route) int {
			return cmp.Compare(ra.NetStart, rb.NetStart)
		})
		return rs, nil
	})
	return rt
}

// AddObserver adds a route table observer.
func (rt *RouteTable) AddObserver(obs RouteTableObserver) {
	rt.observers.Insert(obs)
}

// RemoveObserver removes a route table observer.
func (rt *RouteTable) RemoveObserver(obs RouteTableObserver) {
	rt.observers.Delete(obs)
}

// Dump returns all routes in the table.
func (rt *RouteTable) Dump() (allRoutes []*Route) {
	for _, r := range rt.byKey.All() {
		allRoutes = append(allRoutes, r)
	}
	return allRoutes
}

// Lookup returns the best valid route for the network number. If there is no
// valid route, nil is returned.
func (rt *RouteTable) Lookup(network ddp.Network) *Route {
	rt.byNetwork[network].RLock()
	defer rt.byNetwork[network].RUnlock()

	// Routes are sorted by distance, so we can return the first valid route.
	for _, r := range rt.byNetwork[network].Routes {
		if r.Valid() {
			return r
		}
	}
	return nil
}

// DeleteTarget deletes the route target and all its routes.
func (rt *RouteTable) DeleteTarget(target RouteTarget) {

	type routeChange struct{ from, to *Route }
	var routeChanges []*routeChange
	routeChgsByNet := make(map[ddp.Network]*routeChange)

	// Here are all the existing routes for the target...deleted.
	routes, _ := rt.byTarget.LoadAndDelete(target)

	// Create new routeChanges for each route.
	// Delete the routes from byKey and decrement in netsByZone.
	for route := range routes.All {
		// This route might not have been the best route, but prepare a change
		// in case it is.
		rchg := new(routeChange)
		routeChanges = append(routeChanges, rchg)

		withRLock(&route.mu, func() {
			for n := route.NetStart; n <= route.netEnd; n++ {
				routeChgsByNet[n] = rchg
			}

			rt.byKey.Delete(route.RouteKey)

			// Decrement the reference counts for the zone/network pairs.
			for z := range route.zones {
				rt.netsByZoneRelease(z, route.NetStart)
			}
		})

	}

	// Delete target routes from each network number.
	// Figure out the change in best route as we go.
	for n, rchg := range routeChgsByNet {
		withLock(&rt.byNetwork[n].RWMutex, func() {
			oldRoutes := rt.byNetwork[n].Routes
			newRoutes := make([]*Route, 0, len(oldRoutes))
			for _, r := range oldRoutes {
				if rchg.from == nil && r.Valid() {
					rchg.from = r
				}
				if r.Target == target {
					continue
				}
				newRoutes = append(newRoutes, r)
				if rchg.to == nil && r.Valid() {
					rchg.to = r
				}
			}
			rt.byNetwork[n].Routes = newRoutes
		})
	}

	for _, change := range routeChanges {
		rt.informObservers(change.from, change.to)
	}
}

// DeleteRoute deletes the route specified by the (target, netStart) tuple.
func (rt *RouteTable) DeleteRoute(target RouteTarget, netStart ddp.Network) error {
	routeKey := RouteKey{
		Target:   target,
		NetStart: netStart,
	}

	// Lookup the old best route for the network for comparisons.
	oldBest := rt.Lookup(netStart).Clone()
	if oldBest == nil {
		return fmt.Errorf("route for network %d not found", netStart)
	}

	// Find and delete the route
	route, exists := rt.byKey.LoadAndDelete(routeKey)
	if !exists {
		return fmt.Errorf("route %v not found", routeKey)
	}

	// Delete the route from byTarget.
	rt.byTarget.Compute(routeKey.Target, func(rs *SSet[*Route], _ bool) (*SSet[*Route], xsync.ComputeOp) {
		if rs != nil {
			rs.Delete(route)
		}
		if rs.Len() == 0 {
			return nil, xsync.DeleteOp
		}
		return nil, xsync.CancelOp
	})

	withRLock(&route.mu, func() {
		// Decrement the reference counts for the zone/network pairs.
		for z := range route.zones {
			rt.netsByZoneRelease(z, route.NetStart)
		}

		// Delete the route from byNetwork.
		for n := route.NetStart; n <= route.netEnd; n++ {
			withLock(&rt.byNetwork[n].RWMutex, func() {
				rt.byNetwork[n].Routes = slices.DeleteFunc(rt.byNetwork[n].Routes, func(r *Route) bool {
					return r.Target == routeKey.Target
				})
			})
		}
	})

	newBest := rt.Lookup(route.NetStart)
	rt.informObservers(oldBest, newBest)
	return nil
}

// LookupByKey looks up a route by target and network range start.
func (rt *RouteTable) LookupByKey(target RouteTarget, netStart ddp.Network) *Route {
	route, _ := rt.byKey.Load(RouteKey{
		Target:   target,
		NetStart: netStart,
	})
	return route
}

// UpdateDistance updates the distance for an existing route.
func (rt *RouteTable) UpdateDistance(target RouteTarget, netStart ddp.Network, distance uint8) error {
	if distance > maxRouteDistance {
		return fmt.Errorf("route distance too high (%d > %d)", distance, maxRouteDistance)
	}

	oldBest := rt.Lookup(netStart).Clone()
	if oldBest == nil {
		return fmt.Errorf("route for network %d not found", netStart)
	}

	route := rt.LookupByKey(target, netStart)
	if route == nil {
		return fmt.Errorf("route (%v,%d) not found", target, netStart)
	}
	withLock(&route.mu, func() {
		route.distance = distance
		route.lastSeen = time.Now()
	})

	// Resort all affected individual network numbers.
	for n := route.NetStart; n <= route.netEnd; n++ {
		nw := &rt.byNetwork[n]
		withLock(&nw.RWMutex, func() {
			nw.sort()
		})
	}

	newBest := rt.Lookup(route.NetStart)
	rt.informObservers(oldBest, newBest)

	return nil
}

// UpsertRoute validates and inserts a new route or updates an existing route.
// It always returns a new Route (new route structs fully replace old ones),
// however the zone names from the old route (if present) are copied across.
func (rt *RouteTable) UpsertRoute(target RouteTarget, extended bool, netStart, netEnd ddp.Network, distance uint8) (*Route, error) {
	if netStart > netEnd {
		return nil, fmt.Errorf("invalid network range [%d, %d]", netStart, netEnd)
	}
	if netStart != netEnd && !extended {
		return nil, fmt.Errorf("invalid network range [%d, %d] for nonextended network", netStart, netEnd)
	}
	if distance > maxRouteDistance {
		return nil, fmt.Errorf("route distance too high (%d > %d)", distance, maxRouteDistance)
	}

	oldBest := rt.Lookup(netStart).Clone() // may not exist yet

	key := RouteKey{
		Target:   target,
		NetStart: netStart,
	}

	// Insert or update the route in byKey.
	var insert bool
	route, _ := rt.byKey.Compute(key, func(r *Route, _ bool) (*Route, xsync.ComputeOp) {
		if r == nil {
			insert = true
			r = &Route{
				RouteKey: key,
				// Target:   target,
				network: &rt.byNetwork[netStart],
			}
		}
		withLock(&r.mu, func() {
			r.extended = extended
			r.netEnd = netEnd
			r.distance = distance
			r.lastSeen = time.Now()
		})
		return r, xsync.UpdateOp
	})

	// Ensure the route is in byTarget.
	rt.byTarget.Compute(target, func(rs *SSet[*Route], _ bool) (*SSet[*Route], xsync.ComputeOp) {
		if rs == nil {
			rs = MakeSSet[*Route]()
		}
		rs.Insert(route)
		return rs, xsync.UpdateOp
	})

	// Add or update the route in byNetwork.
	for n := netStart; n <= netEnd; n++ {
		nw := &rt.byNetwork[n]
		withLock(&nw.RWMutex, func() {
			if insert {
				nw.Routes = append(nw.Routes, route)
			}

			// The best route may have changed whether or not it's an insert.
			nw.sort()
		})
	}

	newBest := rt.Lookup(netStart)
	rt.informObservers(oldBest, newBest)

	return route, nil
}

// netsByZoneRetain increments the reference count for a zone/network pair.
func (rt *RouteTable) netsByZoneRetain(zone string, network ddp.Network) {
	rt.netsRCByZone.Compute(zone, func(netsRC *xsync.Map[ddp.Network, int], _ bool) (*xsync.Map[ddp.Network, int], xsync.ComputeOp) {
		if netsRC == nil {
			netsRC = xsync.NewMap[ddp.Network, int]()
		}
		netsRC.Compute(network, func(rc int, _ bool) (int, xsync.ComputeOp) {
			return rc + 1, xsync.UpdateOp
		})
		return netsRC, xsync.UpdateOp
	})
}

// netsByZoneRelease decrements the reference count for a zone/network pair,
// deleting the network from the zone when it reaches zero, or also the zone if
// no supporting networks remain.
func (rt *RouteTable) netsByZoneRelease(zone string, network ddp.Network) {
	rt.netsRCByZone.Compute(zone, func(netsRC *xsync.Map[ddp.Network, int], _ bool) (*xsync.Map[ddp.Network, int], xsync.ComputeOp) {
		if netsRC == nil {
			return nil, xsync.CancelOp
		}
		netsRC.Compute(network, func(rc int, _ bool) (int, xsync.ComputeOp) {
			if rc <= 1 {
				return 0, xsync.DeleteOp
			}
			return rc - 1, xsync.UpdateOp
		})
		if netsRC.Size() == 0 {
			return nil, xsync.DeleteOp
		}
		return netsRC, xsync.CancelOp
	})
}

func (rt *RouteTable) informObservers(oldBest, newBest *Route) {
	switch {
	case oldBest == newBest:
		// no change whatsoever. This case includes both are nil, where
		// neither old nor new route is valid (yet).

	case oldBest == nil: // newBest.Target != nil
		for o := range rt.observers.All {
			o.NetworkAdded(newBest)
		}

	case newBest == nil: // oldBest != nil
		for o := range rt.observers.All {
			o.NetworkDeleted(oldBest)
		}

	case oldBest.Target != newBest.Target || oldBest.Distance() != newBest.Distance():
		for o := range rt.observers.All {
			o.BestNetworkChanged(oldBest, newBest)
		}
	}
}

// BestRoutes is an iterator that yields the best route per network, if
// one exists.
func (rt *RouteTable) BestRoutes(yield func(*Route) bool) {
	// This could be improved by storing routes in a _map_ by network
	seen := MakeSet[ddp.Network]()
	for k := range rt.byKey.All() {
		if seen.Contains(k.NetStart) {
			continue
		}
		seen.Insert(k.NetStart)
		if best := rt.Lookup(k.NetStart); best != nil {
			if !yield(best) {
				return
			}
		}
	}
}

// RouteKey is a comparable struct for identifying a specific route.
// A route can be specified by the target and the start of the network range.
type RouteKey struct {
	Target   RouteTarget
	NetStart ddp.Network
}

// RouteTableObserver implementations can receive notifications of route table
// changes. (TODO, not yet implemented)
type RouteTableObserver interface {
	// NetworkAdded is called when a network becomes routable.
	NetworkAdded(best *Route)

	// NetworkDeleted is called when a network becomes _un_routable.
	NetworkDeleted(oldBest *Route)

	// BestNetworkChanged is called when the best routing distance
	// or route for a network has changed (from e.g. a direct EtherTalk
	// connection to an AURP peer).
	BestNetworkChanged(from, to *Route)
}

// network is a data structure representing an AppleTalk network.
type network struct {
	sync.RWMutex
	Routes []*Route
	// ZoneNames Set[string]
}

func (n *network) sort() {
	slices.SortFunc(n.Routes, func(a, b *Route) int {
		return cmp.Compare(a.Distance(), b.Distance())
	})
}
