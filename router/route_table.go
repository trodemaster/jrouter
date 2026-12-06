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
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"drjosh.dev/jrouter/atalk/ddp"
	"drjosh.dev/jrouter/status"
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
		<td class="{{if $route.Valid}}green{{else}}red{{end}}">{{if $route.Valid}}valid{{else}}{{$route.Validate}}{{end}}</td>
		<td>{{$route.Target}}</td>
	</tr>
{{end}}
	</tbody>
</table>
`

// RouteTable is an in-memory database of routes.
type RouteTable struct {
	// bestRoute is a cache of best route for each network number.
	// It is used for packet forwarding, and lookups bypass the Run goroutine,
	// so it uses atomics.
	bestRoute [1 << 16]atomic.Pointer[Route]

	// commands holds incoming operations on the below data structures,
	// performed serially by Run.
	commands chan routeTableCommand

	// networks is a list of networks. Each network has a list of references to
	// the routes that reach that network (sorted by distance), and conversely,
	// each route refers back to the network it is supposed to reach.
	networks []*network

	// byKey indexes routes by target and network range start.
	byKey map[routeKey]*Route

	// byTarget groups routes by target.
	byTarget map[RouteTarget]Set[*Route]

	// netsRCByZone provides a reverse mapping of zone names to networks.
	// A zone can be present in multiple networks.
	// (Whether or not a network can actually handle a zone depends on whether
	// the best route for that network is advertising the zone.)
	// Each network is represented by a reference count of routes supplying the
	// zone/network combination.
	netsRCByZone map[string]map[ddp.Network]int

	// observers can observe changes to routing information.
	observers Set[RouteTableObserver]
}

// NewRouteTable initialises a new empty route table.
func NewRouteTable(ctx context.Context) *RouteTable {
	rt := &RouteTable{
		commands:     make(chan routeTableCommand, 64), // these should be cleared quickly!
		byKey:        map[routeKey]*Route{},
		byTarget:     map[RouteTarget]Set[*Route]{},
		netsRCByZone: map[string]map[ddp.Network]int{},
		observers:    Set[RouteTableObserver]{},
	}

	status.AddItem(ctx, "Routing table", routingTableTemplate, func(context.Context) (any, error) {
		rs := rt.Dump(ctx)
		slices.SortFunc(rs, func(ra, rb *Route) int {
			return cmp.Compare(ra.NetStart(), rb.NetStart())
		})
		return rs, nil
	})
	return rt
}

// Run "runs" the route table, including periodic maintenance tasks.
func (rt *RouteTable) Run(ctx context.Context) {
	ctx, setStatus, _ := status.AddSimpleItem(ctx, "Route table runner")
	defer setStatus("RouteTable Run goroutine exited!")

	tick := time.Tick(10 * time.Second)
	for {
		setStatus("Waiting for something to happen...")
		select {
		case <-ctx.Done():
			return

		case <-tick:
			// Maintenance tasks.
			//
			// Scan and delete expired routes.
			setStatus("Scanning and deleting expired routes...")
			for t, rs := range rt.byTarget {
				switch t.Class() {
				case TargetClassAppleTalkPeer:
					for r := range rs {
						if r.Expired() {
							rt.deleteRoute(r.Target, r.network.NetStart)
						}
					}
				}
			}

		case cmd := <-rt.commands:
			// slog.Info("Handling command", "command", reflect.TypeOf(cmd).String())
			setStatus(fmt.Sprintf("Handling command %T...", cmd))
			switch cmd := cmd.(type) {
			case rtCmdUpsertRoute:
				waitSend(ctx, cmd.ret, rt.upsertRoute(cmd))

			case rtCmdSetDistance:
				waitSend(ctx, cmd.ret, rt.updateDistance(cmd.target, cmd.netStart, cmd.distance))

			case rtCmdSetZones:
				waitSend(ctx, cmd.ret, rt.setZones(cmd.target, cmd.netStart, cmd.zones))

			case rtCmdDeleteRoute:
				waitSend(ctx, cmd.ret, rt.deleteRoute(cmd.target, cmd.netStart))

			case rtCmdDeleteTarget:
				rt.deleteTarget(cmd.target)
				close(cmd.done)

			case rtCmdDump:
				waitSend(ctx, cmd.ret, slices.Collect(maps.Values(rt.byKey)))

			case rtCmdRoutesForZone:
				waitSend(ctx, cmd.ret, rt.routesForZone(cmd.zone))

			case rtCmdAllZoneNames:
				waitSend(ctx, cmd.ret, rt.allZoneNames())

			case rtCmdBestRoutes:
				waitSend(ctx, cmd.ret, rt.bestRoutes())

			case rtCmdAddObserver:
				rt.observers.Insert(cmd.observer)
				close(cmd.done)

			case rtCmdRemoveObserver:
				delete(rt.observers, cmd.observer)
				close(cmd.done)

			default:
				panic(fmt.Sprintf("unimplemented internal command %T", cmd))
			}
			// slog.Info("Handled command", "command", reflect.TypeOf(cmd).String())
		}
	}
}

// AddObserver adds a route table observer.
func (rt *RouteTable) AddObserver(ctx context.Context, obs RouteTableObserver) {
	done := make(chan struct{})
	rt.commands <- rtCmdAddObserver{
		observer: obs,
		done:     done,
	}
	wait0(ctx, done)
}

// RemoveObserver removes a route table observer.
func (rt *RouteTable) RemoveObserver(ctx context.Context, obs RouteTableObserver) {
	done := make(chan struct{})
	rt.commands <- rtCmdRemoveObserver{
		observer: obs,
		done:     done,
	}
	wait0(ctx, done)
}

// Dump returns all routes in the table.
func (rt *RouteTable) Dump(ctx context.Context) []*Route {
	ret := make(chan []*Route, 1)
	rt.commands <- rtCmdDump{
		ret: ret,
	}
	return waitRecv(ctx, ret)
}

// loadOrCreateNetwork looks for an existing network with a matching number
// range and extended-ness, and creates it if it is not found. It returns an
// error if there is already a network with a different overlapping range or
// extendedness. It takes time linear in the number of networks.
// It is used when adding new routes.
func (rt *RouteTable) loadOrCreateNetwork(netStart, netEnd ddp.Network, extended bool) (*network, error) {
	// Look for an existing network
	for _, nw := range rt.networks {
		if nw.NetStart == netStart && netEnd == nw.NetEnd {
			if nw.Extended != extended {
				return nw, fmt.Errorf("existing network with same range [%d, %d] but exteneded = %t != %t", nw.NetStart, nw.NetEnd, nw.Extended, extended)
			}
			return nw, nil
		}
		if (nw.NetStart <= netStart && netStart <= nw.NetEnd) || (nw.NetStart <= netEnd && netEnd <= nw.NetEnd) {
			return nw, fmt.Errorf("existing network with overlapping number range [%d, %d] != [%d, %d]", nw.NetStart, nw.NetEnd, netStart, netEnd)
		}
	}

	// Nothing found, create a new network
	nw := &network{
		NetStart: netStart,
		NetEnd:   netEnd,
		Extended: extended,
	}
	rt.networks = append(rt.networks, nw)
	return nw, nil
}

// updateBest sorts the routes, then updates the bestRoute table. If the route
// list is empty, the network is removed. It returns the new best route.
func (rt *RouteTable) updateBest(nw *network) *Route {
	if len(nw.routes) == 0 {
		// Remove the network, to allow for range conflicts to be resolved.
		rt.networks = slices.DeleteFunc(rt.networks, func(x *network) bool {
			return x == nw
		})

		for n := nw.NetStart; n <= nw.NetEnd; n++ {
			rt.bestRoute[n].Store(nil)
		}
		return nil
	}

	// Sort routes by validity, then distance.
	slices.SortFunc(nw.routes, func(a, b *Route) int {
		return cmp.Or(
			-(bool2Int(a.Valid()) - bool2Int(b.Valid())), // valid before invalid
			int(a.Distance())-int(b.Distance()),          // nearer before farther
		)
	})

	r := nw.routes[0]
	if !r.Valid() {
		r = nil
	}
	for n := nw.NetStart; n <= nw.NetEnd; n++ {
		rt.bestRoute[n].Store(r)
	}
	return r
}

// Lookup returns the best valid route for the network number. If there is no
// valid route for the network, nil is returned.
func (rt *RouteTable) Lookup(n ddp.Network) *Route {
	return rt.bestRoute[n].Load()
}

// DeleteTarget deletes the route target and all its routes.
func (rt *RouteTable) DeleteTarget(ctx context.Context, target RouteTarget) {
	done := make(chan struct{})
	rt.commands <- rtCmdDeleteTarget{
		target: target,
		done:   done,
	}
	wait0(ctx, done)
}

func (rt *RouteTable) deleteTarget(target RouteTarget) {
	// Record the old best route for each network touched.
	oldBests := make(map[*network]*Route)

	// Here are all the existing routes for the target...deleted.
	routes, _ := rt.byTarget[target]
	delete(rt.byTarget, target)

	// Create new routeChanges for each route.
	// Delete the routes from byKey and decrement in netsByZone.
	for route := range routes {
		netStart := route.NetStart()
		if _, seen := oldBests[route.network]; !seen {
			oldBests[route.network] = rt.Lookup(netStart).Clone()
		}

		delete(rt.byKey, routeKey{
			target:   target,
			netStart: netStart,
		})

		withRLock(&route.mu, func() {
			// Decrement the reference counts for the zone/network pairs.
			for z := range route.zones {
				rt.netsByZoneRelease(z, netStart)
			}
		})
	}

	for nw, oldBest := range oldBests {
		// Remove all routes for the target from the network.
		nw.routes = slices.DeleteFunc(nw.routes, func(r *Route) bool {
			return r.Target == target
		})
		rt.informObservers(oldBest, rt.updateBest(nw))
	}
}

// DeleteRoute deletes the route specified by the (target, netStart) tuple.
func (rt *RouteTable) DeleteRoute(ctx context.Context, target RouteTarget, netStart ddp.Network) error {
	ret := make(chan error, 1)
	rt.commands <- rtCmdDeleteRoute{
		target:   target,
		netStart: netStart,
		ret:      ret,
	}
	return waitErr(ctx, ret)
}

func (rt *RouteTable) deleteRoute(target RouteTarget, netStart ddp.Network) error {
	oldBest := rt.Lookup(netStart).Clone()

	// Find and delete the route
	routeKey := routeKey{
		target:   target,
		netStart: netStart,
	}
	route, exists := rt.byKey[routeKey]
	if !exists {
		return fmt.Errorf("route %v not found", routeKey)
	}

	// Delete the route from byTarget. If that was the last route, delete the
	// whole target.
	if rs := rt.byTarget[target]; rs != nil {
		delete(rs, route)
		if len(rs) == 0 {
			delete(rt.byTarget, target)
		}
	}

	withRLock(&route.mu, func() {
		// Decrement the reference counts for the zone/network pairs.
		for z := range route.zones {
			rt.netsByZoneRelease(z, route.network.NetStart)
		}
	})

	// Delete the route from the network.
	route.network.routes = slices.DeleteFunc(route.network.routes, func(r *Route) bool {
		return r.Target == target
	})

	// Update the best route for the network
	rt.informObservers(oldBest, rt.updateBest(route.network))
	return nil
}

// UpdateDistance updates the distance for an existing route.
func (rt *RouteTable) UpdateDistance(ctx context.Context, target RouteTarget, netStart ddp.Network, distance uint8) error {
	if distance > maxRouteDistance {
		return fmt.Errorf("route distance too high (%d > %d)", distance, maxRouteDistance)
	}

	ret := make(chan error, 1)
	rt.commands <- rtCmdSetDistance{
		target:   target,
		netStart: netStart,
		distance: distance,
		ret:      ret,
	}
	return waitErr(ctx, ret)
}

func (rt *RouteTable) updateDistance(target RouteTarget, netStart ddp.Network, distance uint8) error {
	oldBest := rt.Lookup(netStart).Clone()

	route := rt.byKey[routeKey{target: target, netStart: netStart}]
	if route == nil {
		return fmt.Errorf("route (%v,%d) not found", target, netStart)
	}
	withLock(&route.mu, func() {
		route.distance = distance
		route.lastSeen = time.Now()
	})

	// That may have updated the best route for the network, so update.
	rt.informObservers(oldBest, rt.updateBest(route.network))
	return nil
}

// UpsertRoute validates and inserts a new route or updates an existing route.
func (rt *RouteTable) UpsertRoute(ctx context.Context, target RouteTarget, extended bool, netStart, netEnd ddp.Network, distance uint8) (*Route, error) {
	if netStart > netEnd {
		return nil, fmt.Errorf("invalid network range [%d, %d]", netStart, netEnd)
	}
	if netStart != netEnd && !extended {
		return nil, fmt.Errorf("invalid network range [%d, %d] for nonextended network", netStart, netEnd)
	}
	if distance > maxRouteDistance {
		return nil, fmt.Errorf("route distance too high (%d > %d)", distance, maxRouteDistance)
	}

	ret := make(chan upsertRouteCmdResult, 1)
	rt.commands <- rtCmdUpsertRoute{
		target:   target,
		extended: extended,
		netStart: netStart,
		netEnd:   netEnd,
		distance: distance,
		ret:      ret,
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case v := <-ret:
		return v.route, v.err
	}
}

func (rt *RouteTable) upsertRoute(cmd rtCmdUpsertRoute) upsertRouteCmdResult {
	oldBest := rt.Lookup(cmd.netStart).Clone()

	nw, err := rt.loadOrCreateNetwork(cmd.netStart, cmd.netEnd, cmd.extended)
	if err != nil {
		return upsertRouteCmdResult{nil, fmt.Errorf("when adding route: %w", err)}
	}

	key := routeKey{
		target:   cmd.target,
		netStart: cmd.netStart,
	}

	// Insert or update the route in byKey.
	var insert bool
	route := rt.byKey[key]
	if route == nil {
		insert = true
		route = &Route{
			Target:   cmd.target,
			network:  nw,
			distance: cmd.distance,
			lastSeen: time.Now(),
		}
		rt.byKey[key] = route
	} else {
		withLock(&route.mu, func() {
			route.distance = cmd.distance
			route.lastSeen = time.Now()
		})
	}

	// Ensure the route is in byTarget.
	if rs := rt.byTarget[cmd.target]; rs == nil {
		rt.byTarget[cmd.target] = MakeSet(route)
	} else {
		rs.Insert(route)
	}

	// Add or update the route in network.
	if insert {
		nw.routes = append(nw.routes, route)
	}
	// Which can cause the best route to change.
	rt.informObservers(oldBest, rt.updateBest(nw))
	return upsertRouteCmdResult{route, nil}
}

// netsByZoneRetain increments the reference count for a zone/network pair.
func (rt *RouteTable) netsByZoneRetain(zone string, network ddp.Network) {
	netsRC := rt.netsRCByZone[zone]
	if netsRC == nil {
		netsRC = map[ddp.Network]int{}
		rt.netsRCByZone[zone] = netsRC
	}
	netsRC[network]++
}

// netsByZoneRelease decrements the reference count for a zone/network pair,
// deleting the network from the zone when it reaches zero, or also the zone if
// no supporting networks remain.
func (rt *RouteTable) netsByZoneRelease(zone string, network ddp.Network) {
	netsRC := rt.netsRCByZone[zone]
	if netsRC == nil {
		return
	}
	netsRC[network]--
	if netsRC[network] <= 0 {
		delete(rt.netsRCByZone, zone)
	}
}

// informObservers informs observers of a routing change.
func (rt *RouteTable) informObservers(oldBest, newBest *Route) {
	switch {
	case oldBest == newBest:
		// no change whatsoever. This case includes both are nil, where
		// neither old nor new route is valid (yet).

	case oldBest == nil: // newBest.Target != nil
		for o := range rt.observers {
			o.NetworkAdded(newBest)
		}

	case newBest == nil: // oldBest != nil
		for o := range rt.observers {
			o.NetworkDeleted(oldBest)
		}

	case oldBest.Target != newBest.Target || oldBest.Distance() != newBest.Distance():
		for o := range rt.observers {
			o.BestNetworkChanged(oldBest, newBest)
		}
	}
}

// BestRoutes returns the best route per network, where they exist.
func (rt *RouteTable) BestRoutes(ctx context.Context) []*Route {
	ret := make(chan []*Route, 1)
	rt.commands <- rtCmdBestRoutes{ret: ret}
	return waitRecv(ctx, ret)
}

func (rt *RouteTable) bestRoutes() []*Route {
	var bests []*Route
	for _, nw := range rt.networks {
		if best := rt.Lookup(nw.NetStart); best != nil {
			bests = append(bests, best)
		}
	}
	return bests
}

// routeKey is a comparable struct for identifying a specific route.
// A route can be specified by the target and the start of the network range.
type routeKey struct {
	target   RouteTarget
	netStart ddp.Network
}

// RouteTableObserver implementations can receive notifications of route table
// changes.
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
	// These fields do not change.
	NetStart, NetEnd ddp.Network // The network number range (inclusive)
	Extended         bool        // Whether the network is "extended"
	routes           []*Route
}

// routeTableCommand is satisfied by all internal commands.
type routeTableCommand interface {
	tagCommand()
}

func (rtCmdUpsertRoute) tagCommand()    {}
func (rtCmdSetDistance) tagCommand()    {}
func (rtCmdSetZones) tagCommand()       {}
func (rtCmdDeleteRoute) tagCommand()    {}
func (rtCmdDeleteTarget) tagCommand()   {}
func (rtCmdDump) tagCommand()           {}
func (rtCmdRoutesForZone) tagCommand()  {}
func (rtCmdAllZoneNames) tagCommand()   {}
func (rtCmdBestRoutes) tagCommand()     {}
func (rtCmdAddObserver) tagCommand()    {}
func (rtCmdRemoveObserver) tagCommand() {}

// rtCmdUpsertRoute is sent to create or update a route.
type rtCmdUpsertRoute struct {
	target           RouteTarget
	netStart, netEnd ddp.Network
	extended         bool
	distance         uint8
	ret              chan<- upsertRouteCmdResult
}

// upsertRouteCmdResult is the result of an rtCmdUpsertRoute.
type upsertRouteCmdResult struct {
	route *Route
	err   error
}

// rtCmdSetDistance is sent to update a route's distance.
type rtCmdSetDistance struct {
	target   RouteTarget
	netStart ddp.Network
	distance uint8
	ret      chan<- error
}

// rtCmdSetZones is sent to update a route's zones.
type rtCmdSetZones struct {
	target   RouteTarget
	netStart ddp.Network
	zones    Set[string]
	ret      chan<- error
}

// rtCmdDeleteRoute is sent to delete a route.
type rtCmdDeleteRoute struct {
	target   RouteTarget
	netStart ddp.Network
	ret      chan<- error
}

// rtCmdDeleteTarget is sent to delete all routes associated with a target.
type rtCmdDeleteTarget struct {
	target   RouteTarget
	netStart ddp.Network
	done     chan<- struct{}
}

// rtCmdDump is sent to retrieve a dump of all routes in the table.
type rtCmdDump struct {
	ret chan<- []*Route
}

// rtCmdRoutesForZone is sent to retrieve best routes advertising a particular
// zone.
type rtCmdRoutesForZone struct {
	zone string
	ret  chan<- []*Route
}

// rtCmdAllZoneNames is sent to retrieve a list of all routable zone names.
type rtCmdAllZoneNames struct {
	ret chan<- []string
}

// rtCmdBestRoutes is sent to retrieve all best routes.
type rtCmdBestRoutes struct {
	ret chan<- []*Route
}

// rtCmdAddObserver is sent to register an observer.
type rtCmdAddObserver struct {
	observer RouteTableObserver
	done     chan<- struct{}
}

// addObserverCmd is sent to unregister an observer.
type rtCmdRemoveObserver struct {
	observer RouteTableObserver
	done     chan<- struct{}
}

// wait0 waits for either the context or the done channel.
func wait0(ctx context.Context, done <-chan struct{}) {
	if done == nil {
		panic("wait0 on nil done channel")
	}
	select {
	case <-ctx.Done():
	case <-done:
	}
}

// waitErr waits for either the context or the error result channel.
func waitErr(ctx context.Context, ret <-chan error) error {
	if ret == nil {
		panic("waitErr on nil ret channel")
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-ret:
		return err
	}
}

// waitSend waits for either the context or the return channel.
func waitSend[T any](ctx context.Context, ret chan<- T, v T) {
	if ret == nil {
		panic("waitSend on nil ret channel")
	}
	select {
	case <-ctx.Done():
	case ret <- v:
	}
}

// waitSend waits for either the context or the return channel. If the context
// becomes done, it returns the zero value.
func waitRecv[T any](ctx context.Context, ret <-chan T) T {
	if ret == nil {
		panic("waitRecv on nil ret channel")
	}
	select {
	case <-ctx.Done():
		var zero T
		return zero
	case v := <-ret:
		return v
	}
}
