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
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"sync/atomic"
	"time"

	"drjosh.dev/jrouter/atalk/ddp"
	"drjosh.dev/jrouter/internal/chutil"
	"drjosh.dev/jrouter/internal/mutil"
	"drjosh.dev/jrouter/internal/set"
	"drjosh.dev/jrouter/router/debugutil"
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
{{else}}
	<tr>
		<td colspan="7">No routes in route table.</td>
	</tr>
{{end}}
	</tbody>
</table>
`

// RouteTable is an in-memory database of routes.
type RouteTable struct {
	logger *slog.Logger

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
	byTarget map[RouteTarget]set.Set[*Route]

	// netsRCByZone provides a reverse mapping of zone names to networks.
	// (A zone can be present in multiple networks.)
	// A network will be present if any route for the network has advertised the
	// zone, but the best route for the network might not advertise the zone, so
	// the policy is to check the best route has the zone before using the info.
	netsByZone map[string]set.Set[ddp.Network]

	// observers can observe changes to routing information.
	observers set.Set[RouteTableObserver]
}

// NewRouteTable initialises a new empty route table.
func NewRouteTable(ctx context.Context, logger *slog.Logger) *RouteTable {
	rt := &RouteTable{
		logger:     logger,
		commands:   make(chan routeTableCommand, 64), // these should be cleared quickly!
		byKey:      map[routeKey]*Route{},
		byTarget:   map[RouteTarget]set.Set[*Route]{},
		netsByZone: map[string]set.Set[ddp.Network]{},
		observers:  set.Set[RouteTableObserver]{},
	}

	status.AddItem(ctx, "Routing table", routingTableTemplate, rt.status)
	return rt
}

func (rt *RouteTable) status(ctx context.Context) (any, error) {
	rs := rt.Dump(ctx)

	slices.SortFunc(rs, func(ra, rb *Route) int {
		return cmp.Compare(ra.NetStart(), rb.NetStart())
	})
	return rs, nil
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
			setStatus("Scanning and deleting expired routes...")
			rt.expireRoutes(ctx)

		case cmd := <-rt.commands:
			setStatus(fmt.Sprintf("Handling command %T...", cmd))
			rt.handleCommand(ctx, cmd)
			setStatus(fmt.Sprintf("Handled command %T!", cmd))
		}
	}
}

func (rt *RouteTable) expireRoutes(ctx context.Context) {
	dog := debugutil.Watchdog(ctx, rt.logger, "RouteTable expireRoutes taking a long time!")
	defer dog()

	for t, rs := range rt.byTarget {
		switch t.Class() {
		case TargetClassAppleTalkPeer:
			for r := range rs {
				if r.Expired() {
					rt.deleteRoute(ctx, r.Target, r.network.NetStart)
				}
			}
		}
	}
}

func (rt *RouteTable) handleCommand(ctx context.Context, cmd routeTableCommand) {
	rt.logger.Debug("RouteTable command received", "command", reflect.TypeOf(cmd).String())
	dog := debugutil.Watchdog(ctx, rt.logger, "RouteTable command taking a long time!", "command", reflect.TypeOf(cmd).String())
	defer dog()

	switch cmd := cmd.(type) {
	case rtCmdUpsertRoute:
		chutil.Send(ctx, cmd.ret, rt.upsertRoute(ctx, cmd))

	case rtCmdSetDistance:
		chutil.Send(ctx, cmd.ret, rt.updateDistance(ctx, cmd.target, cmd.netStart, cmd.distance))

	case rtCmdSetZones:
		chutil.Send(ctx, cmd.ret, rt.setZones(ctx, cmd.target, cmd.netStart, cmd.zones))

	case rtCmdDeleteRoute:
		chutil.Send(ctx, cmd.ret, rt.deleteRoute(ctx, cmd.target, cmd.netStart))

	case rtCmdDeleteTarget:
		rt.deleteTarget(ctx, cmd.target)
		close(cmd.done)

	case rtCmdDump:
		chutil.Send(ctx, cmd.ret, slices.Collect(maps.Values(rt.byKey)))

	case rtCmdRoutesForZone:
		chutil.Send(ctx, cmd.ret, rt.routesForZone(cmd.zone))

	case rtCmdAllZoneNames:
		chutil.Send(ctx, cmd.ret, rt.allZoneNames())

	case rtCmdBestRoutes:
		chutil.Send(ctx, cmd.ret, rt.bestRoutes())

	case rtCmdAddObserver:
		rt.observers.Insert(cmd.observer)
		close(cmd.done)

	case rtCmdRemoveObserver:
		delete(rt.observers, cmd.observer)
		close(cmd.done)

	default:
		panic(fmt.Sprintf("unimplemented internal command %T", cmd))
	}

	rt.logger.Debug("RouteTable: command completed", "command", reflect.TypeOf(cmd).String())
}

// AddObserver adds a route table observer.
func (rt *RouteTable) AddObserver(ctx context.Context, obs RouteTableObserver) {
	dog := debugutil.Watchdog(ctx, rt.logger, "RouteTable AddObserver taking a long time!", "observer", reflect.TypeOf(obs))
	defer dog()

	done := make(chan struct{})
	rt.commands <- rtCmdAddObserver{
		observer: obs,
		done:     done,
	}
	chutil.Wait(ctx, done)
}

// RemoveObserver removes a route table observer.
func (rt *RouteTable) RemoveObserver(ctx context.Context, obs RouteTableObserver) {
	dog := debugutil.Watchdog(ctx, rt.logger, "RouteTable RemoveObserver taking a long time!", "observer", reflect.TypeOf(obs))
	defer dog()

	done := make(chan struct{})
	rt.commands <- rtCmdRemoveObserver{
		observer: obs,
		done:     done,
	}
	chutil.Wait(ctx, done)
}

// Dump returns all routes in the table.
func (rt *RouteTable) Dump(ctx context.Context) []*Route {
	dog := debugutil.Watchdog(ctx, rt.logger, "RouteTable Dump taking a long time!")
	defer dog()

	ret := make(chan []*Route, 1)
	rt.commands <- rtCmdDump{
		ret: ret,
	}
	return chutil.Recv(ctx, ret)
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
				return nw, fmt.Errorf("new network %s is %s but the existing network is %s", fmtRange(nw.NetStart, nw.NetEnd), fmtExtended(extended), fmtExtended(nw.Extended))
			}
			return nw, nil
		}
		if (nw.NetStart <= netStart && netStart <= nw.NetEnd) || (nw.NetStart <= netEnd && netEnd <= nw.NetEnd) {
			return nw, fmt.Errorf("new %s network %s overlaps the existing %s network %s", fmtExtended(extended), fmtRange(netStart, netEnd), fmtExtended(nw.Extended), fmtRange(nw.NetStart, nw.NetEnd))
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
		rt.deleteNetwork(nw)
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

// deleteNetwork deletes the network record, sets the best route across its
// range to nil, and clears any conflict warnings for the network. NB it does
// not remove related data (e.g. routes).
func (rt *RouteTable) deleteNetwork(nw *network) {
	rt.networks = slices.DeleteFunc(rt.networks, func(x *network) bool {
		return x == nw
	})

	for n := nw.NetStart; n <= nw.NetEnd; n++ {
		rt.bestRoute[n].Store(nil)
	}

	// Clear any conflict warnings related to the network
	for _, rem := range nw.conflictWarnings {
		rem()
	}
}

// Lookup returns the best valid route for the network number. If there is no
// valid route for the network, nil is returned.
func (rt *RouteTable) Lookup(n ddp.Network) *Route {
	return rt.bestRoute[n].Load()
}

// DeleteTarget deletes the route target and all its routes.
func (rt *RouteTable) DeleteTarget(ctx context.Context, target RouteTarget) {
	dog := debugutil.Watchdog(ctx, rt.logger, "RouteTable DeleteTarget taking a long time!", "target", reflect.TypeOf(target))
	defer dog()

	done := make(chan struct{})
	rt.commands <- rtCmdDeleteTarget{
		target: target,
		done:   done,
	}
	chutil.Wait(ctx, done)
}

func (rt *RouteTable) deleteTarget(ctx context.Context, target RouteTarget) {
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
		// Don't adjust netsByZone, merely removing the route lets the filtering
		// in allZones etc work if needed
	}

	for nw, oldBest := range oldBests {
		// Remove all routes for the target from the network.
		nw.routes = slices.DeleteFunc(nw.routes, func(r *Route) bool {
			return r.Target == target
		})
		// If the network has no routes remaining, it is deleted from
		// rt.networks in updateBest.
		rt.informObservers(ctx, oldBest, rt.updateBest(nw))
	}
}

// DeleteRoute deletes the route specified by the (target, netStart) tuple.
func (rt *RouteTable) DeleteRoute(ctx context.Context, target RouteTarget, netStart ddp.Network) error {
	dog := debugutil.Watchdog(ctx, rt.logger, "RouteTable DeleteRoute taking a long time!", "target", reflect.TypeOf(target), "net-start", netStart)
	defer dog()

	ret := make(chan error, 1)
	rt.commands <- rtCmdDeleteRoute{
		target:   target,
		netStart: netStart,
		ret:      ret,
	}
	return chutil.RecvErr(ctx, ret)
}

func (rt *RouteTable) deleteRoute(ctx context.Context, target RouteTarget, netStart ddp.Network) error {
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

	// No need to adjust netsByZone.

	// Delete the route from the network.
	route.network.routes = slices.DeleteFunc(route.network.routes, func(r *Route) bool {
		return r.Target == target
	})
	// If the network has no routes remaining, it is deleted from rt.networks
	// in updateBest.

	// Update the best route for the network
	rt.informObservers(ctx, oldBest, rt.updateBest(route.network))
	return nil
}

// UpdateDistance updates the distance for an existing route.
func (rt *RouteTable) UpdateDistance(ctx context.Context, target RouteTarget, netStart ddp.Network, distance uint8) error {
	dog := debugutil.Watchdog(ctx, rt.logger, "RouteTable UpdateDistance taking a long time!", "target", reflect.TypeOf(target), "net-start", netStart, "distance", distance)
	defer dog()

	if distance > ddp.MaxRouteDistance {
		return fmt.Errorf("route distance too high (%d > %d)", distance, ddp.MaxRouteDistance)
	}

	ret := make(chan error, 1)
	rt.commands <- rtCmdSetDistance{
		target:   target,
		netStart: netStart,
		distance: distance,
		ret:      ret,
	}
	return chutil.RecvErr(ctx, ret)
}

func (rt *RouteTable) updateDistance(ctx context.Context, target RouteTarget, netStart ddp.Network, distance uint8) error {
	oldBest := rt.Lookup(netStart).Clone()

	route := rt.byKey[routeKey{target: target, netStart: netStart}]
	if route == nil {
		return fmt.Errorf("route (%v,%d) not found", target, netStart)
	}
	mutil.WithLock(&route.mu, func() {
		route.distance = distance
		route.lastSeen = time.Now()
	})

	// That may have updated the best route for the network, so update.
	rt.informObservers(ctx, oldBest, rt.updateBest(route.network))
	return nil
}

// UpsertRoute validates and inserts a new route or updates an existing route.
func (rt *RouteTable) UpsertRoute(ctx context.Context, target RouteTarget, extended bool, netStart, netEnd ddp.Network, distance uint8) (*Route, error) {
	dog := debugutil.Watchdog(ctx, rt.logger, "RouteTable UpsertRoute taking a long time!", "target", reflect.TypeOf(target), "net-start", netStart, "distance", distance)
	defer dog()

	if netStart > netEnd {
		return nil, fmt.Errorf("invalid network range [%d, %d]", netStart, netEnd)
	}
	if netStart != netEnd && !extended {
		return nil, fmt.Errorf("invalid network range [%d, %d] for nonextended network", netStart, netEnd)
	}
	if distance > ddp.MaxRouteDistance {
		return nil, fmt.Errorf("route distance too high (%d > %d)", distance, ddp.MaxRouteDistance)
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

func (rt *RouteTable) upsertRoute(ctx context.Context, cmd rtCmdUpsertRoute) upsertRouteCmdResult {
	oldBest := rt.Lookup(cmd.netStart).Clone()

	nw, err := rt.loadOrCreateNetwork(cmd.netStart, cmd.netEnd, cmd.extended)
	if err != nil {
		// Add a warning to the status page that there is a conflict

		rem := status.AddWarning(fmt.Sprintf("%v: A network range conflict was detected when trying to add a route for %v: %v. The new route was ignored.", time.Now(), cmd.target, err))
		nw.conflictWarnings = append(nw.conflictWarnings, rem)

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
		mutil.WithLock(&route.mu, func() {
			route.distance = cmd.distance
			route.lastSeen = time.Now()
		})
	}

	// Ensure the route is in byTarget.
	if rs := rt.byTarget[cmd.target]; rs == nil {
		rt.byTarget[cmd.target] = set.MakeSet(route)
	} else {
		rs.Insert(route)
	}

	// Add or update the route in network.
	if insert {
		nw.routes = append(nw.routes, route)
	}
	// Which can cause the best route to change.
	rt.informObservers(ctx, oldBest, rt.updateBest(nw))
	return upsertRouteCmdResult{route, nil}
}

// informObservers informs observers of a routing change.
func (rt *RouteTable) informObservers(ctx context.Context, oldBest, newBest *Route) {
	switch {
	case oldBest == newBest:
		// no change whatsoever. This case includes both are nil, where
		// neither old nor new route is valid (yet).

	case oldBest == nil: // newBest.Target != nil
		for o := range rt.observers {
			o.NetworkAdded(ctx, newBest)
		}

	case newBest == nil: // oldBest != nil
		for o := range rt.observers {
			o.NetworkDeleted(ctx, oldBest)
		}

	case oldBest.Target != newBest.Target || oldBest.Distance() != newBest.Distance():
		for o := range rt.observers {
			o.BestNetworkChanged(ctx, oldBest, newBest)
		}
	}
}

// BestRoutes returns the best route per network, where they exist.
func (rt *RouteTable) BestRoutes(ctx context.Context) []*Route {
	dog := debugutil.Watchdog(ctx, rt.logger, "RouteTable BestRoutes taking a long time!")
	defer dog()

	ret := make(chan []*Route, 1)
	rt.commands <- rtCmdBestRoutes{ret: ret}
	return chutil.Recv(ctx, ret)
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
	NetworkAdded(ctx context.Context, best *Route)

	// NetworkDeleted is called when a network becomes _un_routable.
	NetworkDeleted(ctx context.Context, oldBest *Route)

	// BestNetworkChanged is called when the best routing distance
	// or route for a network has changed (from e.g. a direct EtherTalk
	// connection to an AURP peer).
	BestNetworkChanged(ctx context.Context, from, to *Route)
}

// network is a data structure representing an AppleTalk network.
type network struct {
	// These fields do not change.
	NetStart, NetEnd ddp.Network // The network number range (inclusive)
	Extended         bool        // Whether the network is "extended"
	routes           []*Route
	conflictWarnings []func() // to disappear the warnings
}

func fmtExtended(e bool) string {
	if e {
		return "extended"
	}
	return "non-extended"
}

func fmtRange(netStart, netEnd ddp.Network) string {
	if netStart == netEnd {
		return fmt.Sprint(netStart)
	}
	return fmt.Sprintf("%d-%d", netStart, netEnd)
}

// routeTableCommand is satisfied by all internal commands.
type routeTableCommand interface {
	tagRouteTableCommand()
}

// rtCmdUpsertRoute is sent to create or update a route.
type rtCmdUpsertRoute struct {
	routeTableCommand
	target           RouteTarget
	netStart, netEnd ddp.Network
	extended         bool
	distance         uint8
	ret              chan<- upsertRouteCmdResult
}

// upsertRouteCmdResult is the result of an rtCmdUpsertRoute.
type upsertRouteCmdResult struct {
	// not a command
	route *Route
	err   error
}

// rtCmdSetDistance is sent to update a route's distance.
type rtCmdSetDistance struct {
	routeTableCommand
	target   RouteTarget
	netStart ddp.Network
	distance uint8
	ret      chan<- error
}

// rtCmdSetZones is sent to update a route's zones.
type rtCmdSetZones struct {
	routeTableCommand
	target   RouteTarget
	netStart ddp.Network
	zones    set.Set[string]
	ret      chan<- error
}

// rtCmdDeleteRoute is sent to delete a route.
type rtCmdDeleteRoute struct {
	routeTableCommand
	target   RouteTarget
	netStart ddp.Network
	ret      chan<- error
}

// rtCmdDeleteTarget is sent to delete all routes associated with a target.
type rtCmdDeleteTarget struct {
	routeTableCommand
	target   RouteTarget
	netStart ddp.Network
	done     chan<- struct{}
}

// rtCmdDump is sent to retrieve a dump of all routes in the table.
type rtCmdDump struct {
	routeTableCommand
	ret chan<- []*Route
}

// rtCmdRoutesForZone is sent to retrieve best routes advertising a particular
// zone.
type rtCmdRoutesForZone struct {
	routeTableCommand
	zone string
	ret  chan<- []*Route
}

// rtCmdAllZoneNames is sent to retrieve a list of all routable zone names.
type rtCmdAllZoneNames struct {
	routeTableCommand
	ret chan<- []string
}

// rtCmdBestRoutes is sent to retrieve all best routes.
type rtCmdBestRoutes struct {
	routeTableCommand
	ret chan<- []*Route
}

// rtCmdAddObserver is sent to register an observer.
type rtCmdAddObserver struct {
	routeTableCommand
	observer RouteTableObserver
	done     chan<- struct{}
}

// addObserverCmd is sent to unregister an observer.
type rtCmdRemoveObserver struct {
	routeTableCommand
	observer RouteTableObserver
	done     chan<- struct{}
}
