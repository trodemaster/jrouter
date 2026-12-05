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
	"sync"
	"time"

	"drjosh.dev/jrouter/atalk/ddp"
	"drjosh.dev/jrouter/atalk/rtmp"
	"drjosh.dev/jrouter/aurp"
)

const (
	maxRouteAge      = 10 * time.Minute // TODO: confirm
	maxRouteDistance = 15
)

var (
	errNilRoute = errors.New("nil route")
	errNoZones  = errors.New("no zones")
	errExpired  = errors.New("expired")
)

// Route represents a route: a destination network range, a way to send packets
// towards the destination, and some other data that affects whether the route
// is used.
type Route struct {
	// Fixed fields - these do not change after creating a Route
	Target  RouteTarget // where packets go when using this route
	network *network    // reference back to the network struct for this route.

	// Mutable fields below here - so need a mutex
	mu sync.RWMutex

	// distance is measured in hops.
	distance uint8

	// lastSeen is updated every time the route is inserted, updated, or the
	// distance changes. For routes learned via AppleTalk, it affects validity
	// (a route not seen in a while indicate the advertising router has stopped)
	// Routes learned via AURP only update when the route changes, so it is
	// not used for AURP route validity.
	lastSeen time.Time

	// zones are the zone names for the network. This is stored per-route,
	// because different route sources may have different opinions on the
	// zone-network mapping.
	zones Set[string]
}

// Clone returns a shallow clone of this route. If r is nil, it returns nil.
func (r *Route) Clone() *Route {
	if r == nil {
		return nil
	}
	return &Route{
		Target:   r.Target,
		network:  r.network,
		distance: r.distance,
		lastSeen: r.lastSeen,
		zones:    r.zones,
	}
}

// Extended reports whether the route is for an extended network.
func (r *Route) Extended() bool {
	return r.network.Extended
}

func (r *Route) NetStart() ddp.Network {
	return r.network.NetStart
}

// NetEnd returns the end of the network number range (inclusive).
func (r *Route) NetEnd() ddp.Network {
	return r.network.NetEnd
}

// Distance returns the routing distance (in hops).
func (r *Route) Distance() uint8 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.distance
}

// LastSeen is the time the route was last added or updated. For AppleTalk
// routes, this is usually fairly recently (within maxRouteAge). For AURP, it's
// whenever the remote router last sent any kind of change to this route (might
// be a long time ago).
func (r *Route) LastSeen() time.Time {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.lastSeen
}

// ZoneCount returns the number of zones advertised via this route.
func (r *Route) ZoneCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.zones.Len()
}

// RTMPNetworkTuple	returns the route info in the form of a NetworkTuple
// suitable for RTMP.
func (r *Route) RTMPNetworkTuple() rtmp.NetworkTuple {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return rtmp.NetworkTuple{
		Extended:   r.network.Extended,
		RangeStart: r.network.NetStart,
		RangeEnd:   r.network.NetEnd,
		Distance:   r.distance,
	}
}

// AURPNetworkTuple	returns the route info in the form of a NetworkTuple
// suitable for AURP. (Note: the structure is ~identical to rtmp.NetworkTuple).
func (r *Route) AURPNetworkTuple() aurp.NetworkTuple {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return aurp.NetworkTuple{
		Extended:   r.network.Extended,
		RangeStart: r.network.NetStart,
		Distance:   r.distance,
		RangeEnd:   r.network.NetEnd,
	}
}

// AURPEventTuple returns the route info in the form of an EventTuple with
// the given event code.
func (r *Route) AURPEventTuple(eventCode aurp.EventCode) aurp.EventTuple {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return aurp.EventTuple{
		EventCode:  eventCode,
		Extended:   r.network.Extended,
		RangeStart: r.network.NetStart,
		Distance:   r.distance,
		RangeEnd:   r.network.NetEnd,
	}
}

// Valid reports whether the route is _valid_.
// A valid route is not nil, has some zone names associated with it, and if it
// is learned from an AppleTalk router, the last data update is not too old.
func (r *Route) Valid() bool {
	return r.Validate() == nil
}

// Validate is like Valid, but reports the reason the route is invalid.
func (r *Route) Validate() error {
	if r == nil {
		return errNilRoute
	}

	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.zones.Len() == 0 {
		return errNoZones
	}
	if r.Target.Class() == TargetClassAppleTalkPeer {
		if time.Since(r.lastSeen) > maxRouteAge {
			return errExpired
		}
	}
	return nil
}

// Expired reports if a route has expired and is eligible to be deleted.
func (r *Route) Expired() bool {
	if r == nil {
		return true
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.Target.Class() == TargetClassAppleTalkPeer {
		return time.Since(r.lastSeen) > maxRouteAge
	}
	return false
}

// ZoneNames returns the zone names for the network associated with this route.
// This is used by the status page.
func (r *Route) ZoneNames() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.zones.ToSlice()
}

// HasZone reports whether the route is advertising a zone. If r is nil, it
// returns false.
func (r *Route) HasZone(z string) bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.zones.Contains(z)
}

// RouteTarget implementations can forward packets somewhere.
type RouteTarget interface {
	// Forward should send the packet to the route target.
	Forward(context.Context, *ddp.ExtPacket) error

	// Class returns the target class for this target.
	Class() TargetClass

	// RouteTargetKey is used for distinguishing targets in tests.
	RouteTargetKey() string
}

// TargetClass is an enum type for representing the broad classes of route
// targets.
type TargetClass int

// Target class values.
const (
	TargetClassDirect        TargetClass = iota // directly attached EtherTalk / LocalTalk / etc network
	TargetClassAURPPeer                         // another router over AURP
	TargetClassAppleTalkPeer                    // another router via EtherTalk / LocalTalk / etc
	TargetClassCount                            // how many valid target types there are - insert new classes above.
)
