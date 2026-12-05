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

	"drjosh.dev/jrouter/atalk/aep"
	"drjosh.dev/jrouter/atalk/ddp"
)

func (rtr *Router) HandleAEP(ctx context.Context, ddpIn *ddp.ExtPacket) error {
	if ddpIn.Proto != ddp.ProtoAEP {
		return fmt.Errorf("invalid DDP type %d on socket 4", ddpIn.Proto)
	}
	ep, err := aep.Unmarshal(ddpIn.Data)
	if err != nil {
		return err
	}
	switch ep.Function {
	case aep.EchoReply:
		// we didn't send a request? I don't think?
		// we shouldn't be sending them from this socket
		return fmt.Errorf("echo reply received at socket 4 why?")

	case aep.EchoRequest:
		// Uno Reverso the packet
		// "The client can send the Echo Request datagram through any socket
		// the client has open, and the Echo Reply will come back to this socket."
		ddpIn.HopCount = 0
		ddpIn.DstNet, ddpIn.SrcNet = ddpIn.SrcNet, ddpIn.DstNet
		ddpIn.DstNode, ddpIn.SrcNode = ddpIn.SrcNode, ddpIn.DstNode
		ddpIn.DstSocket, ddpIn.SrcSocket = ddpIn.SrcSocket, ddpIn.DstSocket
		ddpIn.Data[0] = byte(aep.EchoReply)

		return rtr.Output(ctx, ddpIn)

	default:
		return fmt.Errorf("invalid AEP function %d", ep.Function)
	}
}
