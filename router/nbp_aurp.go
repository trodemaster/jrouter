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

	"drjosh.dev/jrouter/atalk/ddp"
	"drjosh.dev/jrouter/atalk/nbp"
)

func (rtr *Router) HandleNBPFromAURP(ctx context.Context, ddpIn *ddp.ExtPacket) error {
	if ddpIn.Proto != ddp.ProtoNBP {
		return fmt.Errorf("invalid DDP type %d on socket 2", ddpIn.Proto)
	}
	nbpIn, err := nbp.Unmarshal(ddpIn.Data)
	if err != nil {
		return fmt.Errorf("invalid NBP packet: %v", err)
	}
	if nbpIn.Function != nbp.FunctionFwdReq {
		// It's something else??
		return fmt.Errorf("can't handle %v", nbpIn.Function)
	}
	return rtr.handleNBPFwdReq(ctx, ddpIn, nbpIn)
}
