/*
   Copyright 2026 Josh Deprez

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

package chutil

import "context"

// Wait waits for either the context or the done channel.
func Wait(ctx context.Context, done <-chan struct{}) {
	if done == nil {
		panic("Wait0 on nil done channel")
	}
	select {
	case <-ctx.Done():
	case <-done:
	}
}

// RecvErr waits for either the context or the error result channel.
func RecvErr(ctx context.Context, ret <-chan error) error {
	if ret == nil {
		panic("WaitErr on nil ret channel")
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-ret:
		return err
	}
}

// Send waits for either the context or the return channel.
func Send[T any](ctx context.Context, ret chan<- T, v T) {
	if ret == nil {
		panic("WaitSend on nil ret channel")
	}
	select {
	case <-ctx.Done():
	case ret <- v:
	}
}

// Recv waits for either the context or the return channel. If the context
// becomes done, it returns the zero value.
func Recv[T any](ctx context.Context, ret <-chan T) T {
	if ret == nil {
		panic("WaitRecv on nil ret channel")
	}
	select {
	case <-ctx.Done():
		var zero T
		return zero
	case v := <-ret:
		return v
	}
}
