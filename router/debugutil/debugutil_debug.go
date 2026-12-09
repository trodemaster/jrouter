//go:build debug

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

package debugutil

import (
	"context"
	"log/slog"
	"time"
)

// Watchdog logs a message after 100ms, unless the returned function is
// called beforehand.
func Watchdog(ctx context.Context, logger *slog.Logger, msg string, args ...any) func() {
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-ctx.Done():
			return
		case <-time.After(100 * time.Millisecond):
			logger.Error(msg, args...)
		}
	}()
	return cancel
}
