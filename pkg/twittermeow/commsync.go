// mautrix-twitter - A Matrix-Twitter puppeting bridge.
// Copyright (C) 2026 CommSync
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package twittermeow

import "context"

// streamIdleSeconds is how long the event stream may send nothing before
// the link ends it. The stream then reconnects.
const streamIdleSeconds = 120

type reconnectWakeKey struct{}

// WithReconnectWake gives every reconnect wait under ctx a second way to
// end: a value from wake (CommSync: the person's computer came online).
// wake is called at each wait, so it can hand out a new channel each time.
func WithReconnectWake(ctx context.Context, wake func() <-chan struct{}) context.Context {
	return context.WithValue(ctx, reconnectWakeKey{}, wake)
}

// ReconnectWake is the wake channel of ctx, or nil (a channel that never
// gives a value).
func ReconnectWake(ctx context.Context) <-chan struct{} {
	wake, _ := ctx.Value(reconnectWakeKey{}).(func() <-chan struct{})
	if wake == nil {
		return nil
	}
	return wake()
}
