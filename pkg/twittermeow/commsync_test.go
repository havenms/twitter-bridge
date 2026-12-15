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

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	linktransport "github.com/havenms/bridge-linktransport"
	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow/cookies"
)

func TestNewClientRefusesBeforeTheLink(t *testing.T) {
	c := NewClient(cookies.NewCookies(nil), nil, zerolog.Nop())
	req, _ := http.NewRequest(http.MethodGet, "https://x.com/i/api/1.1/dm/inbox_initial_state.json", nil)
	_, err := c.HTTP.Do(req)
	if _, ok := linktransport.AsError(err); !ok {
		t.Fatalf("a request left before UseLink: %v", err)
	}
	wsReq, _ := http.NewRequest(http.MethodGet, "https://chat-ws.x.com/ws", nil)
	if _, err = c.websocketHTTP.Do(wsReq); err == nil {
		t.Fatal("the WebSocket client reached the network before UseLink")
	}
}

func TestUseLinkCoversEveryPath(t *testing.T) {
	c := NewClient(cookies.NewCookies(nil), nil, zerolog.Nop())
	link := linktransport.New("", "cl_test")
	c.UseLink(link)
	if c.HTTP.Transport != link || c.defaultTransport != link || c.Link() != link {
		t.Fatal("the HTTP client is not on the link")
	}
	ws, ok := c.websocketHTTP.Transport.(*http.Transport)
	if !ok || ws.DialTLSContext == nil || ws.Proxy != nil || ws.DialContext != nil {
		t.Fatal("the WebSocket client does not dial through the link")
	}
	foreign := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("a caller's transport ran")
	})
	c.SetLoginHTTPTransport(foreign)
	if c.HTTP.Transport != link {
		t.Fatal("a login transport replaced the link")
	}
	c.SetLoginHTTPTransport(nil)
	if c.HTTP.Transport != link {
		t.Fatal("a reset left the link")
	}
	if err := c.SetProxy("http://proxy.northwind.example:3128"); err != nil {
		t.Fatal(err)
	}
	if c.HTTP.Transport != link {
		t.Fatal("a proxy setting replaced the link")
	}
}

func TestReconnectWake(t *testing.T) {
	if ReconnectWake(context.Background()) != nil {
		t.Fatal("a context with no wake has one")
	}
	wake := make(chan struct{})
	ctx := WithReconnectWake(context.Background(), func() <-chan struct{} { return wake })
	close(wake)
	start := time.Now()
	if !waitForXChatReconnect(ctx, time.Hour) || time.Since(start) > time.Second {
		t.Fatal("the wake did not end the reconnect wait")
	}
}
