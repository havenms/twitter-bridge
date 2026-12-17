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

package commsync

// Where each X request leaves from.
//
// A request to an X host goes through the link gateway, and a program on
// the person's own computer makes it (github.com/havenms/bridge-linktransport).
// That is every request of twittermeow: the pages, the GraphQL and REST
// calls, the media (pbs, video, and ton hosts), the uploads, the event
// stream, and the XChat WebSocket.
//
// The Juicebox realm calls go through the link too (RealmTransport). The
// realms hold the X Chat key backup, and X names them at sign-in. No realm
// call leaves from the bridge, whatever its host, so a realm address can
// never make the bridge box call a private address. The helper refuses a
// realm host that is not on the egress list, and a realm call carries a
// realm token, never an X cookie.
//
// This file is the only place that builds a transport. The test in
// transport_guard_test.go fails on any other.

import (
	"errors"
	"net/http"
	"strings"
	"time"

	linktransport "github.com/havenms/bridge-linktransport"
)

// XSuffixes are the host suffixes of X. A request to one of them always goes
// through the link.
var XSuffixes = []string{"x.com", "twitter.com", "twimg.com", "t.co", "x.ai", "pscp.tv", "periscope.tv"}

// IsXHost is true for a host that is one of XSuffixes, or under one.
func IsXHost(host string) bool {
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	for _, suffix := range XSuffixes {
		if host == suffix || strings.HasSuffix(host, "."+suffix) {
			return true
		}
	}
	return false
}

// LinkTransport returns the transport for one sign-in. A sign-in with no
// credential, or a bridge with no gateway, gets a transport that refuses
// every request.
func LinkTransport(gatewayURL, linkLogin string) *linktransport.Transport {
	return linktransport.New(gatewayURL, linkLogin)
}

// Refusing is the transport of a client before it has a link: it refuses
// every request.
var Refusing = linktransport.Refusing

// NewLinkClient is an http.Client whose every request goes through link.
func NewLinkClient(link http.RoundTripper, timeout time.Duration) *http.Client {
	return &http.Client{Transport: link, Timeout: timeout}
}

// NewWebSocketClient is the http.Client of a WebSocket library. The dial
// goes through the link (DialTLSContext); the program on the person's
// computer makes the TLS connection. A plain request through it fails.
func NewWebSocketClient(link *linktransport.Transport, timeout time.Duration) *http.Client {
	return &http.Client{
		Transport: &http.Transport{DialTLSContext: link.DialTLSContext, ForceAttemptHTTP2: false},
		Timeout:   timeout,
	}
}

// ErrNotRealm is the error of a realm call that is not https.
var ErrNotRealm = errors.New("commsync: a Juicebox realm call must use https")

// RealmTransport sends a Juicebox realm call through CommSync Link, like
// every other X request. The realms hold the shares of the X Chat key; X
// names them at sign-in (today realm-b.x.com, realm-east1.x.com, and
// realm-west1.x.com). No realm call leaves from the bridge, whatever its
// host: calls from one server for many users form a pattern X can see.
// The helper refuses a realm host that is not on the egress list.
type RealmTransport struct {
	Link http.RoundTripper
}

func (t *RealmTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL == nil || req.URL.Scheme != "https" {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, ErrNotRealm
	}
	if req.Header.Get("Cookie") != "" {
		// A realm call carries a realm token, never an X cookie.
		req = req.Clone(req.Context())
		req.Header.Del("Cookie")
	}
	return t.Link.RoundTrip(req)
}

// NewRealmClient is the http.Client of the Juicebox realm calls, on the
// link of the login. It follows no redirect, so a realm answer can never
// send the call to another host.
func NewRealmClient(link http.RoundTripper) *http.Client {
	return &http.Client{
		Transport: &RealmTransport{Link: link},
		Timeout:   30 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}
