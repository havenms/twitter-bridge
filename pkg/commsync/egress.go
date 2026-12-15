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
// The Juicebox realms are different. They hold the X Chat key backup. X
// names them at sign-in (they are not X hosts and the list can change), and
// a realm call carries a realm token, never an X cookie. The bridge calls a
// realm that is not an X host itself (NewRealmClient). A realm on an X host
// still goes through the link.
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

// ErrNotRealm is the error of a direct realm call that is not https.
var ErrNotRealm = errors.New("commsync: a direct Juicebox realm call must use https")

// RealmTransport sends a realm call: through Link when the realm is on an X
// host, from the bridge otherwise. Direct is the pool of the second kind.
type RealmTransport struct {
	Link   http.RoundTripper
	Direct http.RoundTripper
}

func (t *RealmTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL == nil || req.URL.Scheme != "https" {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, ErrNotRealm
	}
	if IsXHost(req.URL.Hostname()) {
		return t.Link.RoundTrip(req)
	}
	if req.Header.Get("Cookie") != "" {
		// A realm call never carries an X cookie; drop one that a caller
		// added by mistake, so it can never leave from the bridge.
		req = req.Clone(req.Context())
		req.Header.Del("Cookie")
	}
	return t.Direct.RoundTrip(req)
}

// directPool is the one pool that leaves from the bridge: Juicebox realms
// that are not on an X host.
var directPool = func() http.RoundTripper {
	pool := http.DefaultTransport.(*http.Transport).Clone()
	pool.Proxy = nil
	pool.ResponseHeaderTimeout = time.Minute
	return pool
}()

// NewRealmClient is the http.Client of the Juicebox realm calls. It follows
// no redirect, so a realm answer can never send the call to another host.
func NewRealmClient(link http.RoundTripper) *http.Client {
	return &http.Client{
		Transport: &RealmTransport{Link: link, Direct: directPool},
		Timeout:   30 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}
