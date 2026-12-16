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

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	linktransport "github.com/havenms/bridge-linktransport"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

type fakeStore struct {
	msgs   map[id.EventID]*database.Message
	logins map[networkid.UserLoginID]*database.UserLogin
}

func (f fakeStore) GetPartByMXID(_ context.Context, mxid id.EventID) (*database.Message, error) {
	return f.msgs[mxid], nil
}

func (f fakeStore) GetLoginByID(_ context.Context, loginID networkid.UserLoginID) (*database.UserLogin, error) {
	return f.logins[loginID], nil
}

const (
	hana  = id.UserID("@hana:northwind.example")
	other = id.UserID("@other:northwind.example")
)

func TestMessageDelivered(t *testing.T) {
	at := time.UnixMilli(1765800000000)
	store := fakeStore{
		msgs: map[id.EventID]*database.Message{
			"$taken":  {ID: "mid.1", SenderMXID: hana, Timestamp: at, Room: networkid.PortalKey{ID: "1", Receiver: "100"}},
			"$noid":   {SenderMXID: hana},
			"$theirs": {ID: "mid.2", SenderMXID: other},
			"$moved":  {ID: "mid.3", SenderMXID: hana, Room: networkid.PortalKey{ID: "2", Receiver: "200"}},
			"$orphan": {ID: "mid.4", SenderMXID: hana, Room: networkid.PortalKey{ID: "3", Receiver: "300"}},
		},
		logins: map[networkid.UserLoginID]*database.UserLogin{
			"100": {UserMXID: hana},
			"200": {UserMXID: other},
		},
	}
	cases := map[id.EventID]RespMessage{
		"$taken":   {Delivered: true, At: at.UnixMilli()},
		"$noid":    {},
		"$theirs":  {},
		"$moved":   {},
		"$orphan":  {Delivered: true},
		"$missing": {},
	}
	for evt, want := range cases {
		got, err := messageDelivered(context.Background(), store, hana, evt)
		if err != nil || got != want {
			t.Errorf("%s: got %+v, %v; want %+v", evt, got, err, want)
		}
	}
}

func TestForceSettings(t *testing.T) {
	cfg := &bridgeconfig.Config{}
	if !ForceMessageStatusEvents(cfg) || !cfg.Matrix.MessageStatusEvents || ForceMessageStatusEvents(cfg) {
		t.Fatal("message_status_events is not forced on once")
	}
	bc := &bridgeconfig.BridgeConfig{}
	bc.CleanupOnLogout.Enabled = true
	bc.CleanupOnLogout.Manual.Private = bridgeconfig.CleanupActionDelete
	bc.CleanupOnLogout.BadCredentials.Private = bridgeconfig.CleanupActionDelete
	bc.CleanupOnLogout.BadCredentials.SharedHasUsers = bridgeconfig.CleanupActionKick
	if !ForceKeepOnBadCredentials(bc) || ForceKeepOnBadCredentials(bc) {
		t.Fatal("the bad_credentials actions are not forced to nothing once")
	}
	if !bc.CleanupOnLogout.Enabled || bc.CleanupOnLogout.Manual.Private != bridgeconfig.CleanupActionDelete {
		t.Fatal("the manual cleanup changed")
	}
	if bc.CleanupOnLogout.BadCredentials.Private != bridgeconfig.CleanupActionNothing || bc.CleanupOnLogout.BadCredentials.SharedHasUsers != bridgeconfig.CleanupActionNothing {
		t.Fatal("a bad_credentials action is not nothing")
	}
	if ForceMessageStatusEvents(nil) || ForceKeepOnBadCredentials(nil) {
		t.Fatal("a nil config changed")
	}
}

func TestTakeLinkLogin(t *testing.T) {
	fields := map[string]string{"c_user": "1", LinkLoginField: "lnk_northwind"}
	if got := TakeLinkLogin(fields); got != "lnk_northwind" {
		t.Fatalf("got %q", got)
	}
	if _, ok := fields[LinkLoginField]; ok || len(fields) != 1 {
		t.Fatalf("the credential stayed in the cookies: %v", fields)
	}
}

func linkErr(code string) error {
	_, err := linktransport.New("", "").RoundTrip(httptest.NewRequest(http.MethodGet, "https://x.com/i/api/1.1/dm/inbox_initial_state.json", nil))
	if code == linktransport.CodeNoGateway {
		return err
	}
	return &linktransport.Error{Code: code}
}

func TestWrapSendError(t *testing.T) {
	plain := errors.New("x said no")
	if WrapSendError(plain) != plain {
		t.Fatal("a plain error changed")
	}
	var status bridgev2.MessageStatus
	if !errors.As(WrapSendError(linkErr(linktransport.CodeDeviceOffline)), &status) {
		t.Fatal("not a message status")
	}
	if status.ErrorReason != LinkSendStatusDeviceOffline || !status.IsCertain || status.Status != event.MessageStatusFail ||
		!strings.Contains(status.Message, "CommSync Link unavailable") {
		t.Fatalf("offline: %+v", status)
	}
	if !errors.As(WrapSendError(linkErr(linktransport.CodeTunnelLost)), &status) {
		t.Fatal("not a message status")
	}
	if status.IsCertain || status.Status != event.MessageStatusFail || !strings.Contains(status.Message, "CommSync Link interrupted") {
		t.Fatalf("interrupted: %+v", status)
	}
	if !errors.As(WrapSendError(linkErr(linktransport.CodeNoGateway)), &status) || status.ErrorReason != event.MessageStatusNetworkError || !status.IsCertain {
		t.Fatalf("no gateway: %+v", status)
	}
}

func TestLinkUnavailable(t *testing.T) {
	if LinkUnavailable(errors.New("x")) != nil {
		t.Fatal("a plain error mapped")
	}
	var resp bridgev2.RespError
	if !errors.As(LinkUnavailable(linkErr(linktransport.CodeDeviceOffline)), &resp) {
		t.Fatal("not a RespError")
	}
	if resp.ErrCode != "COM.COMMSYNC.LINK_UNAVAILABLE" || resp.ExtraData[LinkErrorExtraField] != linktransport.CodeDeviceOffline {
		t.Fatalf("got %+v", resp)
	}
}

func TestValidateGatewayURL(t *testing.T) {
	if ValidateGatewayURL("") != nil || ValidateGatewayURL("http://127.0.0.1:8444") != nil {
		t.Fatal("a good value failed")
	}
	if ValidateGatewayURL("http://gateway.northwind.example:8444") == nil || ValidateGatewayURL("ftp://127.0.0.1") == nil {
		t.Fatal("a plain http gateway off loopback passed")
	}
}

func TestIsXHost(t *testing.T) {
	for host, want := range map[string]bool{
		"x.com":                       true,
		"api.x.com":                   true,
		"chat-ws.x.com":               true,
		"twitter.com":                 true,
		"pbs.twimg.com":               true,
		"video.twimg.com":             true,
		"X.COM.":                      true,
		"realm.juicebox.example":      false,
		"x.com.northwind.example":     false,
		"evilx.com":                   false,
		"twimg.com.northwind.example": false,
	} {
		if IsXHost(host) != want {
			t.Errorf("%s: want %v", host, want)
		}
	}
}

type recorder struct {
	hosts   []string
	cookies []string
}

func (r *recorder) RoundTrip(req *http.Request) (*http.Response, error) {
	r.hosts = append(r.hosts, req.URL.Host)
	r.cookies = append(r.cookies, req.Header.Get("Cookie"))
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
}

func TestRealmTransportUsesTheLink(t *testing.T) {
	link := &recorder{}
	realm := &RealmTransport{Link: link}
	for _, raw := range []string{
		"https://realm-b.x.com/req",
		"https://realm-east1.x.com/req",
		"https://realm-west1.x.com/req",
		"https://realm-1.juicebox.example/req",
	} {
		u, _ := url.Parse(raw)
		req := &http.Request{Method: http.MethodPost, URL: u, Header: http.Header{"Cookie": {"auth_token=held"}}}
		if _, err := realm.RoundTrip(req.WithContext(context.Background())); err != nil {
			t.Fatal(err)
		}
	}
	if strings.Join(link.hosts, ",") != "realm-b.x.com,realm-east1.x.com,realm-west1.x.com,realm-1.juicebox.example" {
		t.Fatalf("link hosts: %v", link.hosts)
	}
	for _, cookie := range link.cookies {
		if cookie != "" {
			t.Fatal("a realm call carried a cookie")
		}
	}
}

func TestRealmTransportRefusesPlainHTTP(t *testing.T) {
	link := &recorder{}
	realm := &RealmTransport{Link: link}
	u, _ := url.Parse("http://realm.juicebox.example/req")
	if _, err := realm.RoundTrip(&http.Request{URL: u, Header: http.Header{}}); !errors.Is(err, ErrNotRealm) {
		t.Fatalf("got %v", err)
	}
	if len(link.hosts) != 0 {
		t.Fatal("a plain http realm call left")
	}
}

func TestRealmClientFollowsNoRedirect(t *testing.T) {
	client := NewRealmClient(&recorder{})
	if client.CheckRedirect(nil, nil) != http.ErrUseLastResponse {
		t.Fatal("the realm client follows a redirect")
	}
}

func TestWebSocketClientDialsThroughTheLink(t *testing.T) {
	client := NewWebSocketClient(LinkTransport("", ""), time.Second)
	tr, ok := client.Transport.(*http.Transport)
	if !ok || tr.DialTLSContext == nil || tr.Proxy != nil {
		t.Fatal("the WebSocket client does not dial through the link")
	}
	if _, err := tr.DialTLSContext(context.Background(), "tcp", "chat-ws.x.com:443"); err == nil {
		t.Fatal("a link with no gateway dialed")
	}
}
