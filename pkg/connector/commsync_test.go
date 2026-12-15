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

package connector

import (
	"context"
	"errors"
	"fmt"
	"testing"

	linktransport "github.com/havenms/bridge-linktransport"
	"github.com/rs/zerolog"
	"go.mau.fi/util/l10n"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/status"

	"go.mau.fi/mautrix-twitter/pkg/commsync"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
)

func TestNumericUserID(t *testing.T) {
	for value, want := range map[string]bool{
		"1700000000000000002": true,
		"12":                  true,
		"@hanalin":            false,
		"hanalin":             false,
		"@12345":              false,
		"0123":                false,
		"":                    false,
	} {
		if numericUserID.MatchString(value) != want {
			t.Errorf("%q: want %v", value, want)
		}
	}
}

func TestPasscodeStepIDs(t *testing.T) {
	if makePINStep(l10n.Message{}, false).StepID != LoginStepJuiceboxPIN {
		t.Fatal("the passcode step changed its id")
	}
	if makePINStep(l10n.Message{}, true).StepID != LoginStepJuiceboxPINSetup {
		t.Fatal("the setup step has the passcode step id")
	}
}

func TestOnlyTheCookieFlow(t *testing.T) {
	for _, flow := range []string{LoginFlowIDPassword, LoginFlowIDGoogle, LoginFlowIDApple} {
		if _, err := (&TwitterConnector{}).CreateLogin(context.Background(), nil, flow); !errors.Is(err, bridgev2.ErrInvalidLoginFlowID) {
			t.Errorf("%s: got %v", flow, err)
		}
	}
}

func TestLinkErrors(t *testing.T) {
	linkErr := fmt.Errorf("load: %w", &linktransport.Error{Code: linktransport.CodeDeviceOffline})
	if linkStateError(linkErr, "twitter-load-error") != XLinkUnavailable {
		t.Fatal("a link error is not commsync-link-unavailable")
	}
	if linkStateError(errors.New("x said no"), "twitter-load-error") != "twitter-load-error" {
		t.Fatal("an X error changed its code")
	}
	var resp bridgev2.RespError
	if !errors.As(wrapTwitterLoginError(linkErr), &resp) || resp.ErrCode != commsync.ErrLinkUnavailable.ErrCode {
		t.Fatalf("a sign-in link error is not COM.COMMSYNC.LINK_UNAVAILABLE: %v", resp)
	}
	if !errors.Is(catchUpError(fmt.Errorf("page: %w", twittermeow.ErrCouldNotAuthenticate)), commsync.ErrSessionExpired) {
		t.Fatal("an auth error does not end the catch-up as an expired session")
	}
}

func TestFillCommSyncStateOnlyWhenConnected(t *testing.T) {
	tc := &TwitterClient{}
	tc.commsync.incoming = commsync.NewIncoming(nil, zerolog.Nop())
	state := tc.fillCommSyncState(status.BridgeState{StateEvent: status.StateTransientDisconnect})
	if state.Info != nil {
		t.Fatal("a disconnected state got incoming health")
	}
}
