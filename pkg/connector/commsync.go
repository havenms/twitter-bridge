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

// The CommSync hooks of the X connector. pkg/commsync holds the shared code;
// this file adapts it to twittermeow.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"

	"go.mau.fi/mautrix-twitter/pkg/commsync"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/types"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/methods"
)

// LoginStepJuiceboxPINSetup is the passcode step of an account with no X
// Chat passcode yet: the person creates one. Upstream gives both steps the
// id of LoginStepJuiceboxPIN; CommSync shows them differently.
const LoginStepJuiceboxPINSetup = "fi.mau.twitter.login.juicebox_pin_setup"

// XLinkUnavailable is the bridge state error of a connect that the link
// could not carry: the computer of the person is offline.
const XLinkUnavailable status.BridgeStateErrorCode = "commsync-link-unavailable"

// ErrSearchRejected is the answer of a people search that X refused.
// CommSync shows no results for it.
var ErrSearchRejected = bridgev2.RespError{
	ErrCode:    "FI.MAU.TWITTER.SEARCH_REJECTED",
	Err:        "X did not answer the people search.",
	StatusCode: http.StatusBadRequest,
}

func init() {
	status.BridgeStateHumanErrors.Update(status.BridgeStateErrorMap{
		XLinkUnavailable: "The computer that connects this account to X is offline",
	})
}

// commsyncState is the CommSync part of a TwitterClient.
type commsyncState struct {
	link     *commsync.Link
	incoming *commsync.Incoming
}

// useLink points a sign-in client at the link of the sign-in.
func (t *TwitterLogin) useLink(client *twittermeow.Client) {
	gatewayURL := ""
	if t.tc != nil {
		gatewayURL = t.tc.Config.LinkGatewayURL
	}
	client.UseLink(commsync.LinkTransport(gatewayURL, t.linkLogin))
}

// initCommSync makes the link and the catch-up of a loaded login. The
// client sends every request through the link from here on.
func (tc *TwitterClient) initCommSync() {
	meta := tc.userLogin.Metadata.(*UserLoginMetadata)
	tc.commsync.link = commsync.NewLink(tc.connector.Config.LinkGatewayURL, meta.LinkLogin)
	tc.client.UseLink(tc.commsync.link.Transport)
	tc.commsync.incoming = commsync.NewIncoming(xCatchUp{tc}, tc.userLogin.Log)
}

// startCommSync starts the catch-up and the watch of the online edges. An
// online edge wakes every reconnect wait and asks for a pass.
func (tc *TwitterClient) startCommSync() {
	ctx := tc.connector.br.BackgroundCtx
	tc.commsync.incoming.Start(ctx)
	tc.commsync.link.Watch(ctx, func() { tc.commsync.incoming.Trigger(commsync.ReasonOnline) })
}

// stopCommSync ends the catch-up and the watch.
func (tc *TwitterClient) stopCommSync() {
	tc.commsync.incoming.Stop()
	tc.commsync.link.Stop()
}

// commsyncConnectCtx lets every reconnect wait under ctx end when the
// person's computer comes online.
func (tc *TwitterClient) commsyncConnectCtx(ctx context.Context) context.Context {
	return twittermeow.WithReconnectWake(ctx, tc.commsync.link.Woken)
}

// noteStream records the state of the XChat socket. Each connect is a
// reconnect of X's own stream, so it asks for a pass.
func (tc *TwitterClient) noteStream(state twittermeow.XChatSocketState) {
	if tc.commsync.incoming == nil {
		return
	}
	if state == twittermeow.XChatSocketConnected {
		tc.commsync.incoming.StreamUp()
	} else {
		tc.commsync.incoming.StreamDown()
	}
}

// fillCommSyncState adds the incoming health to a connected state.
func (tc *TwitterClient) fillCommSyncState(state status.BridgeState) status.BridgeState {
	if state.StateEvent != status.StateConnected || tc.commsync.incoming == nil {
		return state
	}
	if info := tc.commsync.incoming.Info(); info != nil {
		if state.Info == nil {
			state.Info = map[string]any{}
		}
		for key, value := range info {
			state.Info[key] = value
		}
	}
	return state
}

// linkStateError is XLinkUnavailable for a link error, or code.
func linkStateError(err error, code status.BridgeStateErrorCode) status.BridgeStateErrorCode {
	if commsync.LinkUnavailable(err) != nil {
		return XLinkUnavailable
	}
	return code
}

// HandleMatrixMessage sends a message, and gives a link error its CommSync
// send status.
func (tc *TwitterClient) HandleMatrixMessage(ctx context.Context, msg *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	resp, err := tc.handleMatrixMessage(ctx, msg)
	return resp, commsync.WrapSendError(err)
}

// numericUserID matches an X user id. CommSync sends a user id bare and a
// username with its "@".
var numericUserID = regexp.MustCompile(`^[1-9][0-9]{0,19}$`)

// resolveUserID resolves an X user id (CommSync's direct route and exact
// search). It never searches: the id names the person.
func (tc *TwitterClient) resolveUserID(ctx context.Context, userID string, startChat bool) (*bridgev2.ResolveIdentifierResponse, error) {
	ghost, err := tc.connector.br.GetGhostByID(ctx, MakeUserID(userID))
	if err != nil {
		return nil, fmt.Errorf("failed to get ghost from X user id: %w", err)
	}
	info, err := tc.GetUserInfo(ctx, ghost)
	if err != nil {
		if commsync.LinkUnavailable(err) != nil {
			return nil, commsync.LinkUnavailable(err)
		}
		zerolog.Ctx(ctx).Debug().Err(err).Str("user_id", userID).Msg("No X user for the id")
		return nil, bridgev2.RespError(mautrix.MNotFound.WithMessage("X user not found").WithStatus(http.StatusNotFound))
	}
	resp := &bridgev2.ResolveIdentifierResponse{Ghost: ghost, UserID: MakeUserID(userID), UserInfo: info}
	if startChat {
		resp.Chat, err = tc.createDMWithUser(ctx, userID)
		if err != nil {
			return nil, err
		}
	}
	return resp, nil
}

var _ bridgev2.UserSearchingNetworkAPI = (*TwitterClient)(nil)

// SearchUsers searches people with X's typeahead, the search of the X
// compose screen.
func (tc *TwitterClient) SearchUsers(ctx context.Context, query string) ([]*bridgev2.ResolveIdentifierResponse, error) {
	query = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(query), "@"))
	if query == "" {
		return nil, nil
	}
	found, err := tc.client.Search(ctx, payload.SearchQuery{Query: query, ResultType: payload.SEARCH_RESULT_TYPE_USERS})
	if err != nil {
		if linkErr := commsync.LinkUnavailable(err); linkErr != nil {
			return nil, linkErr
		} else if errors.Is(err, twittermeow.ErrRatelimitExceeded) {
			return nil, bridgev2.RespError(mautrix.MLimitExceeded.WithMessage("X is rate limiting requests, try again later").WithStatus(http.StatusBadRequest))
		}
		zerolog.Ctx(ctx).Warn().Err(err).Msg("X refused the people search")
		return nil, ErrSearchRejected.WithInternalError(err)
	}
	results := make([]*bridgev2.ResolveIdentifierResponse, 0, len(found.Users))
	for _, user := range found.Users {
		if user.IDStr == "" {
			continue
		}
		ghost, err := tc.connector.br.GetGhostByID(ctx, MakeUserID(user.IDStr))
		if err != nil {
			return nil, fmt.Errorf("failed to get ghost from X user id: %w", err)
		}
		results = append(results, &bridgev2.ResolveIdentifierResponse{
			Ghost:    ghost,
			UserID:   MakeUserID(user.IDStr),
			UserInfo: tc.connector.wrapUserInfo(tc.client, ptr.Ptr(user)),
		})
	}
	return results, nil
}

// xChat is what the catch-up needs to page an X conversation.
type xChat struct {
	conversationID string
}

// xCatchUp is the catch-up source of an X login.
type xCatchUp struct{ tc *TwitterClient }

var _ commsync.Source = xCatchUp{}

func (s xCatchUp) Ready() bool {
	tc := s.tc
	if tc.client == nil || !tc.IsLoggedIn() {
		return false
	}
	tc.runtimeMu.Lock()
	defer tc.runtimeMu.Unlock()
	return tc.runtimeStarted && tc.runtimeBridgeStateLocked().StateEvent == status.StateConnected
}

func (s xCatchUp) Watermark() time.Time {
	ms := s.tc.userLogin.Metadata.(*UserLoginMetadata).CommSyncSyncedUntilMS
	if ms == 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms)
}

func (s xCatchUp) SaveWatermark(ctx context.Context, at time.Time) error {
	s.tc.userLogin.Metadata.(*UserLoginMetadata).CommSyncSyncedUntilMS = at.UnixMilli()
	return s.tc.userLogin.Save(ctx)
}

func (s xCatchUp) SessionExpired(ctx context.Context, err error) {
	zerolog.Ctx(ctx).Warn().Err(err).Msg("The catch-up found an expired X session")
	s.tc.userLogin.BridgeState.Send(status.BridgeState{
		StateEvent: status.StateBadCredentials,
		Error:      authErrorCode(err),
		UserAction: authErrorUserAction(err),
	})
}

func (s xCatchUp) HealthChanged(context.Context) {
	s.tc.publishRuntimeState()
}

// catchUpError marks the errors that mean an expired session.
func catchUpError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, twittermeow.ErrCouldNotAuthenticate) {
		return fmt.Errorf("%w: %w", commsync.ErrSessionExpired, err)
	}
	return err
}

// ChangedChats lists every one-to-one conversation with activity since the
// watermark, from the X inbox (the REST inbox lists legacy and XChat
// conversations alike). It pages the accepted inbox back to since; message
// requests come from the first page, the only one X serves.
func (s xCatchUp) ChangedChats(ctx context.Context, since time.Time) ([]commsync.Chat, error) {
	tc := s.tc
	query := payload.DMRequestQuery{}.Default()
	query.FilterLowQuality = false
	initial, err := tc.client.GetInitialInboxState(ctx, &query)
	if err != nil {
		return nil, catchUpError(err)
	}
	inbox := initial.InboxInitialState
	if inbox == nil {
		return nil, nil
	}
	seen := map[string]bool{}
	var chats []commsync.Chat
	reached := tc.collectChangedChats(ctx, inbox, since, seen, &chats)
	minID, more := inbox.InboxTimelines.Trusted.MinEntryID, inbox.InboxTimelines.Trusted.Status == types.PaginationStatusHasMore
	for !reached && more && minID != "" {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
		query.MaxID = minID
		older, err := tc.client.GetTrustedInboxTimeline(ctx, &query)
		if err != nil {
			return nil, catchUpError(err)
		} else if older.InboxTimeline == nil {
			break
		}
		page := older.InboxTimeline
		reached = tc.collectChangedChats(ctx, page, since, seen, &chats)
		if page.MinEntryID == "" || compareIntStrings(page.MinEntryID, minID) >= 0 {
			break
		}
		minID, more = page.MinEntryID, page.Status == types.PaginationStatusHasMore
	}
	return commsync.WaitForRooms(ctx, tc.connector.br, chats, commsync.RoomWait)
}

// collectChangedChats adds the one-to-one conversations of one inbox page
// with activity since since, and makes sure each one has a portal. It is
// true when the page reaches a conversation older than since.
func (tc *TwitterClient) collectChangedChats(ctx context.Context, inbox *response.TwitterInboxData, since time.Time, seen map[string]bool, chats *[]commsync.Chat) bool {
	tc.updateTwitterUserInfo(ctx, inbox)
	reached := false
	for _, conv := range inbox.SortedConversations() {
		last := methods.ParseMsecTimestamp(conv.SortTimestamp)
		if last.IsZero() {
			last = methods.ParseSnowflake(conv.SortEventID)
		}
		if !last.IsZero() && last.Before(since) {
			reached = true
			continue
		}
		if conv.Type != types.ConversationTypeOneToOne {
			continue
		}
		id := NormalizeConversationID(conv.ConversationID)
		if seen[id] {
			continue
		}
		seen[id] = true
		key, portal, err := tc.resolvePollingPortal(ctx, conv.ConversationID)
		if err != nil {
			// The chat stays in the pass under its own key: its catch-up
			// fails until the portal is there, so it holds the watermark.
			zerolog.Ctx(ctx).Warn().Err(err).Str("conversation_id", conv.ConversationID).Msg("The catch-up found no portal for a conversation; it retries the chat")
			*chats = append(*chats, commsync.Chat{Key: tc.MakePortalKeyFromID(conv.ConversationID), LastActivity: last, Data: &xChat{conversationID: id}})
			continue
		}
		if portal == nil || portal.MXID == "" {
			// The resync makes the room, as the initial sync does.
			tc.syncRESTConversation(ctx, conv, inbox)
		}
		*chats = append(*chats, commsync.Chat{Key: key, LastActivity: last, Data: &xChat{conversationID: id}})
	}
	return reached
}

// errNoRoom is the catch-up error of a changed chat that has no room yet.
// The chat holds the watermark and is read again after its retry wait.
var errNoRoom = errors.New("the conversation has no room yet")

// catchUpPageSize is how many messages one page reads.
const catchUpPageSize = 50

// MessagesBefore reads one page of a conversation through the upstream
// history fetch, which reads an XChat conversation from XChat and a legacy
// one from the REST API.
func (s xCatchUp) MessagesBefore(ctx context.Context, chat commsync.Chat, cursor string) (commsync.Page, error) {
	portal, err := s.tc.connector.br.GetExistingPortalByKey(ctx, chat.Key)
	if err != nil {
		return commsync.Page{}, err
	}
	if portal == nil || portal.MXID == "" {
		// Never an empty page: the pass would count the chat as read.
		return commsync.Page{}, errNoRoom
	}
	resp, err := s.tc.FetchMessages(ctx, bridgev2.FetchMessagesParams{
		Portal: portal,
		Cursor: networkid.PaginationCursor(cursor),
		Count:  catchUpPageSize,
	})
	if err != nil || resp == nil {
		return commsync.Page{}, catchUpError(err)
	}
	page := commsync.Page{HasMore: resp.HasMore, Next: string(resp.Cursor)}
	for i := len(resp.Messages) - 1; i >= 0; i-- {
		bm := resp.Messages[i]
		if bm == nil {
			continue
		}
		page.Messages = append(page.Messages, commsync.Message{ID: bm.ID, Timestamp: bm.Timestamp, Data: bm})
	}
	return page, nil
}

func (s xCatchUp) Has(ctx context.Context, chat commsync.Chat, id networkid.MessageID) (bool, error) {
	return commsync.HasMessage(ctx, s.tc.connector.br, chat.Key, id)
}

func (s xCatchUp) Queue(_ context.Context, chat commsync.Chat, msgs []commsync.Message, history func(commsync.Message) bool) error {
	converted := make([]*bridgev2.BackfillMessage, 0, len(msgs))
	for _, msg := range msgs {
		if bm, ok := msg.Data.(*bridgev2.BackfillMessage); ok {
			converted = append(converted, bm)
		}
	}
	return commsync.QueueBackfilled(s.tc.userLogin, chat.Key, converted, func(at time.Time) bool {
		return history(commsync.Message{Timestamp: at})
	})
}
