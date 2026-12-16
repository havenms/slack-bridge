// mautrix-slack - A Matrix-Slack puppeting bridge.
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

// The CommSync hooks of the Slack connector. pkg/commsync holds the shared
// code; this file adapts it to slackgo.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"github.com/slack-go/slack"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/bridgev2/status"

	"go.mau.fi/mautrix-slack/pkg/commsync"
	"go.mau.fi/mautrix-slack/pkg/slackid"
)

// SlackLinkUnavailable is the bridge state error of a connect that the link
// could not carry: the computer of the person is offline.
const SlackLinkUnavailable status.BridgeStateErrorCode = "commsync-link-unavailable"

func init() {
	status.BridgeStateHumanErrors.Update(status.BridgeStateErrorMap{
		SlackLinkUnavailable: "The computer that connects this account to Slack is offline",
	})
}

// commsyncState is the CommSync part of a SlackClient.
type commsyncState struct {
	link     *commsync.Link
	incoming *commsync.Incoming
}

// isPersonToken is true for the token of a person (a browser session or a
// legacy user token). CommSync runs no bot or app login: the socket mode
// client dials Slack with its own dialer, which the link does not carry.
func isPersonToken(token string) bool {
	return strings.HasPrefix(token, "xoxc-") || strings.HasPrefix(token, "xoxs-")
}

// linkOf makes the link of a loaded login. Every request of the login
// goes through it.
func (s *SlackConnector) linkOf(meta *slackid.UserLoginMetadata) *commsync.Link {
	return commsync.NewLink(s.Config.LinkGatewayURL, meta.LinkLogin)
}

// initCommSync makes the catch-up of a loaded login.
func (s *SlackClient) initCommSync(link *commsync.Link) {
	s.commsync.link = link
	s.commsync.incoming = commsync.NewIncoming(slackCatchUp{s}, s.UserLogin.Log)
}

// CommSyncLink is the link of the login, for the shared download client.
func (s *SlackClient) CommSyncLink() http.RoundTripper {
	if s == nil || s.commsync.link == nil {
		return nil
	}
	return s.commsync.link.Transport
}

// withLink puts the link of the login on ctx, for the shared download
// client (avatars, custom emoji, public files).
func (s *SlackClient) withLink(ctx context.Context) context.Context {
	return commsync.WithLink(ctx, s.CommSyncLink())
}

// startCommSync starts the catch-up and the watch of the online edges. An
// online edge wakes a connect retry that waits, and asks for a pass.
func (s *SlackClient) startCommSync() {
	if s.commsync.incoming == nil {
		return
	}
	ctx := s.Main.br.BackgroundCtx
	s.commsync.incoming.Start(ctx)
	s.commsync.link.Watch(ctx, func() { s.commsync.incoming.Trigger(commsync.ReasonOnline) })
}

// stopCommSync ends the catch-up and the watch. Stop sets the stop flag
// first.
func (s *SlackClient) stopCommSync() {
	if s.commsync.incoming != nil {
		s.commsync.incoming.Stop()
	}
	if s.commsync.link != nil {
		s.commsync.link.Stop()
	}
}

// linkWoken closes at the next online edge of the computer.
func (s *SlackClient) linkWoken() <-chan struct{} {
	return s.commsync.link.Woken()
}

// noteSocketUp records that the RTM socket said hello. Each hello is a
// (re)connect of Slack's own stream, so it asks for a pass.
func (s *SlackClient) noteSocketUp() {
	if s.commsync.incoming != nil {
		s.commsync.incoming.StreamUp()
	}
}

// noteSocketDown records that the RTM socket is down.
func (s *SlackClient) noteSocketDown() {
	if s.commsync.incoming != nil {
		s.commsync.incoming.StreamDown()
	}
}

// handleLinkConnectError reports a connect that the link could not carry.
// It is never a sign-out: Slack did not answer. True when err is a link
// error.
func (s *SlackClient) handleLinkConnectError(err error) bool {
	if commsync.LinkUnavailable(err) == nil {
		return false
	}
	s.UserLogin.BridgeState.Send(status.BridgeState{
		StateEvent: status.StateTransientDisconnect,
		Error:      SlackLinkUnavailable,
	})
	return true
}

// fillCommSyncState adds the incoming health to a connected state.
func (s *SlackClient) fillCommSyncState(state status.BridgeState) status.BridgeState {
	if state.StateEvent != status.StateConnected || s.commsync.incoming == nil {
		return state
	}
	if info := s.commsync.incoming.Info(); info != nil {
		if state.Info == nil {
			state.Info = map[string]any{}
		}
		for key, value := range info {
			state.Info[key] = value
		}
	}
	return state
}

// HandleMatrixMessage sends a message, and gives a link error its CommSync
// send status.
func (s *SlackClient) HandleMatrixMessage(ctx context.Context, msg *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	resp, err := s.handleMatrixMessage(ctx, msg)
	return resp, commsync.WrapSendError(err)
}

// keepWatermark copies the watermark of an earlier login of the same
// account into the metadata of a new sign-in, so the first pass after it
// reads everything since the old session last synced in full.
func keepWatermark(ctx context.Context, br *bridgev2.Bridge, loginID networkid.UserLoginID, meta *slackid.UserLoginMetadata) {
	existing, err := br.GetExistingUserLoginByID(ctx, loginID)
	if err != nil || existing == nil {
		return
	}
	if old, ok := existing.Metadata.(*slackid.UserLoginMetadata); ok && old.CommSyncSyncedUntilMS > meta.CommSyncSyncedUntilMS {
		meta.CommSyncSyncedUntilMS = old.CommSyncSyncedUntilMS
	}
}

// slackChat is what the catch-up needs to page a Slack conversation.
type slackChat struct {
	channelID string
}

// slackCatchUp is the catch-up source of a Slack login.
type slackCatchUp struct{ s *SlackClient }

var _ commsync.Source = slackCatchUp{}

func (c slackCatchUp) Ready() bool {
	s := c.s
	return s.Client != nil && s.BootResp != nil && s.IsRealUser
}

func (c slackCatchUp) Watermark() time.Time {
	ms := c.s.UserLogin.Metadata.(*slackid.UserLoginMetadata).CommSyncSyncedUntilMS
	if ms == 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms)
}

func (c slackCatchUp) SaveWatermark(ctx context.Context, at time.Time) error {
	c.s.UserLogin.Metadata.(*slackid.UserLoginMetadata).CommSyncSyncedUntilMS = at.UnixMilli()
	return c.s.UserLogin.Save(ctx)
}

func (c slackCatchUp) SessionExpired(ctx context.Context, err error) {
	zerolog.Ctx(ctx).Warn().Err(err).Msg("The catch-up found an expired Slack session")
	c.s.invalidateSession(ctx, status.BridgeState{
		StateEvent: status.StateBadCredentials,
		Error:      "slack-invalid-auth",
	})
}

func (c slackCatchUp) HealthChanged(context.Context) {
	if c.s.rtmHelloReceived.Load() {
		c.s.UserLogin.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnected})
	}
}

// catchUpError marks the errors that mean an expired session.
func catchUpError(err error) error {
	if err == nil {
		return nil
	}
	switch slackAPIErrorCode(err) {
	case "invalid_auth", "not_authed", "token_revoked", "token_expired", "account_inactive":
		return fmt.Errorf("%w: %w", commsync.ErrSessionExpired, err)
	}
	return err
}

// slackTimestamp is the time of a Slack ts ("1700000000.000100"), or zero.
func slackTimestamp(ts string) time.Time {
	if ts == "" {
		return time.Time{}
	}
	if _, err := strconv.ParseFloat(ts, 64); err != nil {
		return time.Time{}
	}
	return slackid.ParseSlackTimestamp(ts)
}

// slackTimestampOf is the Slack ts of a time, for the oldest bound of a
// request.
func slackTimestampOf(at time.Time) string {
	return fmt.Sprintf("%d.%06d", at.Unix(), at.Nanosecond()/1000)
}

// changedDMs is every direct message and group direct message of counts
// whose newest message is at or after since. Channels are never listed:
// CommSync bridges direct messages only.
func changedDMs(counts *slack.ClientCountsResponse, since time.Time) []slack.ClientCountsChannel {
	var out []slack.ClientCountsChannel
	seen := map[string]bool{}
	for _, list := range [][]slack.ClientCountsChannel{counts.IMs, counts.MpIMs} {
		for _, ch := range list {
			latest := slackTimestamp(ch.Latest)
			if ch.ID == "" || seen[ch.ID] || latest.IsZero() || latest.Before(since) {
				continue
			}
			seen[ch.ID] = true
			out = append(out, ch)
		}
	}
	return out
}

// ChangedChats lists every direct message and group direct message with
// activity since the watermark, from client.counts (the sidebar of the
// Slack web app). It makes sure each one has a room.
func (c slackCatchUp) ChangedChats(ctx context.Context, since time.Time) ([]commsync.Chat, error) {
	s := c.s
	counts, err := s.Client.ClientCountsContext(ctx, &slack.ClientCountsParams{
		ThreadCountsByChannel: true,
		OrgWideAware:          true,
		IncludeFileChannels:   true,
	})
	if err != nil {
		return nil, catchUpError(err)
	}
	var chats []commsync.Chat
	for _, cc := range changedDMs(counts, since) {
		ch, err := s.fetchChatInfoWithCache(ctx, cc.ID, false)
		if err != nil {
			return nil, catchUpError(err)
		} else if ch == nil || (!ch.IsIM && !ch.IsMpIM) {
			continue
		}
		s.addDMChannel(ch)
		key := s.makePortalKey(ch)
		portal, err := s.Main.br.GetExistingPortalByKey(ctx, key)
		if err != nil {
			return nil, err
		}
		if portal == nil || portal.MXID == "" {
			// The resync makes the room, as the initial sync does.
			s.UserLogin.QueueRemoteEvent(s.wrapChatResync(simplevent.EventMeta{
				PortalKey:    key,
				CreatePortal: true,
			}, "", ch, false))
		}
		chats = append(chats, commsync.Chat{Key: key, LastActivity: slackTimestamp(cc.Latest), Data: &slackChat{channelID: cc.ID}})
	}
	return commsync.WaitForRooms(ctx, s.Main.br, chats, commsync.RoomWait)
}

// catchUpPageSize is how many messages one page reads.
const catchUpPageSize = 200

// MessagesBefore reads one page of a conversation, newest first, through
// the upstream history fetch. A thread whose newest reply is inside the
// pass window brings every reply of that window with it.
func (c slackCatchUp) MessagesBefore(ctx context.Context, chat commsync.Chat, cursor string) (commsync.Page, error) {
	s := c.s
	portal, err := s.Main.br.GetExistingPortalByKey(ctx, chat.Key)
	if err != nil || portal == nil {
		return commsync.Page{}, err
	}
	resp, err := s.FetchMessages(ctx, bridgev2.FetchMessagesParams{
		Portal: portal,
		Cursor: networkid.PaginationCursor(cursor),
		Count:  catchUpPageSize,
	})
	if err != nil || resp == nil {
		return commsync.Page{}, catchUpError(err)
	}
	page := commsync.Page{HasMore: resp.HasMore, Next: string(resp.Cursor)}
	since := c.Watermark().Add(-commsync.Overlap)
	for i := len(resp.Messages) - 1; i >= 0; i-- {
		bm := resp.Messages[i]
		if bm == nil {
			continue
		}
		page.Messages = append(page.Messages, commsync.Message{ID: bm.ID, Timestamp: bm.Timestamp, Data: bm})
		if !bm.ShouldBackfillThread {
			continue
		}
		_, _, lastReply, ok := slackid.ParseMessageID(bm.LastThreadMessage)
		if !ok || slackTimestamp(lastReply).Before(since) {
			continue
		}
		replies, err := c.threadReplies(ctx, portal, bm.ID, since)
		if err != nil {
			return commsync.Page{}, err
		}
		page.Messages = append(page.Messages, replies...)
	}
	return page, nil
}

// threadReplies reads every reply of one thread at or after since, all
// pages, with no count cap.
func (c slackCatchUp) threadReplies(ctx context.Context, portal *bridgev2.Portal, root networkid.MessageID, since time.Time) ([]commsync.Message, error) {
	s := c.s
	_, channelID, threadTS, ok := slackid.ParseMessageID(root)
	if !ok {
		return nil, nil
	}
	var out []commsync.Message
	cursor := ""
	for {
		resp, err := s.Client.GetConversationRepliesContext(ctx, &slack.GetConversationRepliesParameters{
			GetConversationHistoryParameters: slack.GetConversationHistoryParameters{
				ChannelID: channelID,
				Cursor:    cursor,
				Oldest:    slackTimestampOf(since),
				Limit:     catchUpPageSize,
			},
			Timestamp: threadTS,
		})
		if err != nil {
			return nil, catchUpError(err)
		}
		for idx := range resp.Messages {
			msg := &resp.Messages[idx]
			if msg.Timestamp == threadTS {
				continue
			}
			bm := s.wrapBackfillMessage(ctx, portal, &msg.Msg, true)
			out = append(out, commsync.Message{ID: bm.ID, Timestamp: bm.Timestamp, Data: bm})
		}
		next := resp.ResponseMetadata.Cursor
		if !resp.HasMore || next == "" || next == cursor {
			return out, nil
		}
		cursor = next
	}
}

func (c slackCatchUp) Has(ctx context.Context, chat commsync.Chat, id networkid.MessageID) (bool, error) {
	return commsync.HasMessage(ctx, c.s.Main.br, chat.Key, id)
}

func (c slackCatchUp) Queue(_ context.Context, chat commsync.Chat, msgs []commsync.Message, history func(commsync.Message) bool) error {
	converted := make([]*bridgev2.BackfillMessage, 0, len(msgs))
	for _, msg := range msgs {
		if bm, ok := msg.Data.(*bridgev2.BackfillMessage); ok {
			converted = append(converted, bm)
		}
	}
	return commsync.QueueBackfilled(c.s.UserLogin, chat.Key, converted, func(at time.Time) bool {
		return history(commsync.Message{Timestamp: at})
	})
}

// errNotPersonToken is the error of a login with a bot or app token.
var errNotPersonToken = errors.New("CommSync bridges the Slack session of a person only")
