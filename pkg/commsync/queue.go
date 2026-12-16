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

package commsync

import (
	"context"
	"fmt"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
)

// RoomWait is how long a pass waits for the rooms of new chats.
const RoomWait = time.Minute

// WaitForRooms keeps the chats that have a room. It waits up to wait for
// the rooms that the chat list resync is still making. A chat that gets no
// room is one that the bridge does not bridge; it is logged and left out.
func WaitForRooms(ctx context.Context, bridge *bridgev2.Bridge, chats []Chat, wait time.Duration) ([]Chat, error) {
	deadline := time.Now().Add(wait)
	out := make([]Chat, 0, len(chats))
	for _, chat := range chats {
		for {
			portal, err := bridge.GetExistingPortalByKey(ctx, chat.Key)
			if err != nil {
				return nil, err
			}
			if portal != nil && portal.MXID != "" {
				out = append(out, chat)
				break
			}
			if time.Now().After(deadline) {
				zerolog.Ctx(ctx).Warn().Str("portal_id", string(chat.Key.ID)).Msg("A changed chat has no room; the catch-up leaves it out")
				break
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(500 * time.Millisecond):
			}
		}
	}
	return out, nil
}

// HasMessage is true when the bridge database holds a message.
func HasMessage(ctx context.Context, bridge *bridgev2.Bridge, key networkid.PortalKey, id networkid.MessageID) (bool, error) {
	part, err := bridge.DB.Message.GetFirstPartByID(ctx, key.Receiver, id)
	return part != nil, err
}

// QueueBackfilled queues converted messages, and their reactions, as live
// remote events. history marks the ones that CommSync files as history. The
// portal drops a message that it holds already, so a message that the
// socket delivers at the same time is never bridged twice.
func QueueBackfilled(login *bridgev2.UserLogin, key networkid.PortalKey, msgs []*bridgev2.BackfillMessage, history func(time.Time) bool) error {
	for _, bm := range msgs {
		if bm == nil || bm.ConvertedMessage == nil {
			continue
		}
		cm := bm.ConvertedMessage
		if history(bm.Timestamp) {
			MarkHistory(cm)
		}
		res := login.QueueRemoteEvent(&simplevent.Message[*bridgev2.BackfillMessage]{
			EventMeta: simplevent.EventMeta{
				Type: bridgev2.RemoteEventMessage,
				LogContext: func(c zerolog.Context) zerolog.Context {
					return c.Str("update", "commsync_catch_up").Str("message_id", string(bm.ID))
				},
				PortalKey:   key,
				Sender:      bm.Sender,
				Timestamp:   bm.Timestamp,
				StreamOrder: bm.StreamOrder,
			},
			ID:            bm.ID,
			TransactionID: bm.TxnID,
			Data:          bm,
			ConvertMessageFunc: func(context.Context, *bridgev2.Portal, bridgev2.MatrixAPI, *bridgev2.BackfillMessage) (*bridgev2.ConvertedMessage, error) {
				return cm, nil
			},
		})
		if !res.Success {
			return fmt.Errorf("failed to queue a caught-up message: %w", res.Error)
		}
		for _, reaction := range bm.Reactions {
			if reaction == nil {
				continue
			}
			ts := reaction.Timestamp
			if ts.IsZero() {
				ts = bm.Timestamp.Add(time.Millisecond)
			}
			login.QueueRemoteEvent(&simplevent.Reaction{
				EventMeta: simplevent.EventMeta{
					Type:      bridgev2.RemoteEventReaction,
					PortalKey: key,
					Sender:    reaction.Sender,
					Timestamp: ts,
				},
				TargetMessage:  bm.ID,
				EmojiID:        reaction.EmojiID,
				Emoji:          reaction.Emoji,
				ExtraContent:   reaction.ExtraContent,
				ReactionDBMeta: reaction.DBMetadata,
			})
		}
	}
	return nil
}
