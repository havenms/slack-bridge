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

// Package commsync holds what CommSync adds to mautrix-slack. The
// connector calls it from a few small hooks, so the upstream files change
// as little as possible.
package commsync

// The result of each send, and the routes CommSync calls.
//
// CommSync moves a message to Delivered or Not delivered when it reads the
// com.beeper.message_send_status event of the send. Two things can stop that
// event:
//
//   - bridgev2 sends it only when matrix.message_status_events is true, and
//     the upstream default is false. ForceMessageStatusEvents sets it to true
//     when the bridge starts.
//   - bridgev2 keeps the event in memory until it goes out. A crash or a
//     restart right after a send can lose it.
//
// For the second case, the route GET /_matrix/provision/v3/commsync/message
// tells CommSync if Slack took a send. It reads the bridge message table only.
// A row with a remote message id for the Matrix event id means that Slack took
// the message. The route never sends anything to Slack.

import (
	"context"
	"fmt"
	"net/http"

	"github.com/rs/zerolog"
	"go.mau.fi/util/exhttp"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"
)

// MessagePath is the provisioning route of the send check.
const MessagePath = "GET /v3/commsync/message"

// DirectPath is the provisioning route that opens the one-to-one chat of a
// person by their Slack user id (the bridge ghost id, `team-user`). It
// is the bridgev2 create-DM handler, on a path that CommSync owns, so an upstream change of the route keeps it.
const DirectPath = "POST /v3/commsync/direct/{identifier}"

// ErrLoginInUse is the answer when the Slack account of a workspace is already signed in
// on another Matrix user. One Slack account belongs to one CommSync person.
var ErrLoginInUse = bridgev2.RespError{
	ErrCode:    "FI.MAU.SLACK.LOGIN_IN_USE",
	Err:        "This account is already signed in on another user.",
	StatusCode: http.StatusConflict,
}

// Prepare runs in the Init of a connector. It sets the two settings that
// CommSync needs, and logs a warning for each one that it changed.
func Prepare(bridge *bridgev2.Bridge) {
	if mx, ok := bridge.Matrix.(*matrix.Connector); ok && ForceMessageStatusEvents(mx.Config) {
		bridge.Log.Warn().Msg("matrix.message_status_events was false; the bridge sets it to true, because CommSync reads the status of every send")
	}
	// The send check reads the message table after a session loss, so that
	// logout must keep the portals and their messages.
	if ForceKeepOnBadCredentials(bridge.Config) {
		bridge.Log.Warn().Msg("bridge.cleanup_on_logout.bad_credentials had an action; the bridge sets it to nothing, because CommSync reads the message table after a session loss")
	}
}

// RegisterRoutes runs in the Start of a connector. It adds the direct-chat
// route and the send check to the provisioning API.
func RegisterRoutes(bridge *bridgev2.Bridge) {
	mx, ok := bridge.Matrix.(*matrix.Connector)
	if !ok || mx.Provisioning == nil || mx.Provisioning.Router == nil {
		return
	}
	mx.Provisioning.Router.HandleFunc(DirectPath, mx.Provisioning.PostCreateDM)
	mx.Provisioning.Router.HandleFunc(MessagePath, handleMessage(mx.Provisioning, bridgeMessageStore{db: bridge.DB}))
}

// CheckLoginInUse refuses a sign-in of an account that another Matrix user
// holds. Upstream gives the login to the new user; CommSync refuses instead.
func CheckLoginInUse(ctx context.Context, bridge *bridgev2.Bridge, loginID networkid.UserLoginID, user *bridgev2.User) error {
	existing, err := bridge.GetExistingUserLoginByID(ctx, loginID)
	if err != nil {
		return fmt.Errorf("failed to check for an existing login: %w", err)
	} else if existing != nil && existing.UserMXID != user.MXID {
		return ErrLoginInUse
	}
	return nil
}

// ForceMessageStatusEvents sets matrix.message_status_events to true. It
// returns true when the config had it off. A nil config changes nothing.
func ForceMessageStatusEvents(cfg *bridgeconfig.Config) bool {
	if cfg == nil || cfg.Matrix.MessageStatusEvents {
		return false
	}
	cfg.Matrix.MessageStatusEvents = true
	return true
}

// ForceKeepOnBadCredentials sets every bridge.cleanup_on_logout.bad_credentials
// action to nothing. It returns true when the config had another action. A
// nil config changes nothing.
//
// CommSync asks the send check about the open sends of a login right after a
// session loss (bad credentials). A cleanup there would delete the portals and
// their message rows, so the check would always answer false, and a send that
// Slack took would show Not delivered. A manual logout is different: it is
// the removal of the line in CommSync, so its cleanup (bridgev2.yq) deletes
// the login's own portals, and CommSync then purges the rooms from the
// homeserver (apps/server/src/providers/bridge/purge.ts).
func ForceKeepOnBadCredentials(cfg *bridgeconfig.BridgeConfig) bool {
	if cfg == nil {
		return false
	}
	bc := &cfg.CleanupOnLogout.BadCredentials
	changed := false
	for _, action := range []*bridgeconfig.CleanupAction{&bc.Private, &bc.Relayed, &bc.SharedNoUsers, &bc.SharedHasUsers} {
		if *action != bridgeconfig.CleanupActionNothing && *action != bridgeconfig.CleanupActionNull {
			*action = bridgeconfig.CleanupActionNothing
			changed = true
		}
	}
	return changed
}

// messageStore is the part of the bridge database that the send check reads.
type messageStore interface {
	GetPartByMXID(ctx context.Context, mxid id.EventID) (*database.Message, error)
	GetLoginByID(ctx context.Context, loginID networkid.UserLoginID) (*database.UserLogin, error)
}

type bridgeMessageStore struct {
	db *database.Database
}

func (s bridgeMessageStore) GetPartByMXID(ctx context.Context, mxid id.EventID) (*database.Message, error) {
	return s.db.Message.GetPartByMXID(ctx, mxid)
}

func (s bridgeMessageStore) GetLoginByID(ctx context.Context, loginID networkid.UserLoginID) (*database.UserLogin, error) {
	return s.db.UserLogin.GetByID(ctx, loginID)
}

// RespMessage is the answer of the send check. At is the time that Slack
// gave the message, in milliseconds since the epoch.
type RespMessage struct {
	Delivered bool  `json:"delivered"`
	At        int64 `json:"at,omitempty"`
}

// messageDelivered answers the send check for one Matrix event.
//
// The answer is delivered only when all of these are true:
//   - the message table has a row for the event, with a remote message id;
//   - the asking user sent the event;
//   - when the row names a receiver login that still exists, the asking user
//     holds that login.
//
// Any other row, or no row, is not delivered.
func messageDelivered(ctx context.Context, store messageStore, user id.UserID, eventID id.EventID) (RespMessage, error) {
	msg, err := store.GetPartByMXID(ctx, eventID)
	if err != nil {
		return RespMessage{}, err
	}
	if msg == nil || msg.ID == "" || msg.SenderMXID != user {
		return RespMessage{}, nil
	}
	if msg.Room.Receiver != "" {
		login, err := store.GetLoginByID(ctx, msg.Room.Receiver)
		if err != nil {
			return RespMessage{}, err
		}
		if login != nil && login.UserMXID != user {
			return RespMessage{}, nil
		}
	}
	resp := RespMessage{Delivered: true}
	if !msg.Timestamp.IsZero() {
		resp.At = msg.Timestamp.UnixMilli()
	}
	return resp, nil
}

// handleMessage serves the send check. The provisioning auth runs first, so
// the user is the owner of the token.
func handleMessage(prov *matrix.ProvisioningAPI, store messageStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		eventID := id.EventID(r.URL.Query().Get("event_id"))
		if eventID == "" || eventID[0] != '$' {
			mautrix.MInvalidParam.WithMessage("event_id must be a Matrix event ID").Write(w)
			return
		}
		resp, err := messageDelivered(r.Context(), store, prov.GetUser(r).MXID, eventID)
		if err != nil {
			zerolog.Ctx(r.Context()).Err(err).Msg("Failed to read the message table for a send check")
			mautrix.MUnknown.WithMessage("Failed to read the message").Write(w)
			return
		}
		exhttp.WriteJSONResponse(w, http.StatusOK, resp)
	}
}
