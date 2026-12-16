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

// Every Slack request of a sign-in goes through the link gateway with the
// link credential of that sign-in (egress.go has the transport).
//
// The credential comes with the cookie answer of a sign-in, in the extra
// field LinkLoginField. The sign-in takes it out of the cookie map before
// the cookies are read, so the field never reaches Slack as a cookie. The
// login metadata stores it (connector.UserLoginMetadata.LinkLogin), so the
// client has it after a restart.

import (
	"errors"
	"net/http"

	linktransport "github.com/havenms/bridge-linktransport"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
)

// LinkLoginField is the sign-in field that carries the link credential.
const LinkLoginField = "commsync_link_login"

// LinkErrorExtraField names the gateway code in the extra data of
// ErrLinkUnavailable.
const LinkErrorExtraField = "com.commsync.link_error"

// The send-status texts of a link error. CommSync reads them (with the
// reason LinkSendStatusDeviceOffline), so keep the words "CommSync Link
// unavailable" and "CommSync Link interrupted".
const (
	// LinkSendStatusDeviceOffline is the send-status reason of a send that
	// did not leave because no computer serves the sign-in.
	LinkSendStatusDeviceOffline event.MessageStatusReason = "device_offline"
	// linkSendStatusUnavailable: the send did not leave.
	linkSendStatusUnavailable = "CommSync Link unavailable: the message did not leave"
	// linkSendStatusInterrupted: the send can have reached Slack.
	linkSendStatusInterrupted = "CommSync Link interrupted: the message may have reached Slack"
)

// ErrLinkUnavailable is the answer when the link gateway could not carry a
// request. It is never a sign-out: Slack did not answer.
var ErrLinkUnavailable = bridgev2.RespError{
	ErrCode:    "COM.COMMSYNC.LINK_UNAVAILABLE",
	Err:        "CommSync Link unavailable: the computer that connects this account to Slack is not available. Try again when it is online.",
	StatusCode: http.StatusBadRequest,
}

// TakeLinkLogin removes the link credential from the answer of a cookie step
// and returns it. What stays in the map is cookies only.
func TakeLinkLogin(fields map[string]string) string {
	linkLogin := fields[LinkLoginField]
	delete(fields, LinkLoginField)
	return linkLogin
}

// AsLinkError is the link error in the chain of err, if there is one.
func AsLinkError(err error) (*linktransport.Error, bool) {
	return linktransport.AsError(err)
}

// LinkUnavailable is ErrLinkUnavailable with the gateway code of err, or nil
// when err is not a link error.
func LinkUnavailable(err error) error {
	linkErr, ok := linktransport.AsError(err)
	if !ok {
		return nil
	}
	mapped := ErrLinkUnavailable
	mapped.ExtraData = map[string]any{LinkErrorExtraField: linkErr.Code}
	return mapped.WithInternalError(err)
}

// WrapSendError gives a send error that the link gateway caused its
// CommSync send status. Any other error comes back as it is.
//
// The status is certain only when the code proves that nothing left. It is
// permanent either way: a send that may have left must not go again by
// itself, and a send that did not leave waits for a person (the bridge never
// queues it).
func WrapSendError(err error) error {
	linkErr, ok := linktransport.AsError(err)
	if !ok {
		return err
	}
	if linkErr.MaybeSent() {
		return bridgev2.WrapErrorInStatus(err).
			WithMessage(linkSendStatusInterrupted).
			WithErrorReason(event.MessageStatusNetworkError).
			WithStatus(event.MessageStatusFail).
			WithIsCertain(false).
			WithSendNotice(true)
	}
	reason := event.MessageStatusNetworkError
	if linkErr.Code == linktransport.CodeDeviceOffline {
		reason = LinkSendStatusDeviceOffline
	}
	return bridgev2.WrapErrorInStatus(err).
		WithMessage(linkSendStatusUnavailable).
		WithErrorReason(reason).
		WithStatus(event.MessageStatusFail).
		WithIsCertain(true).
		WithSendNotice(true)
}

// IsNotSentLinkError is true for a link error that proves nothing left: the
// computer is offline or the gateway is away.
func IsNotSentLinkError(err error) bool {
	linkErr, ok := linktransport.AsError(err)
	return ok && !linkErr.MaybeSent()
}

// errNoGatewayURL is the config error of a link gateway URL that does not
// parse.
var errNoGatewayURL = errors.New("network.link_gateway_url must be an https URL, or an http URL to a loopback address")

// ValidateGatewayURL checks network.link_gateway_url. An empty value is
// valid: then every Slack request fails (egress.go).
func ValidateGatewayURL(gatewayURL string) error {
	if gatewayURL == "" {
		return nil
	}
	if _, err := linktransport.ParseGatewayURL(gatewayURL); err != nil {
		return errors.Join(errNoGatewayURL, err)
	}
	return nil
}
