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

// Where each Slack request leaves from.
//
// Every request of a login goes through the link gateway, and a program on
// the person's own computer makes it (github.com/havenms/bridge-linktransport).
// That is the Web API (slack.com/api and the workspace host), the edge API,
// the RTM WebSocket (wss-primary.slack.com), the file downloads
// (files.slack.com), the avatars and custom emoji (slack-edge.com), and
// the external image proxy (slack-imgs.com).
//
// Three kinds of client exist:
//   - the slackgo client of a login (NewLinkClient on the login's link);
//   - the RTM dialer of a login (NewWebSocketDialer: the link dials);
//   - the shared download client of the message converter
//     (ContextTransport): it takes the link from the request context, and
//     refuses a request that has none.
//
// This file is the only place that builds a transport. The test in
// transport_guard_test.go fails on any other.

import (
	"context"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
	linktransport "github.com/havenms/bridge-linktransport"
)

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
// checkRedirect may be nil.
func NewLinkClient(link http.RoundTripper, timeout time.Duration, checkRedirect func(*http.Request, []*http.Request) error) *http.Client {
	return &http.Client{Transport: link, Timeout: timeout, CheckRedirect: checkRedirect}
}

// NewWebSocketDialer is the RTM dialer of a login. The link dials
// (DialTLSContext): the program on the person's computer makes the TLS
// connection, and attaches the session cookie that it holds. The dialer
// uses no proxy and keeps no jar; slackgo adds its own jar of markers.
func NewWebSocketDialer(link *linktransport.Transport) *websocket.Dialer {
	return &websocket.Dialer{
		NetDialTLSContext: link.DialTLSContext,
		HandshakeTimeout:  45 * time.Second,
	}
}

type linkKey struct{}

// WithLink puts the link of a login on a context, for the shared download
// client (ContextTransport).
func WithLink(ctx context.Context, link http.RoundTripper) context.Context {
	if link == nil {
		return ctx
	}
	return context.WithValue(ctx, linkKey{}, link)
}

// LinkCarrier is a login client that knows its link.
type LinkCarrier interface {
	CommSyncLink() http.RoundTripper
}

// WithLinkOf puts the link of client on ctx, when client carries one.
func WithLinkOf(ctx context.Context, client any) context.Context {
	if carrier, ok := client.(LinkCarrier); ok {
		return WithLink(ctx, carrier.CommSyncLink())
	}
	return ctx
}

// ContextTransport sends a request through the link on its context. A
// request with no link is refused: the bridge never fetches a Slack file,
// avatar, or emoji from its own address.
type ContextTransport struct{}

func (ContextTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if link, ok := req.Context().Value(linkKey{}).(http.RoundTripper); ok {
		return link.RoundTrip(req)
	}
	return Refusing.RoundTrip(req)
}

// NewDownloadClient is the shared download client of the message
// converter: every request goes through the link on its context.
func NewDownloadClient(timeout time.Duration) http.Client {
	return http.Client{Transport: ContextTransport{}, Timeout: timeout}
}
