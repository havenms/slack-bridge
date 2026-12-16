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
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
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

type recorder struct {
	hosts []string
}

func (r *recorder) RoundTrip(req *http.Request) (*http.Response, error) {
	r.hosts = append(r.hosts, req.URL.Host)
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
}

func TestWebSocketDialerDialsThroughTheLink(t *testing.T) {
	dialer := NewWebSocketDialer(LinkTransport("", ""))
	if dialer.NetDialTLSContext == nil || dialer.Proxy != nil || dialer.NetDial != nil || dialer.NetDialContext != nil || dialer.Jar != nil {
		t.Fatal("the RTM dialer does not dial through the link only")
	}
	if _, err := dialer.NetDialTLSContext(context.Background(), "tcp", "wss-primary.slack.com:443"); err == nil {
		t.Fatal("a link with no gateway dialed")
	}
	if _, _, err := dialer.Dial("wss://wss-primary.slack.com/?token=xoxc-1", nil); err == nil {
		t.Fatal("a link with no gateway opened the RTM socket")
	}
}

func TestDownloadClientUsesTheLinkOfTheContext(t *testing.T) {
	client := NewDownloadClient(time.Second)
	// No link on the context: refused, nothing leaves.
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://files.slack.com/files-pri/T1-F1/a.png", nil)
	if _, err := client.Do(req); err == nil {
		t.Fatal("a download with no link left")
	} else if _, ok := linktransport.AsError(err); !ok {
		t.Fatalf("not a link refusal: %v", err)
	}
	link := &recorder{}
	ctx := WithLinkOf(context.Background(), carrier{link})
	for _, raw := range []string{"https://files.slack.com/f", "https://avatars.slack-edge.com/a.png", "https://emoji.slack-edge.com/T1/e.png", "https://slack-imgs.com/?url=x"} {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, raw, nil)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
	}
	if strings.Join(link.hosts, ",") != "files.slack.com,avatars.slack-edge.com,emoji.slack-edge.com,slack-imgs.com" {
		t.Fatalf("link hosts: %v", link.hosts)
	}
	if WithLinkOf(context.Background(), struct{}{}).Value(linkKey{}) != nil {
		t.Fatal("a client with no link put one on the context")
	}
}

type carrier struct{ link http.RoundTripper }

func (c carrier) CommSyncLink() http.RoundTripper { return c.link }

func TestLinkClientUsesTheLink(t *testing.T) {
	link := &recorder{}
	client := NewLinkClient(link, time.Second, nil)
	resp, err := client.Get("https://northwind.slack.com/api/conversations.history")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if len(link.hosts) != 1 || link.hosts[0] != "northwind.slack.com" {
		t.Fatalf("link hosts: %v", link.hosts)
	}
}
