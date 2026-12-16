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

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"maunium.net/go/mautrix/bridgev2"

	"go.mau.fi/mautrix-slack/pkg/commsync"
)

func TestLoginFlowsAreTokenOnly(t *testing.T) {
	s := &SlackConnector{}
	flows := s.GetLoginFlows()
	if len(flows) != 1 || flows[0].ID != LoginFlowIDAuthToken {
		t.Fatalf("flows: %+v", flows)
	}
	for _, id := range []string{LoginFlowIDEmail, LoginFlowIDApp, "other"} {
		if _, err := s.CreateLogin(context.Background(), nil, id); !errors.Is(err, bridgev2.ErrInvalidLoginFlowID) {
			t.Fatalf("%s: got %v", id, err)
		}
	}
	login, err := s.CreateLogin(context.Background(), nil, LoginFlowIDAuthToken)
	if err != nil {
		t.Fatal(err)
	}
	if tl, ok := login.(*SlackTokenLogin); !ok || tl.Main != s {
		t.Fatal("the token login does not know its connector (gateway URL)")
	}
}

func TestIsPersonToken(t *testing.T) {
	for token, want := range map[string]bool{
		"xoxc-1-2-3": true,
		"xoxs-1":     true,
		"xoxb-1":     false,
		"xapp-1":     false,
		"":           false,
	} {
		if isPersonToken(token) != want {
			t.Errorf("%q: want %v", token, want)
		}
	}
}

func TestChangedDMs(t *testing.T) {
	since := time.Unix(1_800_000_000, 0)
	counts := &slack.ClientCountsResponse{
		Channels: []slack.ClientCountsChannel{{ID: "C1", Latest: "1800000100.000100"}},
		IMs: []slack.ClientCountsChannel{
			{ID: "D1", Latest: "1800000100.000100"},
			{ID: "D2", Latest: "1799999999.000000"},
			{ID: "D3", Latest: ""},
			{ID: "D1", Latest: "1800000200.000000"},
		},
		MpIMs: []slack.ClientCountsChannel{{ID: "G1", Latest: "1800000000.000000"}},
	}
	got := changedDMs(counts, since)
	if len(got) != 2 || got[0].ID != "D1" || got[1].ID != "G1" {
		t.Fatalf("got %+v", got)
	}
}

func TestSlackTimestampOf(t *testing.T) {
	at := time.Unix(1_800_000_000, 123_456_000)
	if ts := slackTimestampOf(at); ts != "1800000000.123456" {
		t.Fatalf("got %s", ts)
	}
	if !slackTimestamp(slackTimestampOf(at)).Equal(at) {
		t.Fatal("the ts does not round trip")
	}
	if !slackTimestamp("not a ts").IsZero() {
		t.Fatal("a bad ts parsed")
	}
}

func TestCatchUpErrorMarksAnExpiredSession(t *testing.T) {
	if !errors.Is(catchUpError(slack.SlackErrorResponse{Err: "invalid_auth"}), commsync.ErrSessionExpired) {
		t.Fatal("invalid_auth is not an expired session")
	}
	if errors.Is(catchUpError(slack.SlackErrorResponse{Err: "ratelimited"}), commsync.ErrSessionExpired) {
		t.Fatal("a rate limit is an expired session")
	}
	if catchUpError(nil) != nil {
		t.Fatal("nil mapped")
	}
}

func TestClientWithNoLinkRefuses(t *testing.T) {
	var sc *SlackClient
	if sc.CommSyncLink() != nil {
		t.Fatal("a nil client has a link")
	}
	sc = &SlackClient{}
	if sc.CommSyncLink() != nil {
		t.Fatal("a client with no link has one")
	}
	link := commsync.NewLink("", "")
	sc.commsync.link = link
	if sc.CommSyncLink() == nil {
		t.Fatal("the link is gone")
	}
}
