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
	"bufio"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// networkSite matches a line that can build or pick a network path: a
// client, a transport, a dialer, a proxy, or the link of a client.
var networkSite = regexp.MustCompile(`http\.DefaultClient|http\.DefaultTransport|http\.Client\{|http\.Transport\{|websocket\.Dial\(|websocket\.Dialer\{|net\.Dial|tls\.Dial|DialContext|NetDialTLSContext|http\.(Get|Post|Head|PostForm)\(|\.Transport = |NewLinkClient\(|NewWebSocketDialer\(|NewDownloadClient\(|commsync\.Refusing|OptionHTTPClient\(|RTMOptionDialer\(|socketmode\.New\(|LinkTransport\(`)

// devTools are files and folders that the bridge binary does not build.
var devTools = []string{
	// `go run`, behind the build tag `ignore`: it writes emoji.json.
	"pkg/emoji/emoji-generate.go",
}

// knownSites are the network sites of the tree, each with why it cannot
// reach Slack except through the link. A new site fails the test until a
// person checks it and adds it here.
var knownSites = map[string]string{
	// The slackgo client of a login: the link of the login.
	"pkg/connector/client.go|slack.OptionHTTPClient(commsync.NewLinkClient(link, slackHTTPTimeout, slackCheckRedirect)),": "link",
	// The RTM socket: the link dials (DialTLSContext).
	"pkg/connector/client.go|sc.RTM = client.NewRTM(slack.RTMOptionDialer(commsync.NewWebSocketDialer(link.Transport)))": "link: DialTLSContext",
	// Socket mode is the bot login. LoadUserLogin never makes a client for
	// a token that is not a person's, so this line never runs.
	"pkg/connector/client.go|sc.SocketMode = socketmode.New(": "unreachable: no bot login",
	// The web API methods that slackgo lacks (the threads view of the
	// catch-up): the link of the login.
	"pkg/connector/commsync.go|s.commsync.api = commsync.NewLinkClient(link.Transport, slackHTTPTimeout, slackCheckRedirect)": "link",
	// The sign-in: the link of the sign-in's credential.
	"pkg/connector/login-cookie.go|client := makeSlackClient(&s.User.Log, commsync.LinkTransport(gatewayURL, linkLogin), token, cookieToken, \"\")": "link",
	// The email and app flows are off (GetLoginFlows); their clients refuse.
	"pkg/connector/login-app.go|client := makeSlackClient(&s.User.Log, commsync.Refusing, token, \"\", appToken)":                   "refusing",
	"pkg/connector/login-email-api.go|&http.Client{Jar: jar, Timeout: slackLoginDefaultRequestTime, Transport: commsync.Refusing},": "refusing",
	// The shared download client: the link on the request context.
	"pkg/msgconv/msgconv.go|HTTP: commsync.NewDownloadClient(60 * time.Second),": "link of the context",
	// This package.
	"pkg/commsync/watch.go|t := LinkTransport(gatewayURL, linkLogin)":                                                                                                   "link",
	"pkg/commsync/egress.go|func LinkTransport(gatewayURL, linkLogin string) *linktransport.Transport {":                                                                "link",
	"pkg/commsync/egress.go|func NewLinkClient(link http.RoundTripper, timeout time.Duration, checkRedirect func(*http.Request, []*http.Request) error) *http.Client {": "NewLinkClient",
	"pkg/commsync/egress.go|return &http.Client{Transport: link, Timeout: timeout, CheckRedirect: checkRedirect}":                                                       "NewLinkClient",
	"pkg/commsync/egress.go|func NewWebSocketDialer(link *linktransport.Transport) *websocket.Dialer {":                                                                 "NewWebSocketDialer",
	"pkg/commsync/egress.go|return &websocket.Dialer{":                                                                                                                  "NewWebSocketDialer",
	"pkg/commsync/egress.go|NetDialTLSContext: link.DialTLSContext,":                                                                                                    "NewWebSocketDialer: the link dials",
	"pkg/commsync/egress.go|func NewDownloadClient(timeout time.Duration) http.Client {":                                                                                "NewDownloadClient",
	"pkg/commsync/egress.go|return http.Client{Transport: ContextTransport{}, Timeout: timeout}":                                                                        "NewDownloadClient: the link of the context",
}

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Dir(filepath.Dir(wd))
}

// TestNoDirectPathToSlack fails on a network site that the table does not
// list, and on a listed site that is gone.
func TestNoDirectPathToSlack(t *testing.T) {
	root := repoRoot(t)
	found := map[string]bool{}
	for _, dir := range []string{"pkg", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(root, path)
			rel = filepath.ToSlash(rel)
			if d.IsDir() {
				return nil
			}
			for _, tool := range devTools {
				if rel == tool {
					return nil
				}
			}
			if !strings.HasSuffix(rel, ".go") || strings.HasSuffix(rel, "_test.go") {
				return nil
			}
			f, err := os.Open(path)
			if err != nil {
				return err
			}
			defer f.Close()
			scanner := bufio.NewScanner(f)
			scanner.Buffer(make([]byte, 1024*1024), 1024*1024)
			for scanner.Scan() {
				line := strings.TrimSpace(scanner.Text())
				if strings.HasPrefix(line, "//") || !networkSite.MatchString(line) {
					continue
				}
				key := rel + "|" + line
				found[key] = true
				if _, ok := knownSites[key]; !ok {
					t.Errorf("new network site: %s\n  %s\nCheck that it reaches Slack only through CommSync Link, then add it to knownSites.", rel, line)
				}
			}
			return scanner.Err()
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for key := range knownSites {
		if !found[key] {
			t.Errorf("a listed network site is gone; remove it from knownSites: %s", key)
		}
	}
}
