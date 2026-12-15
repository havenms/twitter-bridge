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
var networkSite = regexp.MustCompile(`req\.C\(\)|req\.NewClient\(|http\.DefaultClient|http\.DefaultTransport|http\.Client\{|http\.Transport\{|websocket\.Dial\(|net\.Dial|tls\.Dial|DialContext|http\.(Get|Post|Head|PostForm)\(|utls\.UClient\(|SetLoginHTTPTransport\(t\.|\.Transport = |UseLink\(|NewLinkClient\(|NewRealmClient\(|NewWebSocketClient\(|commsync\.Refusing`)

// devTools are main packages that the bridge binary does not build.
var devTools = []string{}

// knownSites are the network sites of the tree, each with why it cannot
// reach X or a Juicebox realm except through the link. A new site fails the test until
// a person checks it and adds it here.
var knownSites = map[string]string{
	// Every twittermeow client starts on the refusing transport; UseLink
	// points the HTTP client and the WebSocket client at the link.
	"pkg/twittermeow/client.go|HTTP: &http.Client{":                                                               "starts on commsync.Refusing",
	"pkg/twittermeow/client.go|defaultTransport := commsync.Refusing":                                             "refusing",
	"pkg/twittermeow/client.go|cli.websocketHTTP = commsync.NewLinkClient(commsync.Refusing, defaultHTTPTimeout)": "refusing",
	"pkg/twittermeow/client.go|func (c *Client) UseLink(link *linktransport.Transport) {":                         "link",
	"pkg/twittermeow/client.go|c.HTTP.Transport = link":                                                           "link",
	"pkg/twittermeow/client.go|c.websocketHTTP = commsync.NewWebSocketClient(link, defaultHTTPTimeout)":           "link: DialTLSContext",
	// A client on the link keeps it: SetLoginHTTPTransport ignores a caller's
	// transport once UseLink ran, and nil goes back to defaultTransport (the
	// link, or the refusing transport).
	"pkg/twittermeow/client.go|c.HTTP.Transport = c.defaultTransport": "link or refusing",
	"pkg/twittermeow/client.go|c.HTTP.Transport = transport":          "only a client with no link (upstream tests)",
	// The XChat socket dials with websocketHTTP: the link.
	"pkg/twittermeow/websocket.go|conn, resp, err := websocket.Dial(ctx, wsURL.String(), &websocket.DialOptions{": "link",
	// The Juicebox fallbacks refuse; every caller passes NewRealmClient.
	"pkg/juiceboxgo/client.go|httpClient = commsync.NewLinkClient(commsync.Refusing, 0)":                    "refusing",
	"pkg/juiceboxgo/realm/client.go|httpClient = commsync.NewLinkClient(commsync.Refusing, 30*time.Second)": "refusing",
	// The sign-in and the loaded login both use the link of the sign-in.
	"pkg/connector/commsync.go|client.UseLink(commsync.LinkTransport(gatewayURL, t.linkLogin))": "link",
	"pkg/connector/commsync.go|tc.client.UseLink(tc.commsync.link.Transport)":                   "link",
	// The Juicebox calls: every realm through the client's transport (the
	// link), on any host.
	"pkg/connector/login.go|return CheckJuiceboxRegistration(ctx, configJSON, authTokens, commsync.NewRealmClient(t.client.HTTP.Transport), logger)":                                "realm",
	"pkg/connector/login.go|commsync.NewRealmClient(t.client.HTTP.Transport),":                                                                                                      "realm",
	"pkg/connector/login.go|keys, err := RecoverKeysFromJuicebox(ctx, juiceboxConfigJSON, authTokens, pin, \"\", commsync.NewRealmClient(t.client.HTTP.Transport), juiceboxLogger)": "realm",
	// The sign-in never sets t.loginHTTPTransport (StartWithParams drops a
	// caller's transport), and a client on the link ignores one.
	"pkg/connector/login.go|client.SetLoginHTTPTransport(t.loginHTTPTransport)": "ignored on the link",
	// This package.
	"pkg/commsync/egress.go|return &http.Client{Transport: link, Timeout: timeout}":                                       "NewLinkClient",
	"pkg/commsync/egress.go|func NewLinkClient(link http.RoundTripper, timeout time.Duration) *http.Client {":             "NewLinkClient",
	"pkg/commsync/egress.go|func NewWebSocketClient(link *linktransport.Transport, timeout time.Duration) *http.Client {": "NewWebSocketClient",
	"pkg/commsync/egress.go|Transport: &http.Transport{DialTLSContext: link.DialTLSContext, ForceAttemptHTTP2: false},":   "NewWebSocketClient: the link dials",
	"pkg/commsync/egress.go|func NewRealmClient(link http.RoundTripper) *http.Client {":                                   "NewRealmClient",
	"pkg/commsync/egress.go|return &http.Client{":                                                                         "NewRealmClient and NewWebSocketClient (link only)",
}

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Dir(filepath.Dir(wd))
}

// TestNoDirectPathToX fails on a network site that the table does not
// list, and on a listed site that is gone.
func TestNoDirectPathToX(t *testing.T) {
	t.Run("Juicebox realms", func(t *testing.T) {
		// Every realm X names (and any other host) goes through the link.
		for _, host := range []string{"realm-b.x.com", "realm-east1.x.com", "realm-west1.x.com", "realm.juicebox.example"} {
			link := &recorder{}
			client := NewRealmClient(link)
			resp, err := client.Post("https://"+host+"/req", "application/json", strings.NewReader("{}"))
			if err != nil {
				t.Fatalf("%s: %v", host, err)
			}
			_ = resp.Body.Close()
			if len(link.hosts) != 1 || link.hosts[0] != host {
				t.Fatalf("%s did not go through the link: %v", host, link.hosts)
			}
		}
	})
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
				for _, tool := range devTools {
					if rel == tool {
						return filepath.SkipDir
					}
				}
				return nil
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
					t.Errorf("new network site: %s\n  %s\nCheck that it reaches X only through CommSync Link, then add it to knownSites.", rel, line)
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
