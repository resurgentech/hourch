package ui_test

import (
	"bytes"
	"context"
	"errors"
	"html"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	proto "github.com/resurgentech/hourch/protocol"

	"github.com/resurgentech/hourch/daemon/internal/dispatch"
)

// syncBuf is a log that can be read while hourchd writes it.
type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// browser is a signed-in UI user in one auth mode, under one path prefix.
type browser struct {
	*uenv
	base string // the UI root
	user string
	auth func(*http.Request)
	log  *syncBuf
}

// eachUI runs f in both auth modes, with and without a path prefix.
func eachUI(t *testing.T, f func(t *testing.T, b *browser)) {
	for _, prefix := range []string{"", "/p"} {
		for _, mode := range []string{"htpasswd", "proxy"} {
			t.Run(mode+" prefix="+prefix, func(t *testing.T) {
				b := &browser{base: prefix + "/ui", log: &syncBuf{}}
				log := slog.New(slog.NewTextHandler(b.log, &slog.HandlerOptions{Level: slog.LevelDebug}))
				if mode == "proxy" {
					b.uenv, b.user = proxySetupLog(t, prefix, log), "alice"
					b.auth = func(r *http.Request) {
						r.Header.Set(pSecretH, pSecret1)
						r.Header.Set(pUserH, "alice")
					}
				} else {
					b.uenv, b.user = setupLog(t, prefix, log), uiUser
					b.auth = func(r *http.Request) { r.SetBasicAuth(uiUser, uiPass) }
				}
				f(t, b)
			})
		}
	}
}

func (b *browser) do(r *http.Request) (*http.Response, string) {
	b.t.Helper()
	resp, err := noRedirect.Do(r)
	if err != nil {
		b.t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp, string(body)
}

// see gets a page (path is relative to the UI root).
func (b *browser) see(path string, hdr ...string) (*http.Response, string) {
	b.t.Helper()
	r, _ := http.NewRequest("GET", b.srv.URL+b.base+path, nil)
	b.auth(r)
	for i := 0; i+1 < len(hdr); i += 2 {
		r.Header.Set(hdr[i], hdr[i+1])
	}
	return b.do(r)
}

// send posts a form (kv: names and values) from a page of origin.
func (b *browser) send(path, origin string, kv ...string) (*http.Response, string) {
	b.t.Helper()
	v := url.Values{}
	for i := 0; i+1 < len(kv); i += 2 {
		v.Set(kv[i], kv[i+1])
	}
	r, _ := http.NewRequest("POST", b.srv.URL+b.base+path, strings.NewReader(v.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r.Header.Set("Origin", origin)
	b.auth(r)
	return b.do(r)
}

var workerTokenRe = regexp.MustCompile(`hwt_[0-9a-f]{64}`)

// takeToken posts the request form and returns the token of the answer. It
// never prints the answer, which holds the token.
func (b *browser) takeToken(kv ...string) string {
	b.t.Helper()
	resp, body := b.send("/workers/token", b.srv.URL, kv...)
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Location") != "" {
		b.t.Fatalf("request a token = %d, Location %q", resp.StatusCode, resp.Header.Get("Location"))
	}
	if cc := resp.Header.Get("Cache-Control"); cc != "no-store" {
		b.t.Errorf("token page Cache-Control = %q", cc)
	}
	toks := workerTokenRe.FindAllString(body, -1)
	if len(toks) != 1 {
		b.t.Fatalf("token page shows %d tokens, want 1", len(toks))
	}
	if strings.Index(body, toks[0]) < strings.Index(body, "</main>") {
		b.t.Error("the token is in the region that a live update replaces")
	}
	for _, want := range []string{kv[1], "worker_id", "token_file", "0600", "cannot show it again", `href="` + b.base + `/workers"`} {
		if !strings.Contains(body, want) {
			b.t.Errorf("token page lacks %q", want)
		}
	}
	return toks[0]
}

// refused checks that resp sends the browser back to the Workers page, which
// shows an error holding want.
func (b *browser) refused(name string, resp *http.Response, want string) {
	b.t.Helper()
	loc := resp.Header.Get("Location")
	if resp.StatusCode != http.StatusSeeOther || !strings.HasPrefix(loc, b.base+"/workers?") {
		b.t.Errorf("%s = %d %q", name, resp.StatusCode, loc)
		return
	}
	_, body := b.see(strings.TrimPrefix(loc, b.base))
	_, msg, _ := strings.Cut(body, `<p class="error">`)
	msg, _, _ = strings.Cut(msg, "</p>")
	if !strings.Contains(html.UnescapeString(msg), want) {
		b.t.Errorf("%s: error shown %q, want %q in it", name, msg, want)
	}
}

func (e *uenv) workerFor(token string) string {
	e.t.Helper()
	id, err := e.a.Engine.WorkerForToken(token)
	if err != nil && !errors.Is(err, dispatch.ErrNotFound) {
		e.t.Fatal(err)
	}
	return id
}

func (e *uenv) connect(id string) {
	e.t.Helper()
	if _, err := e.a.Engine.Hello(&conn{}, &proto.Hello{WorkerID: id, Hostname: "h", Tags: []string{"tiny"}, Version: "t"}); err != nil {
		e.t.Fatal(err)
	}
}

// lastEvent is the kind and detail of the newest event about worker id.
func (e *uenv) lastEvent(id string) (kind, detail string) {
	e.t.Helper()
	if err := e.a.Store.DB().QueryRow(`SELECT kind, detail FROM events WHERE worker = ? ORDER BY id DESC LIMIT 1`, id).Scan(&kind, &detail); err != nil {
		e.t.Fatal(err)
	}
	return kind, detail
}

// workerRow is the Workers page's table row of worker id, "" when not listed.
func (b *browser) workerRow(id string) string {
	b.t.Helper()
	_, body := b.see("/workers")
	for _, row := range strings.Split(body, "<tr")[1:] {
		if strings.Contains(row, "<td>"+id+"</td>") {
			row, _, _ = strings.Cut(row, "</tr>")
			return row
		}
	}
	return ""
}

func TestWorkerTokenRequestReplaceRemove(t *testing.T) {
	eachUI(t, func(t *testing.T, b *browser) {
		// The form is on the page, and not in the region a live update replaces.
		action := `<form method="post" action="` + b.base + `/workers/token"`
		_, body := b.see("/workers")
		if at := strings.Index(body, action); at < strings.Index(body, "</main>") {
			t.Fatalf("request form at %d of the Workers page, want it after the live region", at)
		}
		if _, part := b.see("/workers", "X-Partial", "1"); strings.Contains(part, action) {
			t.Error("the live region holds the request form")
		}

		check := func(kind string) {
			t.Helper()
			k, detail := b.lastEvent("vm1")
			if k != kind || detail != `{"by":"ui:`+b.user+`"}` {
				t.Errorf("event = %s %s, want %s by ui:%s", k, detail, kind, b.user)
			}
		}
		first := b.takeToken("worker", "vm1")
		if b.workerFor(first) != "vm1" {
			t.Fatal("the token shown is not vm1's")
		}
		check(dispatch.KindWorkerTokenRequested)

		b.connect("vm1")
		second := b.takeToken("worker", "vm1", "replace", "true")
		if second == first || b.workerFor(first) != "" || b.workerFor(second) != "vm1" {
			t.Fatal("the replaced token still works, or the new one does not")
		}
		if n := len(b.a.Engine.ConnectedWorkers()); n != 0 {
			t.Errorf("%d workers connected after the replacement", n)
		}
		check(dispatch.KindWorkerTokenReplaced)

		b.connect("vm1")
		if !strings.Contains(b.workerRow("vm1"), `action="`+b.base+`/workers/remove"`) {
			t.Fatal("no Remove button for vm1")
		}
		resp, _ := b.send("/workers/remove", b.srv.URL, "worker", "vm1")
		loc := resp.Header.Get("Location")
		if resp.StatusCode != http.StatusSeeOther || !strings.HasPrefix(loc, b.base+"/workers?ok=") {
			t.Fatalf("remove = %d %q", resp.StatusCode, loc)
		}
		if _, body := b.see(strings.TrimPrefix(loc, b.base)); !strings.Contains(body, `<p class="flash">worker vm1 removed</p>`) {
			t.Error("the removal is not confirmed")
		}
		if b.workerRow("vm1") != "" || b.workerFor(second) != "" || len(b.a.Engine.ConnectedWorkers()) != 0 {
			t.Error("vm1 is still listed, connected or let in after its removal")
		}
		check(dispatch.KindWorkerRemoved)
	})
}

func TestWorkerActionRefusals(t *testing.T) {
	eachUI(t, func(t *testing.T, b *browser) {
		tok := b.takeToken("worker", "vm1")
		for _, c := range []struct {
			name, path string
			form       []string
			want       string
		}{
			{"request, no name", "/workers/token", nil, "invalid worker id"},
			{"request, bad name", "/workers/token", []string{"worker", "a b"}, "invalid worker id"},
			{"request, has a token", "/workers/token", []string{"worker", "vm1"}, "already has a token"},
			{"request, in the file", "/workers/token", []string{"worker", "w1"}, "tokens_file"},
			{"replace, in the file", "/workers/token", []string{"worker", "w1", "replace", "true"}, "tokens_file"},
			{"replace, has none", "/workers/token", []string{"worker", "vm2", "replace", "true"}, "no token from hourchd to replace"},
			{"remove, bad name", "/workers/remove", []string{"worker", "a/b"}, "invalid worker id"},
			{"remove, in the file", "/workers/remove", []string{"worker", "w1"}, "tokens_file"},
			{"remove, unknown", "/workers/remove", []string{"worker", "vm2"}, "knows no worker vm2"},
		} {
			resp, _ := b.send(c.path, b.srv.URL, c.form...)
			b.refused(c.name, resp, c.want)
		}
		if b.workerFor(tok) != "vm1" {
			t.Error("a refusal changed vm1's token")
		}
	})
}

func TestWorkerActionsGuarded(t *testing.T) {
	eachUI(t, func(t *testing.T, b *browser) {
		tok := b.takeToken("worker", "vm1")
		for _, origin := range []string{"https://evil.example", ""} {
			for _, c := range []struct {
				path string
				form []string
			}{
				{"/workers/token", []string{"worker", "vm2"}},
				{"/workers/token", []string{"worker", "vm1", "replace", "true"}},
				{"/workers/remove", []string{"worker", "vm1"}},
			} {
				if resp, _ := b.send(c.path, origin, c.form...); resp.StatusCode != http.StatusForbidden {
					t.Errorf("POST %s %v from %q = %d", c.path, c.form, origin, resp.StatusCode)
				}
			}
		}
		signedIn := b.auth
		b.auth = func(*http.Request) {}
		for _, path := range []string{"/workers/token", "/workers/remove"} {
			if resp, _ := b.send(path, b.srv.URL, "worker", "vm1", "replace", "true"); resp.StatusCode != http.StatusUnauthorized {
				t.Errorf("POST %s without signing in = %d", path, resp.StatusCode)
			}
		}
		b.auth = signedIn
		if b.workerFor(tok) != "vm1" {
			t.Error("a rejected post changed vm1's token")
		}
		if _, err := b.a.Engine.RequestWorkerToken("t", "vm2", false); err != nil {
			t.Errorf("a rejected post made a token for vm2: %v", err)
		}
	})
}

// The token is in the answer to the request and nowhere else. No hash of it
// is anywhere.
func TestWorkerTokenShownOnce(t *testing.T) {
	eachUI(t, func(t *testing.T, b *browser) {
		first := b.takeToken("worker", "vm1")
		b.connect("vm1")
		second := b.takeToken("worker", "vm1", "replace", "true")
		b.connect("vm1")
		clean := func(where, text string) {
			t.Helper()
			for _, tok := range []string{first, second} {
				if strings.Contains(text, strings.TrimPrefix(tok, "hwt_")) || strings.Contains(text, dispatch.HashToken(tok)) {
					t.Errorf("%s: holds a worker token or its hash", where)
				}
			}
		}
		look := func() {
			t.Helper()
			for _, p := range []string{"/workers", "/workers/token", "/runs"} {
				for _, hdr := range [][]string{nil, {"X-Partial", "1"}} {
					resp, body := b.see(p, hdr...)
					clean("GET "+p, body)
					clean("redirect of GET "+p, resp.Header.Get("Location"))
				}
			}
		}
		look()
		resp, body := b.send("/workers/token", b.srv.URL, "worker", "vm1")
		clean("refusal", body+resp.Header.Get("Location"))
		_, body = b.see(strings.TrimPrefix(resp.Header.Get("Location"), b.base))
		clean("refusal shown", body)
		resp, body = b.send("/workers/remove", b.srv.URL, "worker", "vm1")
		clean("removal", body+resp.Header.Get("Location"))
		look()

		// The events since the start.
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		r, _ := http.NewRequestWithContext(ctx, "GET", b.srv.URL+b.base+"/events", nil)
		b.auth(r)
		r.Header.Set("Last-Event-ID", "0")
		ev, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		stream, _ := io.ReadAll(ev.Body) // ends at the ctx deadline
		ev.Body.Close()
		if !strings.Contains(string(stream), "event: worker") {
			t.Error("no worker event in the stream (the test did not look at one)")
		}
		clean("events", string(stream))

		logged := b.log.String()
		for _, want := range []string{"worker token requested", "worker token replaced", "worker removed", "by=ui:" + b.user} {
			if !strings.Contains(logged, want) {
				t.Errorf("the log lacks %q (the test did not look at it)", want)
			}
		}
		clean("log", logged)
	})
}

// On the page that shows a token the script refreshes the live region from
// the same path: it must get that page's own live region, without a token. A
// browser that goes there directly lands on the Workers page.
func TestWorkerTokenPageLiveRefresh(t *testing.T) {
	eachUI(t, func(t *testing.T, b *browser) {
		region := func(body string) string {
			_, body, _ = strings.Cut(body, `<main id="content">`)
			body, _, _ = strings.Cut(body, "</main>")
			return body
		}
		_, shown := b.send("/workers/token", b.srv.URL, "worker", "vm1")
		if workerTokenRe.MatchString(region(shown)) || !strings.Contains(region(shown), "<h1>") {
			t.Fatal("the token page has no live region, or shows the token in it")
		}
		b.connect("vm1")
		resp, part := b.see("/workers/token", "X-Partial", "1")
		if resp.StatusCode != http.StatusOK || strings.Contains(part, "<html") || region(part) != region(shown) {
			t.Errorf("live refresh = %d, the page's own live region = %v", resp.StatusCode, region(part) == region(shown))
		}
		if !strings.Contains(part, "workers connected <b>1</b>") {
			t.Error("the refreshed header does not count the worker that connected")
		}
		resp, _ = b.see("/workers/token")
		if resp.StatusCode != http.StatusSeeOther || resp.Header.Get("Location") != b.base+"/workers" {
			t.Errorf("GET of the token page = %d %q", resp.StatusCode, resp.Header.Get("Location"))
		}
	})
}

// Workers of tokens_file show that and have no button. Every other listed
// worker can be removed, whatever its id ("." and ".." are worker ids that a
// browser would drop from a URL path) and whether it has a token or not.
func TestWorkersPageRemoveButtons(t *testing.T) {
	eachUI(t, func(t *testing.T, b *browser) {
		b.connect("w1")
		row := b.workerRow("w1")
		if !strings.Contains(row, "managed in tokens_file") || strings.Contains(row, "<form") {
			t.Errorf("row of a worker of tokens_file: %s", row)
		}
		b.takeToken("worker", "..")
		for _, id := range []string{".", "..", "vm1"} {
			b.connect(id)
			row := b.workerRow(id)
			if strings.Contains(row, "tokens_file") || !strings.Contains(row, `<form method="post" action="`+b.base+`/workers/remove"`) ||
				!strings.Contains(row, `name="worker" value="`+id+`"`) {
				t.Errorf("no Remove button for %q: %s", id, row)
				continue
			}
			if resp, _ := b.send("/workers/remove", b.srv.URL, "worker", id); !strings.Contains(resp.Header.Get("Location"), "?ok=") {
				t.Errorf("remove %q = %d %q", id, resp.StatusCode, resp.Header.Get("Location"))
			}
			if b.workerRow(id) != "" {
				t.Errorf("%q is still listed", id)
			}
		}
	})
}

// Every page's header, the Workers page's too, shows the number of connected
// workers, not of listed ones.
func TestHeaderCountsConnectedWorkers(t *testing.T) {
	eachUI(t, func(t *testing.T, b *browser) {
		want := func(n string) {
			t.Helper()
			for _, p := range []string{"/runs", "/workers"} {
				_, body := b.see(p)
				_, got, _ := strings.Cut(body, "workers connected <b>")
				got, _, _ = strings.Cut(got, "</b>")
				if got != n {
					t.Errorf("%s: header shows %q workers connected, want %s", p, got, n)
				}
			}
		}
		want("0")
		b.connect("vm1")
		c := &conn{}
		sess, err := b.a.Engine.Hello(c, &proto.Hello{WorkerID: "vm2", Hostname: "h", Tags: []string{"tiny"}, Version: "t"})
		if err != nil {
			t.Fatal(err)
		}
		want("2")
		b.a.Engine.Disconnect(sess)
		want("1")
		if b.workerRow("vm2") == "" {
			t.Error("the disconnected worker is not listed (the test did not tell the counts apart)")
		}
	})
}
