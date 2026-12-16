package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	api "github.com/resurgentech/hourch/api"
	flow "github.com/resurgentech/hourch/flow"
	worker "github.com/resurgentech/hourch/worker"

	"github.com/resurgentech/hourch/daemon/internal/app"
	"github.com/resurgentech/hourch/daemon/internal/config"
	"github.com/resurgentech/hourch/daemon/internal/objects"
)

const (
	subTok  = "tok-cli-submitter"
	fileTok = "tok-cli-file-worker"
)

// cli is an in-process hourchd that the environment points worker-token at,
// and an empty directory for its files. No test here puts a token, or output
// that may hold one, in a failure message.
type cli struct {
	t    *testing.T
	dir  string
	url  string
	mu   sync.Mutex
	hook func(next http.Handler, w http.ResponseWriter, r *http.Request)
	reqs int
}

func newCLI(t *testing.T) *cli {
	t.Helper()
	state := t.TempDir()
	cfg := config.Default()
	cfg.StateDir = filepath.Join(state, "state")
	cfg.TokensFile = filepath.Join(state, "tokens.yaml")
	cfg.MinIO.Endpoint = "minio.test:9000" // required; never connected to
	cfg.Powerwarden.URL = ""
	cfg.UI.Enabled = false
	tokens := "submitters:\n  alice: " + subTok + "\nworkers:\n  builder01: " + fileTok + "\n"
	if err := os.WriteFile(cfg.TokensFile, []byte(tokens), 0o600); err != nil {
		t.Fatal(err)
	}
	a, err := app.Build(cfg, app.Deps{Objects: objects.NewMem(), Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	c := &cli{t: t, dir: t.TempDir()}
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		c.reqs++
		hook := c.hook
		c.mu.Unlock()
		if hook != nil {
			hook(a.Handler(), w, r)
			return
		}
		a.Handler().ServeHTTP(w, r)
	}))
	c.url = front.URL
	t.Cleanup(func() {
		front.Close()
		cancel()
		if err := a.Close(); err != nil {
			t.Errorf("close hourchd: %v", err)
		}
	})
	t.Setenv(flow.EnvHourchdURL, front.URL)
	t.Setenv(flow.EnvHourchdToken, subTok)
	t.Setenv(flow.EnvHourchdTokenFile, filepath.Join(state, "no-token"))
	t.Setenv(flow.EnvHourchdKeyRequestURL, "")
	t.Setenv("XDG_CONFIG_HOME", state)
	return c
}

// onRequest has f answer every later request in place of hourchd (next).
func (c *cli) onRequest(f func(next http.Handler, w http.ResponseWriter, r *http.Request)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hook = f
}

// requests is how many requests arrived since the last call.
func (c *cli) requests() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.reqs
	c.reqs = 0
	return n
}

func (c *cli) path(name string) string { return filepath.Join(c.dir, name) }

// run runs `hourchd worker-token args...` and wants the exit code. No output
// may ever hold a worker token.
func (c *cli) run(want int, args ...string) (stdout, stderr string) {
	c.t.Helper()
	return c.runCtx(c.t.Context(), want, args...)
}

func (c *cli) runCtx(ctx context.Context, want int, args ...string) (stdout, stderr string) {
	c.t.Helper()
	var o, e bytes.Buffer
	code := workerToken(ctx, args, &o, &e)
	if strings.Contains(o.String()+e.String(), "hwt_") {
		c.t.Fatalf("%q: a worker token is in the output", args)
	}
	if code != want {
		c.t.Fatalf("%q: exit %d, want %d\nstdout: %s\nstderr: %s", args, code, want, o.String(), e.String())
	}
	return o.String(), e.String()
}

// token is the token in a file, read as the worker reads it. The file must be
// mode 0600 and hold one line.
func (c *cli) token(name string) string {
	c.t.Helper()
	st, err := os.Lstat(c.path(name))
	if err != nil {
		c.t.Fatal(err)
	}
	if st.Mode() != 0o600 {
		c.t.Fatalf("%s has mode %v, want a regular file with 0600", name, st.Mode())
	}
	tok, err := worker.ReadTokenFile(c.path(name))
	if err != nil {
		c.t.Fatal(err)
	}
	b, _ := os.ReadFile(c.path(name))
	if !strings.HasPrefix(tok, "hwt_") || string(b) != tok+"\n" {
		c.t.Fatalf("%s does not hold one token and a newline", name)
	}
	return tok
}

// wantFiles wants exactly these names in the directory (no temporary files).
func (c *cli) wantFiles(names ...string) {
	c.t.Helper()
	list, err := os.ReadDir(c.dir)
	if err != nil {
		c.t.Fatal(err)
	}
	var got []string
	for _, e := range list {
		got = append(got, e.Name())
	}
	if strings.Join(got, " ") != strings.Join(names, " ") {
		c.t.Fatalf("files %q, want %q", got, names)
	}
}

func (c *cli) write(name, content string, mode os.FileMode) {
	c.t.Helper()
	if err := os.WriteFile(c.path(name), []byte(content), mode); err != nil {
		c.t.Fatal(err)
	}
}

func (c *cli) wantContent(name, want string) {
	c.t.Helper()
	b, err := os.ReadFile(c.path(name))
	if err != nil {
		c.t.Fatal(err)
	}
	if string(b) != want {
		c.t.Fatalf("%s was changed", name)
	}
}

func (c *cli) call(method, path, token string) (int, []byte) {
	c.t.Helper()
	req, err := http.NewRequest(method, c.url+path, nil)
	if err != nil {
		c.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		c.t.Fatal(err)
	}
	return resp.StatusCode, b
}

// wantWorker wants hourchd to take tok, or not, as a worker's token.
func (c *cli) wantWorker(tok string, want bool) {
	c.t.Helper()
	code, _ := c.call("GET", "/v1/worker/jobs/x/context", tok)
	if got := code != 401 && code != 403; got != want {
		c.t.Fatalf("a worker route answers %d; token accepted = %v, want %v", code, got, want)
	}
}

// refusal is hourchd's own message for a call that it refuses with status.
func (c *cli) refusal(status int, method, path, token string) string {
	c.t.Helper()
	code, b := c.call(method, path, token)
	if code != status {
		c.t.Fatalf("%s %s = %d, want %d", method, path, code, status)
	}
	var e api.Error
	if err := json.Unmarshal(b, &e); err != nil || e.Message == "" {
		c.t.Fatalf("%s %s: no message (%v)", method, path, err)
	}
	return e.Message
}

func contains(t *testing.T, s string, parts ...string) {
	t.Helper()
	for _, p := range parts {
		if !strings.Contains(s, p) {
			t.Errorf("%q does not contain %q", s, p)
		}
	}
}

func TestWorkerTokenRequest(t *testing.T) {
	c := newCLI(t)
	c.onRequest(func(next http.Handler, w http.ResponseWriter, r *http.Request) {
		// FILE is there before the token is made, and private.
		if st, err := os.Stat(c.path("vm1.token")); err != nil || st.Mode() != 0o600 || st.Size() != 0 {
			t.Errorf("FILE during the request: %v", err)
		}
		next.ServeHTTP(w, r)
	})
	stdout, stderr := c.run(0, "request", "--out", c.path("vm1.token"), "vm1")
	contains(t, stdout, c.path("vm1.token"), "vm1")
	if stderr != "" {
		t.Errorf("stderr: %q", stderr)
	}
	c.onRequest(nil)
	c.wantFiles("vm1.token")
	c.wantWorker(c.token("vm1.token"), true)
}

func TestWorkerTokenReplace(t *testing.T) {
	c := newCLI(t)
	c.run(0, "request", "--out", c.path("f"), "vm1")
	old := c.token("f")
	// A looser mode does not survive the swap.
	if err := os.Chmod(c.path("f"), 0o644); err != nil {
		t.Fatal(err)
	}
	c.onRequest(func(next http.Handler, w http.ResponseWriter, r *http.Request) {
		c.wantContent("f", old+"\n")
		next.ServeHTTP(w, r)
	})
	stdout, stderr := c.run(0, "request", "--replace", "--out", c.path("f"), "vm1")
	contains(t, stdout, c.path("f"), "vm1")
	if stderr != "" {
		t.Errorf("stderr: %q", stderr)
	}
	c.onRequest(nil)
	c.wantFiles("f")
	second := c.token("f")
	c.wantWorker(old, false)
	c.wantWorker(second, true)

	// FILE need not exist.
	c.run(0, "request", "--replace", "--out", c.path("g"), "vm1")
	c.wantFiles("f", "g")
	c.wantWorker(second, false)
	c.wantWorker(c.token("g"), true)
}

func TestWorkerTokenRemove(t *testing.T) {
	c := newCLI(t)
	c.run(0, "request", "--out", c.path("f"), "vm1")
	stdout, stderr := c.run(0, "remove", "vm1")
	contains(t, stdout, "vm1")
	if stderr != "" {
		t.Errorf("stderr: %q", stderr)
	}
	c.wantWorker(c.token("f"), false)
}

// Every refusal is hourchd's message on stderr and exit 1. A refused request
// leaves no new file, and an old one as it was.
func TestWorkerTokenRefusals(t *testing.T) {
	c := newCLI(t)
	c.run(0, "request", "--out", c.path("vm1"), "vm1")
	vm1 := c.token("vm1")
	c.write("old", "old content\n", 0o640)
	for _, tc := range []struct {
		name    string
		status  int
		token   string
		id      string
		replace bool
	}{
		{"worker exists", 409, subTok, "vm1", false},
		{"worker in tokens_file", 409, subTok, "builder01", false},
		{"replace in tokens_file", 409, subTok, "builder01", true},
		{"nothing to replace", 404, subTok, "vm2", true},
		{"bad id", 400, subTok, "no spaces", false},
		{"bad id, replace", 400, subTok, "a/b", true},
		{"unknown submitter token", 401, "wrong", "vm2", false},
		{"not a submitter", 403, fileTok, "vm2", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(flow.EnvHourchdToken, tc.token)
			path := "/v1/workers/" + strings.NewReplacer(" ", "%20", "/", "%2F").Replace(tc.id) + "/token"
			out, args := "new", []string{"request"}
			if tc.replace {
				path += "?replace=true"
				out, args = "old", append(args, "--replace")
			}
			want := "hourchd: " + c.refusal(tc.status, "POST", path, tc.token) + "\n"
			stdout, stderr := c.run(1, append(args, "--out", c.path(out), tc.id)...)
			if stdout != "" || stderr != want {
				t.Errorf("stdout %q, stderr %q\nwant stderr %q", stdout, stderr, want)
			}
			c.wantFiles("old", "vm1")
			c.wantContent("old", "old content\n")
		})
	}
	for _, tc := range []struct {
		name   string
		status int
		token  string
		id     string
	}{
		{"remove, in tokens_file", 409, subTok, "builder01"},
		{"remove, unknown", 404, subTok, "vm2"},
		{"remove, bad id", 400, subTok, "a b"},
		{"remove, unknown submitter token", 401, "wrong", "vm1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(flow.EnvHourchdToken, tc.token)
			want := "hourchd: " + c.refusal(tc.status, "DELETE", "/v1/workers/"+strings.ReplaceAll(tc.id, " ", "%20"), tc.token) + "\n"
			stdout, stderr := c.run(1, "remove", tc.id)
			if stdout != "" || stderr != want {
				t.Errorf("stdout %q, stderr %q\nwant stderr %q", stdout, stderr, want)
			}
		})
	}
	c.wantWorker(vm1, true)
}

// An existing FILE without --replace, and a FILE that cannot be swapped with
// it, are refused before hourchd is asked for anything.
func TestWorkerTokenFileRefused(t *testing.T) {
	c := newCLI(t)
	c.write("f", "keep\n", 0o600)
	if err := os.Mkdir(c.path("dir"), 0o700); err != nil {
		t.Fatal(err)
	}
	for link, target := range map[string]string{"link": "f", "broken": "nowhere"} {
		if err := os.Symlink(target, c.path(link)); err != nil {
			t.Fatal(err)
		}
	}
	for _, args := range [][]string{
		{"f"}, {"dir"}, {"link"}, {"broken"}, {"none/f"},
		{"dir", "--replace"}, {"link", "--replace"}, {"broken", "--replace"}, {"none/f", "--replace"},
	} {
		all := append([]string{"request"}, args[1:]...)
		stdout, stderr := c.run(1, append(all, "--out", c.path(args[0]), "vm1")...)
		if stdout != "" {
			t.Errorf("%q: stdout %q", args, stdout)
		}
		contains(t, stderr, "hourchd: ", c.path(strings.Split(args[0], "/")[0]))
		c.wantFiles("broken", "dir", "f", "link")
		c.wantContent("f", "keep\n")
		if st, err := os.Lstat(c.path("link")); err != nil || st.Mode()&os.ModeSymlink == 0 {
			t.Errorf("%q: the link is gone (%v)", args, err)
		}
	}
	_, stderr := c.run(1, "request", "--out", c.path("f"), "vm1")
	contains(t, stderr, "--replace")
	if n := c.requests(); n != 0 {
		t.Errorf("hourchd got %d requests", n)
	}
}

func TestWorkerTokenUmask(t *testing.T) {
	c := newCLI(t)
	old := syscall.Umask(0o277)
	defer syscall.Umask(old)
	c.run(0, "request", "--out", c.path("f"), "vm1")
	c.token("f")
	c.run(0, "request", "--replace", "--out", c.path("f"), "vm1")
	c.wantWorker(c.token("f"), true)
}

// An interrupt during the request: no new file, an old one untouched, and the
// user is told that a token may have been made.
func TestWorkerTokenInterrupted(t *testing.T) {
	c := newCLI(t)
	c.write("old", "old content\n", 0o600)
	for _, args := range [][]string{{"--out", c.path("new")}, {"--replace", "--out", c.path("old")}} {
		ctx, cancel := context.WithCancel(t.Context())
		c.onRequest(func(_ http.Handler, _ http.ResponseWriter, r *http.Request) {
			cancel()
			<-r.Context().Done()
		})
		stdout, stderr := c.runCtx(ctx, 1, append(append([]string{"request"}, args...), "vm1")...)
		if stdout != "" {
			t.Errorf("%q: stdout %q", args, stdout)
		}
		contains(t, stderr, "hourchd: ", "--replace")
		c.wantFiles("old")
		c.wantContent("old", "old content\n")
	}
}

// An interrupt while flow looks for a submitter key (it may wait for a person
// to approve one) ends the command, and no file was made yet.
func TestWorkerTokenInterruptedKeyRequest(t *testing.T) {
	c := newCLI(t)
	t.Setenv(flow.EnvHourchdToken, "")
	ctx, cancel := context.WithCancel(t.Context())
	release := make(chan struct{})
	defer close(release)
	c.onRequest(func(_ http.Handler, w http.ResponseWriter, _ *http.Request) {
		cancel()
		<-release
		http.Error(w, "no", http.StatusNotFound)
	})
	start := time.Now()
	_, stderr := c.runCtx(ctx, 1, "request", "--out", c.path("f"), "vm1")
	if d := time.Since(start); d > 3*time.Second {
		t.Errorf("took %v", d)
	}
	contains(t, stderr, "interrupted")
	c.wantFiles()
}

// The token was made but cannot be saved: the message says so and what to do.
func TestWorkerTokenNotSaved(t *testing.T) {
	c := newCLI(t)
	c.run(0, "request", "--out", c.path("f"), "vm1")
	c.onRequest(func(next http.Handler, w http.ResponseWriter, r *http.Request) {
		if err := os.Mkdir(c.path("g"), 0o700); err != nil { // the rename over it fails
			t.Error(err)
		}
		next.ServeHTTP(w, r)
	})
	stdout, stderr := c.run(1, "request", "--replace", "--out", c.path("g"), "vm1")
	if stdout != "" {
		t.Errorf("stdout %q", stdout)
	}
	contains(t, stderr, "hourchd: ", "vm1", "--replace", c.path("g"))
	c.onRequest(nil)
	c.wantFiles("f", "g")
	c.wantWorker(c.token("f"), false) // it was made: the old one is dead
}

// Answers that are not hourchd's: a proxy's error page, and a 201 without a
// token.
func TestWorkerTokenOddAnswers(t *testing.T) {
	c := newCLI(t)
	for _, code := range []int{502, 201} {
		c.onRequest(func(_ http.Handler, w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			io.WriteString(w, "{}")
		})
		_, stderr := c.run(1, "request", "--out", c.path("f"), "vm1")
		contains(t, stderr, "hourchd: ", http.StatusText(code), "--replace")
		c.wantFiles()
		_, stderr = c.run(1, "remove", "vm1")
		contains(t, stderr, "hourchd: ", http.StatusText(code))
	}
}

func TestWorkerTokenNoURL(t *testing.T) {
	c := newCLI(t)
	t.Setenv(flow.EnvHourchdURL, "")
	_, stderr := c.run(1, "request", "--out", c.path("f"), "vm1")
	contains(t, stderr, "hourchd: ", flow.EnvHourchdURL)
	c.run(1, "remove", "vm1")
	c.wantFiles()
}

// hourchd was never reached: no token was made, and nothing suggests one was.
func TestWorkerTokenUnreachable(t *testing.T) {
	c := newCLI(t)
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	t.Setenv(flow.EnvHourchdURL, gone.URL)
	_, stderr := c.run(1, "request", "--out", c.path("f"), "vm1")
	contains(t, stderr, "hourchd: ", "refused")
	if strings.Contains(stderr, "may have made") {
		t.Errorf("stderr: %q", stderr)
	}
	c.wantFiles()
}

func TestWorkerTokenUsage(t *testing.T) {
	c := newCLI(t)
	out := c.path("f")
	for _, args := range [][]string{
		{},
		{"list"},
		{"request"},
		{"request", "vm1"},
		{"request", "--replace", "vm1"},
		{"request", "--out", out},
		{"request", "--out", out, ""},
		{"request", "--out", "", "vm1"},
		{"request", "--out", out, "vm1", "vm2"},
		{"request", "vm1", "--out", out},
		{"request", "--token", "x", "--out", out, "vm1"},
		{"remove"},
		{"remove", ""},
		{"remove", "vm1", "vm2"},
		{"remove", "--replace", "vm1"},
	} {
		stdout, stderr := c.run(2, args...)
		if stdout != "" {
			t.Errorf("%q: stdout %q", args, stdout)
		}
		contains(t, stderr, "hourchd: ", "worker-token request [--replace] --out FILE ID", "worker-token remove ID")
	}
	for _, args := range [][]string{{"--help"}, {"request", "-h"}, {"remove", "-h"}} {
		_, stderr := c.run(0, args...)
		contains(t, stderr, "worker-token request [--replace] --out FILE ID")
	}
	if n := c.requests(); n != 0 {
		t.Errorf("hourchd got %d requests", n)
	}
	c.wantFiles()
}
