package hourchworker

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	hourchdprotocol "github.com/resurgentech/hourch/protocol"
	"github.com/resurgentech/hourch/worker/internal/fakehourchd"
)

const newToken = "worker-token-replacement-987"

// newTokenHarness is a harness whose token file holds testToken and is looked
// at every few milliseconds after a 401.
func newTokenHarness(t *testing.T, opts ...harnessOpt) *harness {
	t.Helper()
	h := newHarness(t, opts...)
	h.w.tokens.look = 5 * time.Millisecond
	h.writeToken(testToken+"\n", 0o600)
	return h
}

// writeToken replaces the token file in one step.
func (h *harness) writeToken(content string, mode os.FileMode) {
	h.t.Helper()
	tmp := h.cfg.TokenFile + ".new"
	if err := os.WriteFile(tmp, []byte(content), 0o600); err != nil {
		h.t.Fatal(err)
	}
	if err := os.Chmod(tmp, mode); err != nil {
		h.t.Fatal(err)
	}
	if err := os.Rename(tmp, h.cfg.TokenFile); err != nil {
		h.t.Fatal(err)
	}
}

// replaceToken does what hourchd does: the old token is refused and the
// connection closed.
func (h *harness) replaceToken(token string) {
	h.srv.SetToken(token)
	h.srv.DropConn()
}

// waitRefused waits for n requests with token, on a path holding part, that
// were answered 401.
func (h *harness) waitRefused(part, token string, n int) {
	h.t.Helper()
	eventually(h.t, fmt.Sprintf("%d refused requests for %q", n, part), func() bool {
		got := 0
		for _, r := range h.srv.Refused() {
			if strings.Contains(r.Path, part) && r.Token == token {
				got++
			}
		}
		return got >= n
	})
}

func (h *harness) waitHello(n int) *hourchdprotocol.Hello {
	h.t.Helper()
	ms := h.waitFor(fmt.Sprintf("hello %d", n), func(ms []fakehourchd.Received) bool {
		return len(byType[*hourchdprotocol.Hello](ms)) >= n
	})
	return byType[*hourchdprotocol.Hello](ms)[n-1]
}

// farRetries makes the first reconnect quick and every later one far away, as
// with a long reconnect.max.
func farRetries(_ *Config, o *Options) {
	var n atomic.Int32
	o.Jitter = func() float64 {
		if n.Add(1) == 1 {
			return 0
		}
		return 1e6
	}
}

// onFirst calls f once, at the first request whose path holds part.
func (h *harness) onFirst(part string, f func()) {
	var once sync.Once
	h.srv.SetHook(func(r *http.Request) {
		if strings.Contains(r.URL.Path, part) {
			once.Do(f)
		}
	})
}

// logCapture is a log destination a test can read while the worker runs.
type logCapture struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logCapture) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logCapture) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func (l *logCapture) option(_ *Config, o *Options) {
	var w io.Writer = l
	if testing.Verbose() {
		w = io.MultiWriter(l, os.Stderr)
	}
	o.Logger = slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func TestIdleWorkerTakesNewToken(t *testing.T) {
	h := newTokenHarness(t, farRetries)
	h.start()
	h.replaceToken(newToken)
	h.waitRefused("/connect", testToken, 1)
	h.writeToken(newToken+"\n", 0o600)
	h.waitHello(2)
}

func TestBusyWorkerReattachesWithNewToken(t *testing.T) {
	trig := filepath.Join(t.TempDir(), "t")
	h := newTokenHarness(t, farRetries)
	h.start()
	h.assign(&hourchdprotocol.Assign{Job: hourchdprotocol.AssignedJob{ID: jobA,
		Argv: helperArgv(t, "echo:one", "waitfile:"+trig, "echo:two", "outputs:k=v")}})
	h.waitFor("one", func(ms []fakehourchd.Received) bool { return strings.Contains(logText(ms, jobA, ""), "one") })
	h.replaceToken(newToken)
	h.waitRefused("/connect", testToken, 1)
	h.writeToken(newToken+"\n", 0o600)
	if hl := h.waitHello(2); hl.RunningJobID != jobA {
		t.Fatalf("re-attach hello running_job_id %q", hl.RunningJobID)
	}
	os.WriteFile(trig, nil, 0o644)
	ms, res := h.waitResult(jobA)
	if res.ExitCode != 0 || res.Error != "" || !strings.HasSuffix(logText(ms, jobA, ""), "two\n") {
		t.Fatalf("result %+v\n%s", res, dump(ms))
	}
}

// The token is replaced at the moment a transfer starts, and the file is
// changed only after the transfer was refused.
func TestTransferSurvivesNewToken(t *testing.T) {
	for _, route := range []string{"/context", "/inputs/", "/artifacts/"} {
		t.Run(strings.Trim(route, "/"), func(t *testing.T) {
			h := newTokenHarness(t, func(_ *Config, o *Options) { o.TransferAttempts = 1 })
			h.srv.SetContext(jobA, tarball(t, map[string]string{"ctx.txt": "from context\n"}, true))
			h.srv.SetInput(jobA, "build", "in.txt", []byte("from input\n"))
			h.start()
			h.onFirst(route, func() { h.replaceToken(newToken) })
			h.assign(&hourchdprotocol.Assign{Job: hourchdprotocol.AssignedJob{ID: jobA,
				Argv:      helperArgv(t, "cat:ctx.txt", "cat:inputs/build/in.txt", "write:f.bin=body"),
				Inputs:    []hourchdprotocol.Input{{Job: "build", Path: "in.txt"}},
				Artifacts: []string{"f.bin"}}})
			h.waitRefused(route, testToken, 1)
			h.writeToken(newToken+"\n", 0o600)
			ms, res := h.waitResult(jobA)
			if res.ExitCode != 0 || res.Error != "" {
				t.Fatalf("result %+v", res)
			}
			if got := logText(ms, jobA, "stdout"); got != "from context\nfrom input\n" {
				t.Fatalf("stdout %q", got)
			}
			if b, ok := h.srv.Artifact(jobA, "f.bin"); !ok || string(b) != "body" {
				t.Fatalf("artifact %q %v", b, ok)
			}
		})
	}
}

// The connection takes the new token while a transfer sent with the old one
// is still unanswered: the file does not change again, so the transfer must
// compare with the token it used.
func TestTransferRefusedAfterConnectionTookNewToken(t *testing.T) {
	h := newTokenHarness(t)
	h.start()
	h.onFirst("/artifacts/", func() {
		h.writeToken(newToken+"\n", 0o600)
		h.replaceToken(newToken)
		h.srv.Wait(waitTimeout, func(ms []fakehourchd.Received) bool { return len(byType[*hourchdprotocol.Hello](ms)) >= 2 })
	})
	h.assign(&hourchdprotocol.Assign{Job: hourchdprotocol.AssignedJob{ID: jobA,
		Argv: helperArgv(t, "write:f.bin=body"), Artifacts: []string{"f.bin"}}})
	if _, res := h.waitResult(jobA); res.ExitCode != 0 || res.Error != "" {
		t.Fatalf("result %+v", res)
	}
	h.waitRefused("/artifacts/", testToken, 1)
}

func TestRefusedTransferKeepsItsAttempts(t *testing.T) {
	h := newTokenHarness(t, func(_ *Config, o *Options) { o.TransferAttempts = 2 })
	var puts atomic.Int32
	h.srv.SetArtifactStatus(func(_, _ string) int {
		// 503 to the first of the two attempts; then the token is replaced.
		if puts.Add(1) == 1 {
			h.replaceToken(newToken)
			return http.StatusServiceUnavailable
		}
		return 0
	})
	h.start()
	h.assign(&hourchdprotocol.Assign{Job: hourchdprotocol.AssignedJob{ID: jobA,
		Argv: helperArgv(t, "write:f.bin=body"), Artifacts: []string{"f.bin"}}})
	h.waitRefused("/artifacts/", testToken, 1)
	h.writeToken(newToken+"\n", 0o600)
	if _, res := h.waitResult(jobA); res.ExitCode != 0 || res.Error != "" {
		t.Fatalf("result %+v", res)
	}
}

// A server that refuses a large upload without reading it resets the
// connection; the worker must still see the 401.
func TestLargeArtifactSurvivesNewToken(t *testing.T) {
	const size = 8 << 20
	h := newTokenHarness(t)
	h.start()
	h.onFirst("/artifacts/", func() { h.replaceToken(newToken) })
	h.assign(&hourchdprotocol.Assign{Job: hourchdprotocol.AssignedJob{ID: jobA,
		Argv: helperArgv(t, fmt.Sprintf("bigfile:f.bin=%d", size)), Artifacts: []string{"f.bin"}}})
	h.waitRefused("/artifacts/", testToken, 1)
	time.Sleep(300 * time.Millisecond) // longer than all retries after a network error
	h.writeToken(newToken+"\n", 0o600)
	if _, res := h.waitResult(jobA); res.ExitCode != 0 || res.Error != "" {
		t.Fatalf("result %+v", res)
	}
	if b, _ := h.srv.Artifact(jobA, "f.bin"); len(b) != size {
		t.Fatalf("stored %d bytes, want %d", len(b), size)
	}
	for _, r := range h.srv.Refused() {
		if r.Body != 0 {
			t.Errorf("%s: the body was sent before the answer", r.Path)
		}
	}
}

func TestEmptyArtifactUpload(t *testing.T) {
	h := newHarness(t)
	h.start()
	h.assign(&hourchdprotocol.Assign{Job: hourchdprotocol.AssignedJob{ID: jobA,
		Argv: helperArgv(t, "write:empty="), Artifacts: []string{"empty"}}})
	if _, res := h.waitResult(jobA); res.ExitCode != 0 || res.Error != "" {
		t.Fatalf("result %+v", res)
	}
	if b, ok := h.srv.Artifact(jobA, "empty"); !ok || len(b) != 0 {
		t.Fatalf("artifact %q %v", b, ok)
	}
}

// With no new token a refused transfer fails the job, but only after the
// lease.
func TestRefusedTransferFailsAfterLease(t *testing.T) {
	h := newTokenHarness(t)
	h.srv.SetWelcome(func(*hourchdprotocol.Hello) *hourchdprotocol.Welcome {
		return &hourchdprotocol.Welcome{HeartbeatSeconds: 1, LeaseSeconds: 1}
	})
	h.start()
	h.srv.SetToken(newToken) // the connection stays up to carry the result
	h.assign(&hourchdprotocol.Assign{Job: hourchdprotocol.AssignedJob{ID: jobA, Argv: helperArgv(t, "echo:x")}})
	h.waitRefused("/context", testToken, 1)
	start := time.Now()
	_, res := h.waitResult(jobA)
	if res.ExitCode != -1 || !strings.HasPrefix(res.Error, "context: ") || !strings.Contains(res.Error, "401") {
		t.Fatalf("result %+v", res)
	}
	if d := time.Since(start); d < 900*time.Millisecond {
		t.Fatalf("failed after %v, want the lease of 1s", d)
	}
}

func TestCancelEndsWaitForNewToken(t *testing.T) {
	h := newTokenHarness(t)
	h.start()
	h.srv.SetToken(newToken)
	h.assign(&hourchdprotocol.Assign{Job: hourchdprotocol.AssignedJob{ID: jobA, Argv: helperArgv(t, "echo:x")}})
	h.waitRefused("/context", testToken, 1)
	start := time.Now()
	h.srv.Send(&hourchdprotocol.Cancel{JobID: jobA, Reason: "timeout"})
	if _, res := h.waitResult(jobA); res.Error != "cancelled: timeout" {
		t.Fatalf("result %+v", res)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("cancel took %v", d)
	}
}

func TestShutdownEndsWaitForNewToken(t *testing.T) {
	h := newTokenHarness(t)
	h.start()
	h.srv.SetToken(newToken)
	h.assign(&hourchdprotocol.Assign{Job: hourchdprotocol.AssignedJob{ID: jobA, Argv: helperArgv(t, "echo:x")}})
	h.waitRefused("/context", testToken, 1)
	time.Sleep(20 * time.Millisecond)
	if h.w.Busy() != jobA {
		t.Fatal("the job did not wait for a new token")
	}
	start := time.Now()
	h.stop()
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("shutdown took %v", d)
	}
}

func TestBadTokenFileKeepsOldToken(t *testing.T) {
	var logs logCapture
	h := newTokenHarness(t, logs.option)
	h.start()
	os.Remove(h.cfg.TokenFile)
	h.replaceToken(newToken)
	for _, bad := range []struct {
		name, content string
		mode          os.FileMode
		want          string
	}{
		{"missing", "", 0, "no such file"},
		{"empty", " \n", 0o600, "empty token"},
		{"readable by others", newToken + "\n", 0o644, "mode 0644, want 0600"},
		{"two lines", "junk-line\n" + newToken + "\n", 0o600, "control character"},
		{"too long", strings.Repeat("junk-line", 10000), 0o600, "too long"},
	} {
		if bad.mode != 0 {
			h.writeToken(bad.content, bad.mode)
		}
		eventually(t, bad.name+": "+bad.want, func() bool { return strings.Contains(logs.String(), bad.want) })
		h.waitRefused("/connect", testToken, len(h.srv.Refused())+3)
		if n := strings.Count(logs.String(), bad.want); n != 1 {
			t.Errorf("%s: logged %d times", bad.name, n)
		}
	}
	for _, r := range h.srv.Refused() {
		if r.Token != testToken {
			t.Errorf("a token from a bad file was used: %q", r.Token)
		}
	}
	h.writeToken(newToken+"\n", 0o600)
	h.waitHello(2)
	for _, s := range []string{testToken, newToken, "junk-line"} {
		if strings.Contains(logs.String(), s) {
			t.Errorf("the log shows %q", s)
		}
	}
}

// A file read while it is being written gives part of a token: it is refused
// and the file is read again, by the connection and by a transfer.
func TestHalfWrittenTokenHeals(t *testing.T) {
	h := newTokenHarness(t, func(_ *Config, o *Options) { o.TransferAttempts = 1 })
	h.start()
	h.onFirst("/artifacts/", func() { h.replaceToken(newToken) })
	h.assign(&hourchdprotocol.Assign{Job: hourchdprotocol.AssignedJob{ID: jobA,
		Argv: helperArgv(t, "write:f.bin=body"), Artifacts: []string{"f.bin"}}})
	h.waitRefused("/artifacts/", testToken, 1)
	h.writeToken(newToken[:15], 0o600)
	h.waitRefused("/connect", newToken[:15], 1)
	h.waitRefused("/artifacts/", newToken[:15], 1)
	h.writeToken(newToken+"\n", 0o600)
	if _, res := h.waitResult(jobA); res.ExitCode != 0 || res.Error != "" {
		t.Fatalf("result %+v", res)
	}
}

func TestTokenFileChangesBack(t *testing.T) {
	h := newTokenHarness(t)
	h.start()
	h.replaceToken("neither")
	h.writeToken(newToken, 0o600)
	h.waitRefused("/connect", newToken, 1)
	h.srv.SetToken(testToken)
	h.writeToken(testToken, 0o600)
	h.waitHello(2)
}

// Only a 401 makes the worker read the file.
func TestUnavailableHourchdDoesNotChangeToken(t *testing.T) {
	h := newTokenHarness(t)
	h.start()
	h.writeToken(newToken, 0o600)
	h.srv.SetReject(true)
	h.srv.DropConn()
	time.Sleep(60 * time.Millisecond) // several tries answered 503
	h.srv.SetReject(false)
	h.waitHello(2)
	if r := h.srv.Refused(); len(r) != 0 {
		t.Fatalf("refused: %+v", r)
	}
}

// No token shows up in the worker's log or in anything it sends, and the job
// does not inherit one, also not the one the worker started with.
func TestTokenIsNeverShown(t *testing.T) {
	var logs logCapture
	h := newTokenHarness(t, logs.option, func(c *Config, o *Options) {
		c.EnvAllowlist = append(c.EnvAllowlist, "SNEAKY", "MARK")
		o.Environ = func() []string {
			return []string{"PATH=" + os.Getenv("PATH"), "SNEAKY=" + testToken, "MARK=seen"}
		}
	})
	h.srv.SetWelcome(func(*hourchdprotocol.Hello) *hourchdprotocol.Welcome {
		return &hourchdprotocol.Welcome{HeartbeatSeconds: 1, LeaseSeconds: 1}
	})
	h.start()
	// A transfer that fails for want of a token, then one that gets it.
	h.srv.SetToken(newToken)
	h.assign(&hourchdprotocol.Assign{Job: hourchdprotocol.AssignedJob{ID: jobA, Argv: helperArgv(t, "env")}})
	h.waitResult(jobA)
	eventually(t, "idle", func() bool { return h.w.Busy() == "" })
	h.writeToken("junk-line\n"+newToken, 0o600)
	h.srv.DropConn()
	eventually(t, "bad file logged", func() bool { return strings.Contains(logs.String(), "control character") })
	h.writeToken(newToken, 0o600)
	h.waitHello(2)
	h.assign(&hourchdprotocol.Assign{Job: hourchdprotocol.AssignedJob{ID: jobB,
		Argv: helperArgv(t, "env", "write:f=x"), Artifacts: []string{"f"}}})
	ms, res := h.waitResult(jobB)
	if res.ExitCode != 0 || res.Error != "" {
		t.Fatalf("result %+v", res)
	}
	if out := logText(ms, jobB, "stdout"); !strings.Contains(out, "MARK=seen") || strings.Contains(out, "SNEAKY") {
		t.Errorf("job env:\n%s", out)
	}
	var sent strings.Builder
	for _, r := range ms {
		b, err := hourchdprotocol.Encode(r.Msg)
		if err != nil {
			t.Fatal(err)
		}
		sent.Write(b)
	}
	for _, s := range []string{testToken, newToken, "junk-line"} {
		if strings.Contains(logs.String(), s) {
			t.Errorf("the log shows %q", s)
		}
		if strings.Contains(sent.String(), s) {
			t.Errorf("a message shows %q", s)
		}
	}
}
