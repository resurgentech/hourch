package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	api "github.com/resurgentech/hourch/api"
	flow "github.com/resurgentech/hourch/flow"
)

// TestHelloWorld runs the hello world against the in-process hourchd, which
// it also restarts while the second job runs.
func TestHelloWorld(t *testing.T) {
	c := newCluster(t)
	c.startWorker("tiny-1", "hello-host", []string{"tiny"}, nil)
	key := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(key, []byte(opsToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(flow.EnvHourchdURL, c.front.URL)
	t.Setenv(flow.EnvHourchdToken, "")
	t.Setenv(flow.EnvHourchdTokenFile, key)
	helloWorld(t, func() {
		c.stopHourchd()
		time.Sleep(1200 * time.Millisecond) // long enough for programs and the worker to meet 503s
		c.startHourchd()
	})
}

// TestHelloWorldLive runs it against a deployed hourchd that has a connected
// worker with the tag "tiny" (`just hello`). hourchd's URL and the key are
// found as for any workflow program. It never restarts hourchd.
func TestHelloWorldLive(t *testing.T) {
	if os.Getenv("HOURCH_HELLO_LIVE") == "" {
		t.Skip("HOURCH_HELLO_LIVE is not set")
	}
	helloWorld(t, nil)
}

// helloWorld says hello on a tiny worker, then follows a worker's token from
// request to removal: a throwaway worker (the real hourch-worker program, on
// this machine) joins with a requested token, its token is replaced while it
// runs a job, the job finishes on its first attempt, and the worker is removed.
func helloWorld(t *testing.T, restart func()) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	dir := t.TempDir()
	build := exec.CommandContext(ctx, "go", "build", "-o", dir+"/",
		"github.com/resurgentech/hourch/daemon/cmd/hourchd", "github.com/resurgentech/hourch/worker/cmd/hourch-worker")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	// The saved key is checked here. A refused one ends the test with the
	// notice that says where to approve a new one.
	cl, err := flow.NewClientFromEnv()
	if err != nil {
		t.Fatal(err)
	}

	// 1. Hello from a tiny worker: log, result and artifact.
	r := flow.NewRun("hello-world", nil)
	r.Job("hello", flow.Tags("tiny"), flow.Timeout(time.Minute), flow.Artifacts("hello.txt"),
		flow.Cmd("sh", "-c", "echo hello from a tiny worker; echo hello world > hello.txt"))
	hello := startHello(t, ctx, cl, r)
	hello.finish(t, "hello from a tiny worker\n", "hello world\n")

	// 2. A worker joins with a token requested from the command line.
	b := make([]byte, 4)
	rand.Read(b)
	id := "hello-" + hex.EncodeToString(b)
	tokenFile := filepath.Join(dir, "worker.token")
	hourchd := func(args ...string) (string, error) {
		// Not ctx: the clean-up must work after it has ended.
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		out, err := exec.CommandContext(cctx, filepath.Join(dir, "hourchd"), args...).CombinedOutput()
		return string(out), err
	}
	must := func(args ...string) string {
		t.Helper()
		out, err := hourchd(args...)
		if err != nil {
			t.Fatalf("hourchd %s: %v\n%s", strings.Join(args, " "), err, out)
		}
		return out
	}
	removed := false
	t.Cleanup(func() {
		if !removed {
			if out, err := hourchd("worker-token", "remove", id); err != nil {
				t.Logf("clean-up: remove worker %s: %v\n%s", id, err, out)
			}
		}
	})
	must("worker-token", "request", "--out", tokenFile, id)
	oldToken := readToken(t, tokenFile)
	gate := filepath.Join(dir, "go")
	wlog := startWorkerProgram(t, dir, cl.Server, id, tokenFile, gate)
	state := func() (listed, connected bool) {
		t.Helper()
		var ws []api.Worker
		if err := json.Unmarshal([]byte(must("workers", "--json")), &ws); err != nil {
			t.Fatal(err)
		}
		for _, w := range ws {
			if w.Id == id {
				return true, w.Connected
			}
		}
		return false, false
	}
	waitFor(t, "worker "+id+" connected", 20*time.Second, func() bool { _, up := state(); return up })

	// 3. Its token is replaced while it runs a job. It is not restarted.
	r = flow.NewRun("hello-world", nil)
	r.Job("hello-again", flow.Tags(id), flow.Timeout(2*time.Minute), flow.Artifacts("hello.txt"), flow.Env("GATE", gate),
		flow.Cmd("sh", "-c", `echo before; i=0; while [ ! -e "$GATE" ] && [ $i -lt 600 ]; do sleep 0.1; i=$((i+1)); done; echo after; echo hello again > hello.txt`))
	again := startHello(t, ctx, cl, r)
	waitFor(t, "the job's first line", 20*time.Second, func() bool { return again.log.String() == "before\n" })
	must("worker-token", "request", "--replace", "--out", tokenFile, id)
	newToken := readToken(t, tokenFile)
	if newToken == oldToken {
		t.Fatal("the token was not replaced")
	}
	waitFor(t, "the worker back with its job", 20*time.Second, func() bool { return strings.Count(wlog.String(), "job re-attached") == 1 })
	if code := connectStatus(t, ctx, cl.Server, oldToken); code != http.StatusUnauthorized {
		t.Fatalf("the old token gets %d, want 401", code)
	}
	if restart != nil {
		restart()
		waitFor(t, "the worker back after the restart", 20*time.Second, func() bool { return strings.Count(wlog.String(), "job re-attached") == 2 })
	}
	if err := os.WriteFile(gate, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	again.finish(t, "before\nafter\n", "hello again\n")

	// 4. Removed: not listed, token refused, and no token in the worker's log.
	must("worker-token", "remove", id)
	removed = true
	if listed, _ := state(); listed {
		t.Fatalf("worker %s is still listed", id)
	}
	if code := connectStatus(t, ctx, cl.Server, newToken); code != http.StatusUnauthorized {
		t.Fatalf("the removed worker's token gets %d, want 401", code)
	}
	if s := wlog.String(); strings.Contains(s, oldToken) || strings.Contains(s, newToken) {
		t.Fatal("the worker's log holds a token")
	}
}

// helloRun is a submitted run of one job whose log and end are followed, as a
// workflow program does.
type helloRun struct {
	ctx    context.Context
	cl     *api.Client
	job    string
	log    *syncBuf
	logErr chan error
	run    chan *api.Run
	runErr chan error
}

func startHello(t *testing.T, ctx context.Context, cl *api.Client, r *flow.Run) *helloRun {
	t.Helper()
	sub, err := r.Submit(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("run %s", sub.ID)
	resp, err := (&api.ClientWithResponses{ClientInterface: cl}).GetRunWithResponse(ctx, sub.ID)
	if err != nil || resp.JSON200 == nil || len(resp.JSON200.Jobs) != 1 {
		t.Fatalf("run %s: %v", sub.ID, err)
	}
	h := &helloRun{ctx: ctx, cl: cl, job: resp.JSON200.Jobs[0].Id, log: &syncBuf{},
		logErr: make(chan error, 1), run: make(chan *api.Run, 1), runErr: make(chan error, 1)}
	go func() {
		_, err := flow.StreamLog(ctx, cl, h.job, 1, h.log)
		h.logErr <- err
	}()
	go func() {
		run, err := flow.Wait(ctx, cl, sub.ID)
		h.runErr <- err
		h.run <- run
	}()
	return h
}

// finish waits for the run and checks its log, its attempt and hello.txt.
func (h *helloRun) finish(t *testing.T, wantLog, wantFile string) {
	t.Helper()
	if err := <-h.runErr; err != nil {
		t.Fatalf("wait: %v", err)
	}
	run := <-h.run
	if err := <-h.logErr; err != nil {
		t.Fatalf("log: %v", err)
	}
	j := run.Jobs[0]
	if run.Status != api.RunStatusSucceeded || j.Attempt != 1 {
		t.Fatalf("run %s: job %s attempt %d error %q\n%s", run.Status, j.Status, j.Attempt, j.Error, h.log)
	}
	if got := h.log.String(); got != wantLog {
		t.Fatalf("log %q, want %q", got, wantLog)
	}
	resp, err := h.cl.GetJobArtifact(h.ctx, h.job, "hello.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if b, err := io.ReadAll(resp.Body); err != nil || resp.StatusCode != 200 || string(b) != wantFile {
		t.Fatalf("hello.txt: %d %q %v, want %q", resp.StatusCode, b, err, wantFile)
	}
}

// startWorkerProgram runs hourch-worker until the test ends, and returns its
// log. Opening gate at the end lets a job that is still waiting go.
func startWorkerProgram(t *testing.T, dir, server, id, tokenFile, gate string) *syncBuf {
	t.Helper()
	cfg := filepath.Join(dir, "worker.yaml")
	body := fmt.Sprintf("hourchd_url: %q\nworker_id: %s\nhostname: %s\ntags: [%s]\ntoken_file: %q\nwork_dir: %q\nenv_allowlist: [PATH]\n",
		"ws"+strings.TrimPrefix(strings.TrimRight(server, "/"), "http")+"/v1/worker/connect", id, id, id, tokenFile, filepath.Join(dir, "work"))
	if err := os.WriteFile(cfg, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	log := &syncBuf{}
	cmd := exec.Command(filepath.Join(dir, "hourch-worker"), "--config", cfg)
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.WriteFile(gate, nil, 0o600)
		_ = cmd.Process.Signal(os.Interrupt)
		_ = cmd.Process.Signal(os.Interrupt) // the second one does not wait for a job
		done := make(chan struct{})
		go func() { _ = cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
		if t.Failed() {
			t.Logf("worker log:\n%s", log)
		}
	})
	return log
}

func readToken(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(bytes.TrimSpace(b))
}

// connectStatus is hourchd's answer to a worker's connect with token.
func connectStatus(t *testing.T, ctx context.Context, server, token string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(server, "/")+"/v1/worker/connect", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}
