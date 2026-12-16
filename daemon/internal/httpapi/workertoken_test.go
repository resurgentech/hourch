package httpapi_test

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/resurgentech/keyclient/keyclienttest"

	api "github.com/resurgentech/hourch/api"
	proto "github.com/resurgentech/hourch/protocol"

	"github.com/resurgentech/hourch/daemon/internal/app"
	"github.com/resurgentech/hourch/daemon/internal/dispatch"
	"github.com/resurgentech/hourch/daemon/internal/httpapi"
	"github.com/resurgentech/hourch/daemon/internal/store"
)

// addWorker stores a token for worker id, as if hourchd had made it, and
// returns it. No test here puts a token or a hash in a failure message.
func (e *env) addWorker(id string) string {
	e.t.Helper()
	tok, hash := dispatch.NewWorkerToken()
	e.addWorkerHash(id, hash)
	return tok
}

func (e *env) addWorkerHash(id, hash string) {
	e.t.Helper()
	if err := e.a.Store.InsertWorkerToken(store.WorkerToken{WorkerID: id, TokenHash: hash, CreatedAt: t0, CreatedBy: "jared"}); err != nil {
		e.t.Fatal(err)
	}
}

// addedWorkers are the worker ids with a token in the database.
func (e *env) addedWorkers() string {
	e.t.Helper()
	list, err := e.a.Store.WorkerTokens()
	if err != nil {
		e.t.Fatal(err)
	}
	var ids []string
	for _, w := range list {
		ids = append(ids, w.WorkerID)
	}
	return strings.Join(ids, " ")
}

// rebuild restarts hourchd over the same state directory.
func (e *env) rebuild() {
	e.t.Helper()
	e.close()
	e.start()
}

// setWorkers rewrites tokens_file: the submitter jared and these workers.
func (e *env) setWorkers(workers map[string]string) {
	e.t.Helper()
	s := "submitters:\n  jared: " + subTok + "\nworkers:\n"
	for id, tok := range workers {
		s += "  " + id + ": " + tok + "\n"
	}
	if err := os.WriteFile(e.cfg.TokensFile, []byte(s), 0o600); err != nil {
		e.t.Fatal(err)
	}
}

// capture sends the log of every later start to the returned buffer.
func (e *env) capture() *syncBuf {
	buf := &syncBuf{}
	e.log = slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return buf
}

// takeJob connects worker id with tok, has it take a job, fetch the job's
// context and finish it, then disconnects. The worker connects first: after a
// prune no other worker is known that could satisfy the job.
func (e *env) takeJob(id, tok string) {
	e.t.Helper()
	var up api.ContextUpload
	_, b := e.do("POST", "/v1/contexts", subTok, strings.NewReader("context of "+id), nil)
	if err := json.Unmarshal(b, &up); err != nil {
		e.t.Fatal(err)
	}
	w, _ := e.worker(tok, proto.Hello{WorkerID: id})
	run := submit(e.t, e, api.RunSubmission{Workflow: "wf", ContextRef: &up.ContextRef, Jobs: []api.JobSpec{{Name: "j", Argv: []string{"x"}}}})
	a := w.assign()
	if a.Job.ID != run.Jobs[0].Id {
		e.t.Fatalf("assigned %s, want %s", a.Job.ID, run.Jobs[0].Id)
	}
	e.wantStatus(200, tok, "GET", "/v1/worker/jobs/"+a.Job.ID+"/context")
	w.send(&proto.Accept{JobID: a.Job.ID})
	w.send(&proto.Result{JobID: a.Job.ID, ExitCode: 0})
	waitFor(e.t, "run to succeed", func() bool {
		r, _ := e.a.Store.GetRun(run.Id)
		return r.Status == store.RunSucceeded
	})
	w.ws.CloseNow()
	waitFor(e.t, "worker to disconnect", func() bool {
		sw, err := e.a.Store.GetWorker(id)
		return err == nil && !sw.Connected
	})
}

// A worker whose token is in the database connects and takes a job, also
// after a restart and after a prune that deletes its workers row.
func TestAddedWorkerConnects(t *testing.T) {
	e := newEnv(t, nil)
	tok := e.addWorker("vm1")
	e.takeJob("vm1", tok)
	e.rebuild()
	e.takeJob("vm1", tok)
	e.clk.Advance(e.cfg.Retention.Rows.D() + time.Hour)
	if err := e.a.Maint.Prune(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := e.a.Store.GetWorker("vm1"); err != store.ErrNotFound {
		t.Fatalf("the prune kept the workers row: %v", err)
	}
	e.takeJob("vm1", tok)
}

// An added worker's token is a worker token: 403 outside /v1/worker/. An
// unknown one is the usual 401 everywhere, and it names only its own worker.
func TestAddedWorkerRoutes(t *testing.T) {
	e := newEnv(t, nil)
	tok := e.addWorker("vm1")
	unknown, _ := dispatch.NewWorkerToken()
	other := [][2]string{{"GET", "/v1/runs"}, {"POST", "/v1/runs"}, {"GET", "/v1/workers"}, {"GET", "/v1/stats"},
		{"GET", "/v1/events"}, {"POST", "/v1/counters/c/next"}, {"PUT", "/v1/builds/t/f/1"}}
	for _, rt := range other {
		e.wantStatus(403, tok, rt[0], rt[1])
		e.wantStatus(401, unknown, rt[0], rt[1])
	}
	for _, rt := range [][2]string{{"GET", "/v1/worker/jobs/x/context"}, {"GET", "/v1/worker/jobs/x/inputs/y/z"}, {"PUT", "/v1/worker/jobs/x/artifacts/p"}} {
		if c := e.status(tok, rt[0], rt[1]); c == 401 || c == 403 {
			t.Fatalf("added worker on %s %s = %d", rt[0], rt[1], c)
		}
		e.wantStatus(401, unknown, rt[0], rt[1])
	}
	_, b1 := e.do("GET", "/v1/runs", "wrong", nil, nil)
	_, b2 := e.do("GET", "/v1/runs", unknown, nil, nil)
	if string(b1) != string(b2) {
		t.Fatal("the 401 of an unknown hwt_ token differs from the usual one")
	}
	if _, _, err := e.dial(unknown); err == nil {
		t.Fatal("an unknown hwt_ token opened the worker websocket")
	}
	ws, _, err := e.dial(tok)
	if err != nil {
		t.Fatal(err)
	}
	w := &worker{t: t, ws: ws, msgs: make(chan proto.Message, 10), done: make(chan struct{})}
	go func() {
		defer close(w.done)
		for {
			if _, _, err := ws.Read(t.Context()); err != nil {
				return
			}
		}
	}()
	w.send(&proto.Hello{WorkerID: "w2", Hostname: "h", Version: "t"})
	w.closed()
}

// No hwt_ token reaches the key list, known or not: the list is not asked
// (no pull) and an entry holding such a token is never honoured.
func TestWorkerTokenNeverReachesKeyList(t *testing.T) {
	list := keyclienttest.NewList(t)
	listed, _ := dispatch.NewWorkerToken()
	list.Add(keyName, "submitter", listed)
	e := keyEnv(t, list, nil)
	e.waitPulled()
	if n := e.a.KeyList.Status().Entries; n != 1 {
		t.Fatalf("entries = %d, want 1", n)
	}
	known := e.addWorker("vm1")
	unknown, _ := dispatch.NewWorkerToken()
	before := list.Pulls()
	for _, rt := range [][2]string{{"GET", "/v1/runs"}, {"POST", "/v1/counters/c/next"}} {
		e.wantStatus(401, unknown, rt[0], rt[1])
		e.wantStatus(401, "hwt_", rt[0], rt[1])
		e.wantStatus(401, listed, rt[0], rt[1])
		e.wantStatus(403, known, rt[0], rt[1])
	}
	e.wantStatus(401, unknown, "GET", "/v1/worker/jobs/x/context")
	if got := list.Pulls(); got != before {
		t.Fatalf("%d pulls started by hwt_ tokens", got-before)
	}
	// Control: an unknown key on a submitter route does pull.
	e.wantStatus(401, "unknown-key", "GET", "/v1/runs")
	if got := list.Pulls(); got != before+1 {
		t.Fatalf("control: pulls grew by %d, want 1", got-before)
	}
}

// At start the file wins: an entry with the id of a worker in the file, or
// with the token of anything in the file, is deleted with one warning, and
// hourchd starts. Other entries stay.
func TestStartDeletesClashingWorkerTokens(t *testing.T) {
	copied, copiedHash := dispatch.NewWorkerToken()
	fresh, _ := dispatch.NewWorkerToken()
	cases := []struct {
		name  string
		id    string
		hash  string            // of the entry; "" for a token of its own
		add   map[string]string // workers added to the file
		clash bool
	}{
		{"same worker id", "vm1", "", map[string]string{"vm1": fresh}, true},
		{"token of another worker in the file", "vm1", copiedHash, map[string]string{"vm2": copied}, true},
		{"token of a submitter in the file", "vm1", dispatch.HashToken(subTok), nil, true},
		{"same worker id and same token", "vm1", copiedHash, map[string]string{"vm1": copied}, true},
		{"only the name of a submitter", "jared", "", nil, false},
		{"nothing in common", "vm1", "", map[string]string{"vm2": fresh}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t, nil)
			keep := e.addWorker("keeper")
			tok := ""
			if c.hash == "" {
				tok = e.addWorker(c.id)
			} else {
				e.addWorkerHash(c.id, c.hash)
			}
			e.close()
			workers := map[string]string{"w1": w1Tok}
			for id, tok := range c.add {
				workers[id] = tok
			}
			e.setWorkers(workers)
			// check-config neither fails on the clash nor resolves it.
			if err := app.Check(e.cfg); err != nil {
				t.Fatalf("Check: %v", err)
			}
			st, err := store.Open(filepath.Join(e.cfg.StateDir, "state.db"))
			if err != nil {
				t.Fatal(err)
			}
			if list, err := st.WorkerTokens(); err != nil || len(list) != 2 {
				t.Fatalf("%d entries after Check, want 2 (%v)", len(list), err)
			}
			st.Close()

			buf := e.capture()
			e.start()
			var warns []string
			for _, l := range strings.Split(buf.String(), "\n") {
				if strings.Contains(l, "level=WARN") {
					warns = append(warns, l)
				}
			}
			want := "keeper"
			if c.clash {
				if len(warns) != 1 || !strings.Contains(warns[0], "worker="+c.id) {
					t.Fatalf("%d warnings, want one naming %s", len(warns), c.id)
				}
			} else {
				want = strings.Join(slices.Sorted(slices.Values([]string{"keeper", c.id})), " ")
				if len(warns) != 0 {
					t.Fatalf("%d warnings, want none", len(warns))
				}
			}
			if got := e.addedWorkers(); got != want {
				t.Fatalf("entries after the start: %q, want %q", got, want)
			}
			e.takeJob("keeper", keep)
			if tok == "" {
				return
			}
			if c.clash {
				e.wantStatus(401, tok, "GET", "/v1/worker/jobs/x/context")
			} else {
				e.takeJob(c.id, tok)
			}
		})
	}
}

// Taking a worker out of the file and restarting revokes its token, and a
// token the database held for it before does not come back.
func TestWorkerTakenOutOfFileIsRefused(t *testing.T) {
	e := newEnv(t, nil)
	old := e.addWorker("vm1")
	inFile, _ := dispatch.NewWorkerToken() // a token hourchd made may be copied into the file
	e.setWorkers(map[string]string{"w1": w1Tok, "vm1": inFile})
	e.rebuild()
	e.takeJob("vm1", inFile)
	e.takeJob("w1", w1Tok)
	e.setWorkers(nil)
	e.rebuild()
	for name, tok := range map[string]string{"w1": w1Tok, "vm1": inFile, "vm1's old": old} {
		if c := e.status(tok, "GET", "/v1/worker/jobs/x/context"); c != 401 {
			t.Fatalf("%s token = %d, want 401", name, c)
		}
		if _, _, err := e.dial(tok); err == nil {
			t.Fatalf("%s token opened the worker websocket", name)
		}
	}
}

// The log holds no worker token and no hash of one: not on use, not on a
// refusal, not when a clash is resolved, not when the lookup fails.
func TestWorkerTokensNeverLogged(t *testing.T) {
	e := newEnv(t, nil)
	e.close()
	buf := e.capture()
	e.start()
	good, clash := e.addWorker("vm1"), e.addWorker("vm2")
	unknown, _ := dispatch.NewWorkerToken()
	inFile, _ := dispatch.NewWorkerToken()
	e.takeJob("vm1", good)
	e.wantStatus(403, good, "GET", "/v1/runs")
	e.wantStatus(401, unknown, "GET", "/v1/worker/connect")
	e.setWorkers(map[string]string{"vm2": inFile})
	e.rebuild()
	e.takeJob("vm2", inFile)
	e.takeJob("vm1", good)
	e.wantStatus(401, clash, "GET", "/v1/worker/connect")
	if _, err := e.a.Store.DB().Exec(`DROP TABLE worker_tokens`); err != nil {
		t.Fatal(err)
	}
	r, body := e.do("GET", "/v1/worker/connect", good, nil, nil)
	if r.StatusCode != http.StatusInternalServerError {
		t.Fatalf("a failed lookup = %d, want 500", r.StatusCode)
	}
	out := buf.String()
	if !strings.Contains(out, "level=WARN") || !strings.Contains(out, "worker token lookup") {
		t.Fatal("the log misses the clash or the failed lookup")
	}
	out += string(body)
	for name, tok := range map[string]string{"added": good, "clashing": clash, "unknown": unknown, "file": inFile, "submitter": subTok} {
		hash := dispatch.HashToken(tok)
		for _, frag := range []string{tok, tok[4:16], hash, hash[:12], strings.ToUpper(hash[:12])} {
			if strings.Contains(out, frag) {
				t.Errorf("the log holds the %s token or its hash, or a part of one", name)
			}
		}
	}
}

func TestTokensClashesWorker(t *testing.T) {
	tk, err := httpapi.NewTokens(httpapi.TokensFile{
		Submitters: map[string]string{"alice": "s-token"}, Workers: map[string]string{"w1": "w-token"},
	})
	if err != nil {
		t.Fatal(err)
	}
	free := dispatch.HashToken("other")
	for _, c := range []struct {
		id, hash string
		want     bool
	}{
		{"w1", free, true}, {"x", dispatch.HashToken("w-token"), true}, {"x", dispatch.HashToken("s-token"), true},
		{"alice", free, false}, {"x", free, false},
	} {
		if got := tk.ClashesWorker(c.id, c.hash); got != c.want {
			t.Errorf("ClashesWorker(%q) = %v, want %v", c.id, got, c.want)
		}
	}
	for id, want := range map[string]bool{"w1": true, "alice": false, "x": false} {
		if got := tk.HasWorker(id); got != want {
			t.Errorf("HasWorker(%q) = %v, want %v", id, got, want)
		}
	}
}
