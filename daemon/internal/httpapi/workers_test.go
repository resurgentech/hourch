package httpapi_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/resurgentech/keyclient/keyclienttest"

	api "github.com/resurgentech/hourch/api"
	proto "github.com/resurgentech/hourch/protocol"

	"github.com/resurgentech/hourch/daemon/internal/config"
	"github.com/resurgentech/hourch/daemon/internal/dispatch"
	"github.com/resurgentech/hourch/daemon/internal/httpapi"
	"github.com/resurgentech/hourch/daemon/internal/store"
)

// requestToken asks for a token for worker id (query is "" or
// "?replace=true") and returns it.
func (e *env) requestToken(id, query string) string {
	e.t.Helper()
	resp, b := e.do("POST", "/v1/workers/"+id+"/token"+query, subTok, nil, nil)
	return e.newToken(id, resp.StatusCode, resp.Header, b)
}

// newToken checks a 201 of the token route and returns the token. It never
// prints the body.
func (e *env) newToken(id string, status int, h http.Header, body []byte) string {
	e.t.Helper()
	if status != http.StatusCreated {
		e.t.Fatalf("token request for %s = %d, want 201", id, status)
	}
	if cc := h.Get("Cache-Control"); cc != "no-store" {
		e.t.Fatalf("Cache-Control = %q, want no-store", cc)
	}
	var fields map[string]string
	if err := json.Unmarshal(body, &fields); err != nil || len(fields) != 2 || fields["worker_id"] != id || !strings.HasPrefix(fields["token"], "hwt_") {
		e.t.Fatal("the 201 body is not the worker id and an hwt_ token")
	}
	return fields["token"]
}

// refused checks one refusal: the status, the code, and that the message names
// the worker.
func (e *env) refused(method, path, id string, status int, code api.ErrorCode) {
	e.t.Helper()
	resp, b := e.do(method, path, subTok, nil, nil)
	if resp.StatusCode != status {
		e.t.Fatalf("%s %s = %d, want %d", method, path, resp.StatusCode, status)
	}
	if c := errCode(e.t, b); c != code {
		e.t.Fatalf("%s %s: code %s, want %s", method, path, c, code)
	}
	if !strings.Contains(errMsg(e.t, b), id) {
		e.t.Fatalf("%s %s: the message does not name the worker: %s", method, path, errMsg(e.t, b))
	}
}

// workerRows are the events rows about adding and removing workers, as
// "worker kind detail".
func (e *env) workerRows() []string {
	e.t.Helper()
	rows, err := e.a.Store.DB().Query(`SELECT worker, kind, detail FROM events WHERE kind LIKE 'worker_%' ORDER BY id`)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var w, k, d string
		if err := rows.Scan(&w, &k, &d); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, w+" "+k+" "+d)
	}
	return out
}

func (e *env) wantRows(want ...string) {
	e.t.Helper()
	if got := strings.Join(e.workerRows(), "\n"); got != strings.Join(want, "\n") {
		e.t.Fatalf("events rows:\n%s\nwant:\n%s", got, strings.Join(want, "\n"))
	}
}

// Every call against a worker without a token, with one from hourchd, named in
// tokens_file, and listed without a token. A refusal changes nothing.
func TestWorkerTokenTable(t *testing.T) {
	const tokenPath, worker = "/v1/workers/vm1/token", "/v1/workers/vm1"
	seen := func(e *env) {
		if err := e.a.Store.UpsertWorker(store.Worker{ID: "vm1", Hostname: "vm1.lab", LastSeen: t0}); err != nil {
			e.t.Fatal(err)
		}
	}
	valid := func(e *env, tok string, want int) {
		e.t.Helper()
		// 404: the token was accepted and the job does not exist.
		e.wantStatus(want, tok, "GET", "/v1/worker/jobs/x/context")
	}

	t.Run("no token", func(t *testing.T) {
		e := newEnv(t, nil)
		e.refused("POST", tokenPath+"?replace=true", "vm1", 404, api.ErrorCodeNotFound)
		e.refused("DELETE", worker, "vm1", 404, api.ErrorCodeNotFound)
		e.wantRows()
		tok := e.requestToken("vm1", "")
		valid(e, tok, 404)
		e.wantRows(`vm1 worker_token_requested {"by":"jared"}`)
	})
	t.Run("token from hourchd", func(t *testing.T) {
		e := newEnv(t, nil)
		first := e.requestToken("vm1", "?replace=false")
		e.refused("POST", tokenPath, "vm1", 409, api.ErrorCodeWorkerExists)
		valid(e, first, 404)
		second := e.requestToken("vm1", "?replace=true")
		if second == first {
			t.Fatal("the replacement is the old token")
		}
		valid(e, first, 401)
		valid(e, second, 404)
		resp, b := e.do("DELETE", worker, subTok, nil, nil)
		if resp.StatusCode != 204 || len(b) != 0 {
			t.Fatalf("DELETE = %d with %d bytes, want an empty 204", resp.StatusCode, len(b))
		}
		valid(e, second, 401)
		if got := e.addedWorkers(); got != "" {
			t.Fatalf("tokens left: %q", got)
		}
		e.wantRows(`vm1 worker_token_requested {"by":"jared"}`, `vm1 worker_token_replaced {"by":"jared"}`, `vm1 worker_removed {"by":"jared"}`)
		e.refused("DELETE", worker, "vm1", 404, api.ErrorCodeNotFound)
		e.requestToken("vm1", "")
	})
	t.Run("in tokens_file", func(t *testing.T) {
		e := newEnv(t, nil)
		w, _ := e.worker(w1Tok, proto.Hello{WorkerID: "w1"})
		e.refused("POST", "/v1/workers/w1/token", "w1", 409, api.ErrorCodeWorkerInFile)
		e.refused("POST", "/v1/workers/w1/token?replace=true", "w1", 409, api.ErrorCodeWorkerInFile)
		e.refused("DELETE", "/v1/workers/w1", "w1", 409, api.ErrorCodeWorkerInFile)
		// Also when the worker never connected.
		e.refused("DELETE", "/v1/workers/w2", "w2", 409, api.ErrorCodeWorkerInFile)
		e.wantRows()
		if sw, err := e.a.Store.GetWorker("w1"); err != nil || !sw.Connected {
			t.Fatalf("w1 after the refusals: %+v %v", sw, err)
		}
		submit(t, e, api.RunSubmission{Workflow: "wf", Jobs: []api.JobSpec{{Name: "j", Argv: []string{"x"}}}})
		w.assign()
		// A submitter's name in the file is not a worker.
		e.requestToken("jared", "")
	})
	t.Run("listed without a token", func(t *testing.T) {
		e := newEnv(t, nil)
		seen(e)
		e.refused("POST", tokenPath+"?replace=true", "vm1", 404, api.ErrorCodeNotFound)
		e.wantStatus(204, subTok, "DELETE", worker)
		if _, err := e.a.Store.GetWorker("vm1"); err != store.ErrNotFound {
			t.Fatalf("the row is still there: %v", err)
		}
		e.wantRows(`vm1 worker_removed {"by":"jared"}`)
		e.refused("DELETE", worker, "vm1", 404, api.ErrorCodeNotFound)
		seen(e)
		e.requestToken("vm1", "")
	})
}

func TestWorkerTokenBadRequests(t *testing.T) {
	e := newEnv(t, nil)
	for _, id := range []string{"bad%20id", "a%2Fb", "%C3%A9", strings.Repeat("x", 129)} {
		for _, rt := range [][2]string{{"POST", "/token"}, {"POST", "/token?replace=true"}, {"DELETE", ""}} {
			resp, b := e.do(rt[0], "/v1/workers/"+id+rt[1], subTok, nil, nil)
			if resp.StatusCode != 400 || errCode(t, b) != api.ErrorCodeBadRequest {
				t.Errorf("%s %s%s = %d, want 400 bad_request", rt[0], id, rt[1], resp.StatusCode)
			}
		}
	}
	resp, b := e.do("POST", "/v1/workers/vm1/token?replace=maybe", subTok, nil, nil)
	if resp.StatusCode != 400 || errCode(t, b) != api.ErrorCodeBadRequest {
		t.Errorf("replace=maybe = %d, want 400 bad_request", resp.StatusCode)
	}
	if got := e.addedWorkers(); got != "" {
		t.Errorf("tokens stored: %q", got)
	}
	e.wantRows()
}

// Any submitter caller may add and remove workers, and is named in the events
// row. No other token may.
func TestWorkerTokenCallers(t *testing.T) {
	list := keyclienttest.NewList(t)
	list.Add(keyName, "submitter", keyTok)
	e := keyEnv(t, list, nil)
	e.waitPulled()

	bearer := func(tok string) func(string, string) *httptest.ResponseRecorder {
		return func(method, path string) *httptest.ResponseRecorder {
			r, w := httptest.NewRequest(method, path, nil), httptest.NewRecorder()
			if tok != "" {
				r.Header.Set("Authorization", "Bearer "+tok)
			}
			e.a.API.ServeHTTP(w, r)
			return w
		}
	}
	uiUser := func(method, path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		e.a.API.ServeHTTP(w, httpapi.AsUIUser(httptest.NewRequest(method, path, nil), "ops"))
		return w
	}
	var rows []string
	for _, c := range []struct {
		by string
		do func(string, string) *httptest.ResponseRecorder
	}{{"jared", bearer(subTok)}, {keyName, bearer(keyTok)}, {"ui:ops", uiUser}} {
		w := c.do("POST", "/v1/workers/vm1/token")
		e.newToken("vm1", w.Code, w.Header(), w.Body.Bytes())
		w = c.do("POST", "/v1/workers/vm1/token?replace=true")
		e.newToken("vm1", w.Code, w.Header(), w.Body.Bytes())
		if tok, err := e.a.Store.WorkerTokens(); err != nil || len(tok) != 1 || tok[0].CreatedBy != c.by {
			t.Fatalf("%s: the stored entry does not name the caller (%v)", c.by, err)
		}
		if w = c.do("DELETE", "/v1/workers/vm1"); w.Code != 204 {
			t.Fatalf("%s: DELETE = %d", c.by, w.Code)
		}
		by := fmt.Sprintf(` {"by":%q}`, c.by)
		rows = append(rows, "vm1 worker_token_requested"+by, "vm1 worker_token_replaced"+by, "vm1 worker_removed"+by)
	}
	e.wantRows(rows...)

	own := e.requestToken("vm1", "")
	w, _ := e.worker(own, proto.Hello{WorkerID: "vm1"})
	submit(t, e, api.RunSubmission{Workflow: "wf", Jobs: []api.JobSpec{{Name: "j", Argv: []string{"x"}}}})
	jobTok := w.assign().JobToken
	unknown, _ := dispatch.NewWorkerToken()
	rows = append(rows, `vm1 worker_token_requested {"by":"jared"}`)
	for _, c := range []struct {
		name, tok string
		want      int
	}{
		{"a worker of the file", w1Tok, 403}, {"the worker itself", own, 403}, {"a job", jobTok, 403},
		{"no token", "", 401}, {"an unknown token", "wrong", 401}, {"an unknown worker token", unknown, 401},
	} {
		for _, rt := range [][2]string{{"POST", "/v1/workers/vm1/token"}, {"POST", "/v1/workers/vm1/token?replace=true"}, {"POST", "/v1/workers/vm2/token"}, {"DELETE", "/v1/workers/vm1"}} {
			if got := bearer(c.tok)(rt[0], rt[1]).Code; got != c.want {
				t.Errorf("%s: %s %s = %d, want %d", c.name, rt[0], rt[1], got, c.want)
			}
		}
	}
	e.wantRows(rows...)
}

// A worker added while hourchd runs connects and takes a job, without a
// restart.
func TestRequestedWorkerTakesJob(t *testing.T) {
	e := newEnv(t, nil)
	forgetSeen(t, e.a.Store)
	e.takeJob("vm1", e.requestToken("vm1", ""))
}

// A replacement closes the worker's connection and refuses the old token. The
// job stays leased, and the worker re-attaches to it with the new token.
func TestReplacedWorkerReattaches(t *testing.T) {
	e := newEnv(t, nil)
	old := e.requestToken("vm1", "")
	w, _ := e.worker(old, proto.Hello{WorkerID: "vm1"})
	run := submit(t, e, api.RunSubmission{Workflow: "wf", Jobs: []api.JobSpec{{Name: "j", Argv: []string{"x"}}}})
	a := w.assign()
	w.send(&proto.Accept{JobID: a.Job.ID})

	tok := e.requestToken("vm1", "?replace=true")
	w.closed()
	e.wantStatus(401, old, "GET", "/v1/worker/jobs/"+a.Job.ID+"/context")
	if _, _, err := e.dial(old); err == nil {
		t.Fatal("the old token opened the worker websocket")
	}
	if sw, err := e.a.Store.GetWorker("vm1"); err != nil || sw.Connected || sw.CurrentJob != a.Job.ID {
		t.Fatalf("the row after the replacement: %+v %v", sw, err)
	}
	w2, wel := e.worker(tok, proto.Hello{WorkerID: "vm1", RunningJobID: a.Job.ID})
	if wel.Abandon != "" {
		t.Fatal("the returning worker was told to abandon its job")
	}
	w2.send(&proto.Result{JobID: a.Job.ID, ExitCode: 0})
	waitFor(t, "the run to succeed", func() bool {
		r, _ := e.a.Store.GetRun(run.Id)
		return r.Status == store.RunSucceeded
	})
	if j, err := e.a.Store.GetJob(a.Job.ID); err != nil || j.Attempt != 1 {
		t.Fatalf("attempt %d %v, want 1", j.Attempt, err)
	}
}

// A removal closes the connection, takes the worker off the list, is announced
// on /v1/events, and the worker stops counting when a submission is checked.
func TestRemovedWorker(t *testing.T) {
	e := newEnv(t, nil)
	forgetSeen(t, e.a.Store)
	tok := e.requestToken("vm1", "")
	w, _ := e.worker(tok, proto.Hello{WorkerID: "vm1", Tags: []string{"kernel"}})
	rs := api.RunSubmission{Workflow: "wf", Jobs: []api.JobSpec{kernelJob("build")}}
	if code, _ := e.post("/v1/runs?validate_only=true", rs); code != 200 {
		t.Fatalf("control: the submission is %d with the worker there", code)
	}
	_, r := e.sse("/v1/events", fmt.Sprint(e.a.Engine.Hub().Seq()))
	e.wantStatus(204, subTok, "DELETE", "/v1/workers/vm1")
	w.closed()
	ev := readSSE(t, r, 1)[0]
	var we api.WorkerEvent
	if err := json.Unmarshal([]byte(ev.data), &we); err != nil || ev.event != "worker" {
		t.Fatalf("event %q: %v", ev.event, err)
	}
	if we.Removed == nil || !*we.Removed || we.Worker.Connected || we.Worker.Id != "vm1" || we.Worker.Hostname != "vm1.lab" || strings.Join(we.Worker.Tags, " ") != "kernel" {
		t.Fatalf("removal event: %s", ev.data)
	}
	var list []api.Worker
	e.json("GET", "/v1/workers", subTok, nil, 200, &list)
	if len(list) != 0 {
		t.Fatalf("%d workers still listed", len(list))
	}
	e.wantStatus(401, tok, "GET", "/v1/worker/jobs/x/context")
	if _, _, err := e.dial(tok); err == nil {
		t.Fatal("a removed worker's token opened the worker websocket")
	}
	if code, b := e.post("/v1/runs", rs); code != 422 || errCode(t, b) != api.ErrorCodeUnsatisfiable {
		t.Fatalf("a submission only the removed worker could run = %d", code)
	}
}

// A worker event of a worker that is still there has no `removed`.
func TestWorkerEventWithoutRemoval(t *testing.T) {
	e := newEnv(t, nil)
	seq := e.a.Engine.Hub().Seq()
	e.worker(w1Tok, proto.Hello{WorkerID: "w1"})
	_, r := e.sse("/v1/events", fmt.Sprint(seq))
	if ev := readSSE(t, r, 1)[0]; ev.event != "worker" || strings.Contains(ev.data, "removed") {
		t.Fatalf("event %s %s", ev.event, ev.data)
	}
}

// Requests for one name at the same moment make one token.
func TestWorkerTokenRequestsAtOnce(t *testing.T) {
	e := newEnv(t, nil)
	for _, id := range []string{"vm1", "vm2", "vm3", "vm4", "vm5"} {
		const n = 2
		codes := make([]int, n)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range n {
			wg.Add(1)
			go func() {
				defer wg.Done()
				req := httptest.NewRequest("POST", "/v1/workers/"+id+"/token", nil)
				req.Header.Set("Authorization", "Bearer "+subTok)
				w := httptest.NewRecorder()
				<-start
				e.a.API.ServeHTTP(w, req)
				codes[i] = w.Code
			}()
		}
		close(start)
		wg.Wait()
		if codes[0]+codes[1] != 201+409 {
			t.Fatalf("%s: %v, want one 201 and one 409", id, codes)
		}
	}
}

// The token is in the 201 and nowhere else: no log line at debug level, no
// events row, no event on /v1/events, no other response.
func TestRequestedTokensNeverLeak(t *testing.T) {
	e := newEnv(t, func(c *config.Config) { c.LogLevel = "debug" })
	e.close()
	buf := e.capture()
	e.start()
	var other strings.Builder // every response that is not a 201
	call := func(tok, method, path string) {
		_, b := e.do(method, path, tok, nil, nil)
		other.Write(b)
	}
	first := e.requestToken("vm1", "")
	e.takeJob("vm1", first)
	call(subTok, "POST", "/v1/workers/vm1/token")
	w, _ := e.worker(first, proto.Hello{WorkerID: "vm1"})
	second := e.requestToken("vm1", "?replace=true")
	w.closed()
	call(first, "GET", "/v1/worker/jobs/x/context")
	call(second, "GET", "/v1/worker/jobs/x/context")
	call(second, "POST", "/v1/workers/vm1/token")
	e.takeJob("vm1", second)
	for _, p := range []string{"/v1/workers", "/v1/runs", "/v1/stats", "/v1/healthz"} {
		call(subTok, "GET", p)
	}
	call(subTok, "DELETE", "/v1/workers/vm1")
	call(second, "GET", "/v1/worker/jobs/x/context")
	call(subTok, "DELETE", "/v1/workers/vm1")

	var rows strings.Builder
	all, err := e.a.Store.DB().Query(`SELECT COALESCE(worker, ''), kind, detail FROM events`)
	if err != nil {
		t.Fatal(err)
	}
	for all.Next() {
		var wk, k, d string
		if err := all.Scan(&wk, &k, &d); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintln(&rows, wk, k, d)
	}
	all.Close()
	var pub strings.Builder
	sub := e.a.Engine.Hub().Subscribe(0, true)
	defer sub.Close()
	if sub.Resync || len(sub.Backlog) == 0 {
		t.Fatal("the hub does not hold every event")
	}
	for _, ev := range sub.Backlog {
		pub.Write(ev.Data)
	}
	if !strings.Contains(buf.String(), "worker token requested") || !strings.Contains(rows.String(), "worker_token_replaced") || !strings.Contains(pub.String(), "removed") {
		t.Fatal("a place to search holds nothing about the requests")
	}
	for place, text := range map[string]string{"log": buf.String(), "events table": rows.String(), "event stream": pub.String(), "other responses": other.String()} {
		for name, tok := range map[string]string{"first": first, "second": second} {
			hash := dispatch.HashToken(tok)
			for _, frag := range []string{tok, strings.TrimPrefix(tok, "hwt_")[:12], hash, hash[:12]} {
				if strings.Contains(strings.ToLower(text), frag) {
					t.Errorf("the %s token or its hash, or a part of one, is in the %s", name, place)
				}
			}
		}
	}
}
