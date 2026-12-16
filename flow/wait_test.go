package hourchflow

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	hourchdapi "github.com/resurgentech/hourch/api"
)

const runID = "01JBF6Q9W2X7K3M4N5P6Q7R8S9"

func seedRun(f *fakeHourchd, status hourchdapi.RunStatus) {
	f.setRun(&hourchdapi.Run{
		Id: runID, Workflow: "wf", Number: 1, Status: status, Params: map[string]string{},
		Jobs: []hourchdapi.JobSummary{{Id: "JA", RunId: runID, Name: "a", Status: "ready"}},
	})
}

type jobLog struct {
	mu   sync.Mutex
	seen []string
}

func (l *jobLog) fn(j hourchdapi.JobSummary) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seen = append(l.seen, j.Name+"="+string(j.Status))
}

func (l *jobLog) get() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.seen...)
}

func ctxT(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestWaitViaSSE(t *testing.T) {
	f := newFake(t)
	seedRun(f, "running")
	subscribed := make(chan struct{})
	f.getRunHook = func(id string, n int) {
		if n == 2 { // the GET Wait makes after the stream opens
			close(subscribed)
		}
	}
	f.events = func(w http.ResponseWriter, r *http.Request) {
		sseHeaders(w)
		<-subscribed
		sse(w, "1", "job", hourchdapi.JobEvent{Seq: 1, Type: "job", Job: hourchdapi.JobSummary{Id: "JX", RunId: "OTHER", Name: "x", Status: "leased"}})
		sse(w, "2", "job", hourchdapi.JobEvent{Seq: 2, Type: "job", Job: hourchdapi.JobSummary{Id: "JA", RunId: runID, Name: "a", Status: "leased"}})
		sse(w, "3", "run", hourchdapi.RunEvent{Seq: 3, Type: "run", Run: hourchdapi.RunSummary{Id: "OTHER", Status: "succeeded"}})
		sse(w, "4", "job", hourchdapi.JobEvent{Seq: 4, Type: "job", Job: hourchdapi.JobSummary{Id: "JA", RunId: runID, Name: "a", Status: "succeeded"}})
		f.setStatus(runID, "succeeded")
		sse(w, "5", "run", hourchdapi.RunEvent{Seq: 5, Type: "run", Run: hourchdapi.RunSummary{Id: runID, Status: "succeeded"}})
		<-r.Context().Done() // keep the stream open; Wait must return on the event
	}
	var jl jobLog
	run, err := Wait(ctxT(t), f.client(t), runID, OnJob(jl.fn), PollInterval(time.Hour, time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "succeeded" {
		t.Errorf("status = %s", run.Status)
	}
	want := []string{"a=ready", "a=leased", "a=succeeded"}
	if got := jl.get(); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("OnJob saw %v, want %v", got, want)
	}
}

func TestWaitSSEResumesWithLastEventID(t *testing.T) {
	f := newFake(t)
	seedRun(f, "running")
	var mu sync.Mutex
	conn := 0
	f.events = func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		conn++
		n := conn
		mu.Unlock()
		sseHeaders(w)
		if n == 1 {
			sse(w, "41", "job", hourchdapi.JobEvent{Seq: 41, Type: "job", Job: hourchdapi.JobSummary{Id: "JA", RunId: runID, Name: "a", Status: "leased"}})
			return // drop
		}
		f.setStatus(runID, "failed")
		sse(w, "42", "run", hourchdapi.RunEvent{Seq: 42, Type: "run", Run: hourchdapi.RunSummary{Id: runID, Status: "failed"}})
		<-r.Context().Done()
	}
	run, err := Wait(ctxT(t), f.client(t), runID, PollInterval(time.Millisecond, time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "failed" {
		t.Errorf("status = %s", run.Status)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.eventsReqs) != 2 || f.eventsReqs[0] != "" || f.eventsReqs[1] != "41" {
		t.Errorf("Last-Event-ID per connection = %q, want [\"\" \"41\"]", f.eventsReqs)
	}
}

func TestWaitSSEResync(t *testing.T) {
	f := newFake(t)
	seedRun(f, "running")
	f.events = func(w http.ResponseWriter, r *http.Request) {
		sseHeaders(w)
		f.setStatus(runID, "cancelled")
		sse(w, "9", "resync", hourchdapi.ResyncEvent{Seq: 9, Type: "resync"})
		<-r.Context().Done()
	}
	run, err := Wait(ctxT(t), f.client(t), runID, PollInterval(time.Hour, time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "cancelled" {
		t.Errorf("status = %s", run.Status)
	}
}

func TestWaitRunFinishesBeforeSubscribe(t *testing.T) {
	f := newFake(t)
	seedRun(f, "running")
	// The run finishes between the first GET and the subscription; the
	// stream never mentions it.
	f.events = func(w http.ResponseWriter, r *http.Request) {
		f.setStatus(runID, "succeeded")
		sseHeaders(w)
		<-r.Context().Done()
	}
	run, err := Wait(ctxT(t), f.client(t), runID, PollInterval(time.Hour, time.Hour))
	if err != nil || run.Status != "succeeded" {
		t.Fatalf("run %v, err %v", run, err)
	}
}

func TestWaitPollingFallback(t *testing.T) {
	f := newFake(t)
	seedRun(f, "running")
	f.events = nil // 404: no SSE
	f.getRunHook = func(id string, n int) {
		switch n {
		case 3:
			f.mu.Lock()
			f.runs[runID].Jobs[0].Status = "leased"
			f.mu.Unlock()
		case 5:
			f.setStatus(runID, "succeeded")
		}
	}
	var jl jobLog
	run, err := Wait(ctxT(t), f.client(t), runID, OnJob(jl.fn), PollInterval(time.Millisecond, 4*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "succeeded" {
		t.Errorf("status = %s", run.Status)
	}
	if got := jl.get(); strings.Join(got, ",") != "a=ready,a=leased" {
		t.Errorf("OnJob saw %v", got)
	}
	if f.getRunCount != 5 {
		t.Errorf("%d GETs, want 5", f.getRunCount)
	}
}

func TestWaitStreamKeepsDroppingFallsBackToPolling(t *testing.T) {
	f := newFake(t)
	seedRun(f, "running")
	f.events = func(w http.ResponseWriter, r *http.Request) { sseHeaders(w) } // empty, closes
	f.getRunHook = func(id string, n int) {
		if n >= 6 {
			f.setStatus(runID, "succeeded")
		}
	}
	run, err := Wait(ctxT(t), f.client(t), runID, PollInterval(time.Millisecond, time.Millisecond))
	if err != nil || run.Status != "succeeded" {
		t.Fatalf("run %v, err %v", run, err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.eventsReqs) != 3 {
		t.Errorf("%d event connections, want 3 before polling", len(f.eventsReqs))
	}
}

func TestWaitWithoutSSE(t *testing.T) {
	f := newFake(t)
	seedRun(f, "running")
	f.events = func(w http.ResponseWriter, r *http.Request) { t.Error("events called with WithoutSSE") }
	f.getRunHook = func(id string, n int) {
		if n == 2 {
			f.setStatus(runID, "failed")
		}
	}
	run, err := Wait(ctxT(t), f.client(t), runID, WithoutSSE(), PollInterval(time.Millisecond, time.Millisecond))
	if err != nil || run.Status != "failed" {
		t.Fatalf("run %v, err %v", run, err)
	}
}

func TestWaitAlreadyTerminal(t *testing.T) {
	f := newFake(t)
	seedRun(f, "succeeded")
	run, err := Wait(ctxT(t), f.client(t), runID)
	if err != nil || run.Status != "succeeded" {
		t.Fatalf("run %v, err %v", run, err)
	}
	if len(f.eventsReqs) != 0 {
		t.Error("subscribed to events for a finished run")
	}
}

func TestWaitErrors(t *testing.T) {
	f := newFake(t)
	_, err := Wait(ctxT(t), f.client(t), "01JBF6Q9W2X7K3M4N5P6Q7R8ZZ")
	var ae *APIError
	if !errors.As(err, &ae) || ae.Status != 404 || ae.Code != "not_found" {
		t.Fatalf("err = %v", err)
	}

	seedRun(f, "running")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err = Wait(ctx, f.client(t), runID, WithoutSSE(), PollInterval(time.Millisecond, time.Millisecond))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline", err)
	}
}

// laterReads are the reads of the run Wait makes after its first one. n is the
// number of that GET; events is the stream that leads to it.
var laterReads = []struct {
	name   string
	n      int
	events func(f *fakeHourchd, w http.ResponseWriter)
}{
	{"after the stream opens", 2, func(f *fakeHourchd, w http.ResponseWriter) {}},
	{"after a final run event", 3, func(f *fakeHourchd, w http.ResponseWriter) {
		sse(w, "5", "run", hourchdapi.RunEvent{Seq: 5, Type: "run", Run: hourchdapi.RunSummary{Id: runID, Status: "succeeded"}})
	}},
	{"on resync", 3, func(f *fakeHourchd, w http.ResponseWriter) {
		sse(w, "9", "resync", hourchdapi.ResyncEvent{Seq: 9, Type: "resync"})
	}},
}

func openEvents(f *fakeHourchd, send func(*fakeHourchd, http.ResponseWriter)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sseHeaders(w)
		send(f, w)
		<-r.Context().Done()
	}
}

// failStatus answers with status, as a proxy does while hourchd is down.
func failStatus(status int) func(http.ResponseWriter) {
	return func(w http.ResponseWriter) { http.Error(w, "hourchd restarting", status) }
}

// failCut drops the connection in the middle of an answer.
func failCut(w http.ResponseWriter) {
	w.Header().Set("Content-Length", "100")
	w.WriteHeader(200)
	w.(http.Flusher).Flush()
	panic(http.ErrAbortHandler)
}

func TestWaitLaterReadFailsFallsBackToPolling(t *testing.T) {
	for _, rd := range laterReads {
		for _, fl := range []struct {
			name string
			fail func(http.ResponseWriter)
		}{{"503", failStatus(503)}, {"502", failStatus(502)}, {"connection cut", failCut}} {
			t.Run(rd.name+"/"+fl.name, func(t *testing.T) {
				f := newFake(t)
				seedRun(f, "running")
				f.events = openEvents(f, rd.events)
				// The read fails, and so does the first poll; then hourchd is back.
				f.getRunFail = func(w http.ResponseWriter, r *http.Request, n int) bool {
					if n == rd.n || n == rd.n+1 {
						fl.fail(w)
						return true
					}
					if n == rd.n+2 {
						f.setStatus(runID, "succeeded")
					}
					return false
				}
				run, err := Wait(ctxT(t), f.client(t), runID, PollInterval(time.Millisecond, time.Millisecond))
				if err != nil {
					t.Fatal(err)
				}
				if run == nil || run.Status != "succeeded" {
					t.Errorf("run = %+v", run)
				}
				f.mu.Lock()
				defer f.mu.Unlock()
				if f.getRunCount != rd.n+2 || len(f.eventsReqs) != 1 {
					t.Errorf("%d GETs and %d event connections, want %d and 1", f.getRunCount, len(f.eventsReqs), rd.n+2)
				}
			})
		}
	}
}

func TestWaitLaterReadRefusedEndsIt(t *testing.T) {
	for _, rd := range laterReads {
		for _, status := range []int{401, 403, 404} {
			t.Run(fmt.Sprintf("%s/%d", rd.name, status), func(t *testing.T) {
				f := newFake(t)
				seedRun(f, "running")
				f.events = openEvents(f, rd.events)
				f.getRunFail = func(w http.ResponseWriter, r *http.Request, n int) bool {
					if n == rd.n {
						writeErr(w, status, "refused", "no")
					}
					return n == rd.n
				}
				_, err := Wait(ctxT(t), f.client(t), runID, PollInterval(time.Hour, time.Hour))
				var ae *APIError
				if !errors.As(err, &ae) || ae.Status != status {
					t.Fatalf("err = %v, want %d", err, status)
				}
			})
		}
	}
}

// A 4xx counts by its status, also when its body is not hourchd's: here the
// JSON a proxy might send, which the generated client cannot parse.
func TestWaitLaterReadRefusedWithOddBody(t *testing.T) {
	f := newFake(t)
	seedRun(f, "running")
	f.events = openEvents(f, func(*fakeHourchd, http.ResponseWriter) {})
	f.getRunFail = func(w http.ResponseWriter, r *http.Request, n int) bool {
		if n > 1 {
			writeJSON(w, 401, "no")
		}
		return n > 1
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := Wait(ctx, f.client(t), runID, PollInterval(time.Millisecond, time.Millisecond))
	var ae *APIError
	if !errors.As(err, &ae) || ae.Status != 401 {
		t.Fatalf("err = %v, want 401", err)
	}
}

func TestWaitCancelDuringLaterRead(t *testing.T) {
	for _, rd := range laterReads {
		t.Run(rd.name, func(t *testing.T) {
			f := newFake(t)
			seedRun(f, "running")
			f.events = openEvents(f, rd.events)
			ctx, cancel := context.WithCancel(ctxT(t))
			defer cancel()
			f.getRunFail = func(w http.ResponseWriter, r *http.Request, n int) bool {
				if n == rd.n {
					cancel()
					<-r.Context().Done()
				}
				return n == rd.n
			}
			_, err := Wait(ctx, f.client(t), runID, PollInterval(time.Hour, time.Hour))
			if err != context.Canceled {
				t.Fatalf("err = %v, want context.Canceled itself", err)
			}
		})
	}
}

func TestWaitCancelWhilePollingAfterFallback(t *testing.T) {
	f := newFake(t)
	seedRun(f, "running")
	f.events = openEvents(f, func(*fakeHourchd, http.ResponseWriter) {})
	ctx, cancel := context.WithCancel(ctxT(t))
	defer cancel()
	f.getRunFail = func(w http.ResponseWriter, r *http.Request, n int) bool {
		if n == 2 {
			failStatus(503)(w)
			time.AfterFunc(50*time.Millisecond, cancel) // Wait is in its hour between polls
		}
		return n == 2
	}
	_, err := Wait(ctx, f.client(t), runID, PollInterval(time.Hour, time.Hour))
	if err != context.Canceled {
		t.Fatalf("err = %v, want context.Canceled itself", err)
	}
}

func TestWaitFirstReadErrorReturned(t *testing.T) {
	f := newFake(t)
	seedRun(f, "running")
	f.getRunFail = func(w http.ResponseWriter, r *http.Request, n int) bool {
		failStatus(503)(w)
		return true
	}
	_, err := Wait(ctxT(t), f.client(t), runID, PollInterval(time.Millisecond, time.Millisecond))
	var ae *APIError
	if !errors.As(err, &ae) || ae.Status != 503 {
		t.Fatalf("err = %v, want 503", err)
	}
	if f.getRunCount != 1 {
		t.Errorf("%d GETs, want 1", f.getRunCount)
	}
}

func TestStreamLog(t *testing.T) {
	f := newFake(t)
	var mu sync.Mutex
	var lastIDs []string
	var attempts []string
	f.logStream = func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		lastIDs = append(lastIDs, r.Header.Get("Last-Event-ID"))
		attempts = append(attempts, r.URL.Query().Get("attempt"))
		n := len(lastIDs)
		mu.Unlock()
		if r.PathValue("id") != "JOB1" {
			writeErr(w, 404, "not_found", "no job")
			return
		}
		sseHeaders(w)
		if n == 1 {
			sse(w, "6", "log", hourchdapi.LogChunkEvent{Offset: 6, Stream: "stdout", Data: "hello\n"})
			return // drop mid-attempt
		}
		sse(w, "12", "log", hourchdapi.LogChunkEvent{Offset: 12, Stream: "stderr", Data: "world\n"})
		code := 0
		sse(w, "12", "end", hourchdapi.LogEndEvent{Offset: 12, Status: "succeeded", ExitCode: &code})
	}
	var buf bytes.Buffer
	end, err := StreamLog(ctxT(t), f.client(t), "JOB1", 2, &buf)
	if err != nil {
		t.Fatal(err)
	}
	if buf.String() != "hello\nworld\n" {
		t.Errorf("log = %q", buf.String())
	}
	if end == nil || end.Status != "succeeded" || end.ExitCode == nil || *end.ExitCode != 0 || end.Offset != 12 {
		t.Errorf("end = %+v", end)
	}
	mu.Lock()
	if strings.Join(lastIDs, ",") != ",6" || strings.Join(attempts, ",") != "2,2" {
		t.Errorf("Last-Event-ID %q attempts %q", lastIDs, attempts)
	}
	mu.Unlock()

	_, err = StreamLog(ctxT(t), f.client(t), "NOPE", 0, &buf)
	var ae *APIError
	if !errors.As(err, &ae) || ae.Status != 404 {
		t.Fatalf("err = %v", err)
	}
}

// logServer answers the log stream requests of a StreamLog call in memory, so
// the test runs on synctest's clock: outages last their real length there and
// take no time.
type logServer func(r *http.Request) (*http.Response, error)

func (s logServer) Do(r *http.Request) (*http.Response, error) { return s(r) }

func (s logServer) stream(t *testing.T, ctx context.Context, w io.Writer) (*hourchdapi.LogEndEvent, error) {
	t.Helper()
	c, err := NewClient("http://hourchd.test", testToken, hourchdapi.WithHTTPClient(s))
	if err != nil {
		t.Fatal(err)
	}
	return StreamLog(ctx, c, "JOB1", 1, w)
}

// answer is the response fn writes.
func answer(fn func(w http.ResponseWriter)) (*http.Response, error) {
	rec := httptest.NewRecorder()
	fn(rec)
	return rec.Result(), nil
}

func logChunk(w http.ResponseWriter, off int64, data string) {
	sse(w, fmt.Sprint(off), "log", hourchdapi.LogChunkEvent{Offset: off, Stream: "stdout", Data: data})
}

func logEnd(w http.ResponseWriter, off int64) {
	sse(w, fmt.Sprint(off), "end", hourchdapi.LogEndEvent{Offset: off, Status: "succeeded"})
}

// silentStream is a healthy log stream with no text that stays open for d, or
// until the request's context ends.
func silentStream(r *http.Request, d time.Duration) (*http.Response, error) {
	resp, err := answer(sseHeaders)
	resp.Body = io.NopCloser(io.MultiReader(resp.Body, readerFunc(func([]byte) (int, error) {
		select {
		case <-r.Context().Done():
			return 0, r.Context().Err()
		case <-time.After(d):
			return 0, io.EOF
		}
	})))
	return resp, err
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

var errRefused = errors.New("connection refused")

// logOutages are the ways a log stream request fails while hourchd is down.
var logOutages = []struct {
	name string
	fail func() (*http.Response, error)
	is   func(error) bool // the error given up with leads to the cause
}{
	{"503", func() (*http.Response, error) { return answer(failStatus(503)) }, isStatus(503)},
	{"502", func() (*http.Response, error) { return answer(failStatus(502)) }, isStatus(502)},
	{"slow 504", func() (*http.Response, error) {
		time.Sleep(20 * time.Second)
		return answer(failStatus(504))
	}, isStatus(504)},
	{"network error", func() (*http.Response, error) {
		return nil, &url.Error{Op: "Get", URL: "http://hourchd.test", Err: errRefused}
	}, func(err error) bool { return errors.Is(err, errRefused) }},
}

func isStatus(status int) func(error) bool {
	return func(err error) bool {
		var ae *APIError
		return errors.As(err, &ae) && ae.Status == status
	}
}

// hourCtx ends a StreamLog that would go on for ever.
func hourCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
	t.Cleanup(cancel)
	return ctx
}

func TestStreamLogRidesOutOutage(t *testing.T) {
	for _, o := range logOutages {
		t.Run(o.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var ids []string
				var down time.Time // when the first answer of the outage arrived
				var buf bytes.Buffer
				end, err := logServer(func(r *http.Request) (*http.Response, error) {
					ids = append(ids, r.Header.Get("Last-Event-ID"))
					if len(ids) == 1 {
						return answer(func(w http.ResponseWriter) {
							sseHeaders(w)
							logChunk(w, 6, "hello\n")
							// The next chunk is cut off before the blank line that ends it.
							io.WriteString(w, "id: 12\nevent: log\ndata: {\"offset\":12,\"stream\":\"stdout\",\"data\":\"world\\n\"}\n")
						})
					}
					if down.IsZero() || time.Since(down) <= 30*time.Second {
						resp, err := o.fail()
						if down.IsZero() {
							down = time.Now()
						}
						return resp, err
					}
					return answer(func(w http.ResponseWriter) {
						sseHeaders(w)
						logChunk(w, 12, "world\n")
						logEnd(w, 12)
					})
				}).stream(t, hourCtx(t), &buf)
				if err != nil {
					t.Fatalf("after %d requests: %v", len(ids), err)
				}
				if end == nil || end.Status != "succeeded" {
					t.Errorf("end = %+v", end)
				}
				if buf.String() != "hello\nworld\n" {
					t.Errorf("log = %q", buf.String())
				}
				for i, id := range ids[1:] {
					if id != "6" {
						t.Errorf("request %d resumed after %q, want 6", i+2, id)
					}
				}
			})
		})
	}
}

func TestStreamLogFirstAnswer503(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := 0
		var buf bytes.Buffer
		_, err := logServer(func(r *http.Request) (*http.Response, error) {
			if n++; n == 1 {
				return answer(failStatus(503))
			}
			if id := r.Header.Get("Last-Event-ID"); id != "" {
				t.Errorf("Last-Event-ID = %q before any text", id)
			}
			return answer(func(w http.ResponseWriter) {
				sseHeaders(w)
				logChunk(w, 6, "hello\n")
				logEnd(w, 6)
			})
		}).stream(t, hourCtx(t), &buf)
		if err != nil || buf.String() != "hello\n" {
			t.Fatalf("log %q, err %v", buf.String(), err)
		}
	})
}

// An outage ends when a stream opens, even one that brings no text.
func TestStreamLogOutagesCountedApart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		opened := false
		_, err := logServer(func(r *http.Request) (*http.Response, error) {
			at := time.Since(start)
			switch {
			case at <= 30*time.Second:
				return answer(failStatus(503))
			case !opened:
				opened = true
				return silentStream(r, 10*time.Minute)
			case at <= 11*time.Minute:
				return answer(failStatus(503))
			}
			return answer(func(w http.ResponseWriter) { sseHeaders(w); logEnd(w, 0) })
		}).stream(t, hourCtx(t), io.Discard)
		if err != nil {
			t.Fatalf("after %s: %v", time.Since(start), err)
		}
	})
}

func TestStreamLogGivesUp(t *testing.T) {
	for _, o := range logOutages {
		t.Run(o.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				_, err := logServer(func(r *http.Request) (*http.Response, error) { return o.fail() }).stream(t, hourCtx(t), io.Discard)
				if err == nil || !o.is(err) {
					t.Errorf("err = %v, want one that wraps the last failure", err)
				}
				if d := time.Since(start); d < 30*time.Second || d > 5*time.Minute {
					t.Errorf("gave up after %s", d)
				}
			})
		})
	}
	for name, every := range map[string]int{"empty streams": 1, "empty streams between 503s": 2} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := 0
				_, err := logServer(func(r *http.Request) (*http.Response, error) {
					if n++; n%every != 0 {
						return answer(failStatus(503))
					}
					return answer(sseHeaders)
				}).stream(t, hourCtx(t), io.Discard)
				if err == nil || !strings.Contains(err.Error(), "keeps dropping") {
					t.Errorf("err = %v", err)
				}
			})
		})
	}
}

func TestStreamLogRefusedEndsIt(t *testing.T) {
	for _, status := range []int{401, 403, 404} {
		for _, before := range []int{0, 3} {
			t.Run(fmt.Sprintf("%d after %d 503s", status, before), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					n := 0
					_, err := logServer(func(r *http.Request) (*http.Response, error) {
						if n++; n <= before {
							return answer(failStatus(503))
						}
						return answer(func(w http.ResponseWriter) { writeErr(w, status, "refused", "no") })
					}).stream(t, hourCtx(t), io.Discard)
					if !isStatus(status)(err) || n != before+1 {
						t.Errorf("err = %v after %d requests, want %d after %d", err, n, status, before+1)
					}
				})
			})
		}
	}
}

func TestStreamLogCancel(t *testing.T) {
	inFlight := func(r *http.Request) (*http.Response, error) {
		<-r.Context().Done()
		return nil, &url.Error{Op: "Get", URL: r.URL.String(), Err: r.Context().Err()}
	}
	for _, tc := range []struct {
		name   string
		answer func(n int, r *http.Request) (*http.Response, error)
		after  time.Duration
	}{
		{"between attempts", func(n int, r *http.Request) (*http.Response, error) {
			return answer(failStatus(503))
		}, 10100 * time.Millisecond},
		{"request in flight", func(n int, r *http.Request) (*http.Response, error) {
			if n == 1 {
				return answer(failStatus(503))
			}
			return inFlight(r)
		}, 10 * time.Minute},
		// The stream ends because of the cancel, not as one more empty one.
		{"stream open after empty ones", func(n int, r *http.Request) (*http.Response, error) {
			if n < 5 {
				return answer(sseHeaders)
			}
			return silentStream(r, time.Hour)
		}, 10 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(hourCtx(t))
				defer cancel()
				start := time.Now()
				time.AfterFunc(tc.after, cancel)
				n := 0
				_, err := logServer(func(r *http.Request) (*http.Response, error) {
					n++
					return tc.answer(n, r)
				}).stream(t, ctx, io.Discard)
				if err != context.Canceled {
					t.Errorf("err = %v, want context.Canceled itself", err)
				}
				if d := time.Since(start); d != tc.after {
					t.Errorf("returned after %s, cancelled at %s", d, tc.after)
				}
			})
		})
	}
}

func TestSSEReader(t *testing.T) {
	in := ": comment\n\nid: 1\nevent: log\ndata: a\ndata: b\n\nretry: 5\n\ndata:c\n\n"
	sr := newSSEReader(strings.NewReader(in))
	ev, err := sr.Next()
	if err != nil || ev.ID != "1" || ev.Event != "log" || ev.Data != "a\nb" {
		t.Fatalf("%+v %v", ev, err)
	}
	ev, err = sr.Next()
	if err != nil || ev.Data != "c" {
		t.Fatalf("%+v %v", ev, err)
	}
	if _, err := sr.Next(); err == nil {
		t.Fatal("no EOF")
	}
}
