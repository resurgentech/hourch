package dispatch

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	proto "github.com/resurgentech/hourch/protocol"

	"github.com/resurgentech/hourch/daemon/internal/events"
	"github.com/resurgentech/hourch/daemon/internal/graph"
	"github.com/resurgentech/hourch/daemon/internal/store"
)

func (e *env) requestToken(id string, replace bool) string {
	e.t.Helper()
	tok, err := e.eng.RequestWorkerToken("tester", id, replace)
	if err != nil {
		e.t.Fatal(err)
	}
	return tok
}

// published returns the events published after seq.
func (e *env) published(seq uint64) []events.Event {
	e.t.Helper()
	if seq == e.eng.Hub().Seq() {
		return nil
	}
	sub := e.eng.Hub().Subscribe(seq, true)
	defer sub.Close()
	if sub.Resync {
		e.t.Fatal("the ring does not hold every event")
	}
	return sub.Backlog
}

func (e *env) eventRows() int {
	e.t.Helper()
	var n int
	if err := e.st.DB().QueryRow(`SELECT COUNT(*) FROM events`).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

// Every refusal can be told apart, says what to do next, and changes nothing.
func TestWorkerRequestRefusals(t *testing.T) {
	e := newEnv(t)
	if e.eng.WorkerInFile("filed") {
		t.Fatal("a worker is in a file that the engine was not told about")
	}
	e.eng.o.WorkerInFile = func(id string) bool { return id == "filed" }
	if !e.eng.WorkerInFile("filed") || e.eng.WorkerInFile("vm1") {
		t.Fatal("WorkerInFile does not ask the option")
	}
	// An entry the start would have deleted: the file still wins.
	_, hash := NewWorkerToken()
	if err := e.st.InsertWorkerToken(store.WorkerToken{WorkerID: "filed", TokenHash: hash, CreatedAt: t0, CreatedBy: "t"}); err != nil {
		t.Fatal(err)
	}
	e.requestToken("vm1", false)
	rows, seq := e.eventRows(), e.eng.Hub().Seq()

	request := func(id string, replace bool) func() error {
		return func() error {
			tok, err := e.eng.RequestWorkerToken("tester", id, replace)
			if err != nil && tok != "" {
				t.Error("a refusal came with a token")
			}
			return err
		}
	}
	remove := func(id string) func() error {
		return func() error { return e.eng.RemoveWorker("tester", id) }
	}
	for _, c := range []struct {
		name string
		do   func() error
		is   error
		next string // what the message tells the reader to do
	}{
		{"request, has a token", request("vm1", false), ErrWorkerExists, "replace"},
		{"replace, has none", request("vm2", true), ErrNotFound, "without replac"},
		{"remove, unknown", remove("vm2"), ErrNotFound, "check the name"},
		{"request, in the file", request("filed", false), ErrWorkerInFile, "restart hourchd"},
		{"replace, in the file", request("filed", true), ErrWorkerInFile, "restart hourchd"},
		{"remove, in the file", remove("filed"), ErrWorkerInFile, "restart hourchd"},
	} {
		err := c.do()
		var ref *WorkerRefused
		if !errors.Is(err, c.is) || !errors.As(err, &ref) {
			t.Errorf("%s: error %v", c.name, err)
			continue
		}
		if !strings.Contains(err.Error(), c.next) {
			t.Errorf("%s: %q does not say %q", c.name, err, c.next)
		}
	}
	for name, do := range map[string]func() error{"request": request("bad id", false), "replace": request("bad id", true), "remove": remove("bad id"), "empty": remove("")} {
		var bad *graph.BadRequest
		if err := do(); !errors.As(err, &bad) {
			t.Errorf("%s with a bad id: %v", name, err)
		}
	}
	if list, err := e.st.WorkerTokens(); err != nil || len(list) != 2 {
		t.Fatalf("%d entries, want 2 (%v)", len(list), err)
	}
	if e.eventRows() != rows || e.eng.Hub().Seq() != seq {
		t.Fatal("a refusal wrote or published an event")
	}
}

// A replacement disconnects the worker as a lost connection does: the job
// stays leased, the row keeps it, and the worker re-attaches within the lease.
// What the old connection still sends or does is ignored.
func TestReplaceKeepsTheJob(t *testing.T) {
	e := newEnv(t)
	old := e.requestToken("vm1", false)
	r := e.submit(nil, job("j"))
	s, c := e.connect("vm1", nil, nil, "")
	a := lastAssign(t, c)
	e.send(s, &proto.Accept{JobID: a.Job.ID})
	e.clk.Advance(10 * time.Second)
	seq := e.eng.Hub().Seq()
	tok := e.requestToken("vm1", true)
	if c.isClosed() == "" {
		t.Fatal("the old connection is open")
	}
	if len(e.eng.ConnectedWorkers()) != 0 {
		t.Fatal("the old session is still there")
	}
	if w, err := e.st.GetWorker("vm1"); err != nil || w.Connected || w.CurrentJob != a.Job.ID || !w.LastSeen.Equal(e.clk.Now()) {
		t.Fatalf("row = %+v %v", w, err)
	}
	if ev := e.published(seq); len(ev) != 1 || ev[0].Type != events.TypeWorker || strings.Contains(string(ev[0].Data), "removed") {
		t.Fatalf("%d events published, want one worker event", len(ev))
	}
	if _, err := e.eng.WorkerForToken(old); !errors.Is(err, ErrNotFound) {
		t.Fatal("the old token still works")
	}
	if id, err := e.eng.WorkerForToken(tok); err != nil || id != "vm1" {
		t.Fatalf("new token = %q %v", id, err)
	}
	seq, rows := e.eng.Hub().Seq(), e.eventRows()
	e.send(s, &proto.Result{JobID: a.Job.ID, ExitCode: 0})
	e.eng.Disconnect(s)
	if e.eng.Hub().Seq() != seq || e.eventRows() != rows || e.job(r.ID, "j").Status != store.JobLeased {
		t.Fatal("the old connection still had an effect")
	}
	e.clk.Advance(30 * time.Second) // within the lease
	e.eng.Reap()
	s2, c2 := e.connect("vm1", nil, nil, a.Job.ID)
	if w := ofType[*proto.Welcome](c2); len(w) != 1 || w[0].Abandon != "" {
		t.Fatalf("welcome = %+v", w)
	}
	e.send(s2, &proto.Result{JobID: a.Job.ID, ExitCode: 0})
	if j := e.job(r.ID, "j"); j.Status != store.JobSucceeded || j.Attempt != 1 {
		t.Fatalf("job = %s, attempt %d", j.Status, j.Attempt)
	}
}

// A job on a removed worker ends by the lease rules: requeued while attempts
// are left, else failed. Nothing brings the worker's row back.
func TestRemovedWorkersJobLapses(t *testing.T) {
	e := newEnv(t)
	r := e.submit(nil, job("j", attempts(2)))
	for attempt, id := range []string{"vm1", "vm2"} {
		e.requestToken(id, false)
		s, c := e.connect(id, nil, nil, "")
		a := lastAssign(t, c)
		e.send(s, &proto.Accept{JobID: a.Job.ID})
		if err := e.eng.RemoveWorker("tester", id); err != nil {
			t.Fatal(err)
		}
		if c.isClosed() == "" || len(e.eng.ConnectedWorkers()) != 0 {
			t.Fatal("the connection is open")
		}
		seq := e.eng.Hub().Seq()
		e.eng.Disconnect(s)
		e.send(s, &proto.Heartbeat{})
		if e.eng.Hub().Seq() != seq {
			t.Fatal("the closed connection published an event")
		}
		e.eng.Reap()
		if j := e.job(r.ID, "j"); j.Status != store.JobLeased || j.Attempt != attempt+1 {
			t.Fatalf("before the lease ran out: %s, attempt %d", j.Status, j.Attempt)
		}
		e.clk.Advance(46 * time.Second)
		e.eng.Reap()
		want, reason := store.JobReady, ReasonLeaseExpired
		if attempt == 1 {
			want = store.JobFailed
		}
		if j := e.job(r.ID, "j"); j.Status != want || j.Error != reason {
			t.Fatalf("after the lease ran out on attempt %d: %s %q, want %s", j.Attempt, j.Status, j.Error, want)
		}
		if _, err := e.st.GetWorker(id); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("the row of %s came back: %v", id, err)
		}
		for _, ev := range e.published(seq) {
			if ev.Type == events.TypeWorker {
				t.Fatalf("a worker event after the removal: %s", ev.Data)
			}
		}
	}
}

// A removal is announced once, with the worker's last row. A worker that never
// connected was never listed, so its removal is not announced, but it has its
// events row like any other.
func TestRemovalEvent(t *testing.T) {
	e := newEnv(t)
	r := e.submit(nil, job("j"))
	e.requestToken("vm1", false)
	e.connect("vm1", []string{"kernel"}, []string{"docker"}, "")
	if err := e.st.UpsertWorker(store.Worker{ID: "listed", Hostname: "listed.lab", LastSeen: t0}); err != nil {
		t.Fatal(err)
	}
	e.requestToken("never", false)
	for _, c := range []struct {
		id, host, job string
		events        int
	}{{"vm1", "vm1.lab", e.job(r.ID, "j").ID, 1}, {"listed", "listed.lab", "", 1}, {"never", "", "", 0}} {
		seq, rows := e.eng.Hub().Seq(), e.eventRows()
		if err := e.eng.RemoveWorker("tester", c.id); err != nil {
			t.Fatal(err)
		}
		var by, kind string
		if err := e.st.DB().QueryRow(`SELECT kind, detail FROM events WHERE worker = ? ORDER BY id DESC LIMIT 1`, c.id).Scan(&kind, &by); err != nil ||
			kind != KindWorkerRemoved || by != `{"by":"tester"}` || e.eventRows() != rows+1 {
			t.Fatalf("%s: events row %q %q (%v)", c.id, kind, by, err)
		}
		evs := e.published(seq)
		if len(evs) != c.events {
			t.Fatalf("%s: %d events published, want %d", c.id, len(evs), c.events)
		}
		for _, ev := range evs {
			var got struct {
				Type    string
				Removed bool
				Worker  struct {
					ID         string
					Hostname   string
					Connected  bool
					CurrentJob *string `json:"current_job"`
				}
			}
			if err := json.Unmarshal(ev.Data, &got); err != nil {
				t.Fatal(err)
			}
			job := ""
			if got.Worker.CurrentJob != nil {
				job = *got.Worker.CurrentJob
			}
			if got.Type != events.TypeWorker || !got.Removed || got.Worker.Connected || got.Worker.ID != c.id || got.Worker.Hostname != c.host || job != c.job {
				t.Fatalf("%s: event %s", c.id, ev.Data)
			}
		}
	}
}

// When the transaction fails, the worker keeps its token, its connection and
// its job.
func TestWorkerRequestRollsBack(t *testing.T) {
	e := newEnv(t)
	tok := e.requestToken("vm1", false)
	s, c := e.connect("vm1", nil, nil, "")
	if _, err := e.st.DB().Exec(`ALTER TABLE events RENAME TO gone`); err != nil {
		t.Fatal(err)
	}
	seq := e.eng.Hub().Seq()
	if got, err := e.eng.RequestWorkerToken("tester", "vm1", true); err == nil || got != "" {
		t.Fatal("a replacement without its events row went through")
	}
	if err := e.eng.RemoveWorker("tester", "vm1"); err == nil {
		t.Fatal("a removal without its events row went through")
	}
	if _, err := e.st.DB().Exec(`ALTER TABLE gone RENAME TO events`); err != nil {
		t.Fatal(err)
	}
	if c.isClosed() != "" || e.eng.Hub().Seq() != seq {
		t.Fatal("the failed request closed the connection or published an event")
	}
	if id, err := e.eng.WorkerForToken(tok); err != nil || id != "vm1" {
		t.Fatalf("the token after the failures: %q %v", id, err)
	}
	if w, err := e.st.GetWorker("vm1"); err != nil || !w.Connected {
		t.Fatalf("row = %+v %v", w, err)
	}
	r := e.submit(nil, job("j"))
	e.finish(s, lastAssign(t, c).Job.ID, 0, nil)
	if e.run(r.ID).Status != store.RunSucceeded {
		t.Fatal("the worker no longer runs jobs")
	}
}

// Two requests at once for one name: one makes the token, one is refused.
func TestWorkerRequestsAtOnce(t *testing.T) {
	e := newEnv(t)
	for range 20 {
		var errs [2]error
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range errs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, errs[i] = e.eng.RequestWorkerToken("tester", "vm1", false)
			}()
		}
		close(start)
		wg.Wait()
		if a, b := errs[0], errs[1]; !(a == nil && errors.Is(b, ErrWorkerExists)) && !(b == nil && errors.Is(a, ErrWorkerExists)) {
			t.Fatalf("errors %v and %v, want one refusal", a, b)
		}
		if err := e.eng.RemoveWorker("tester", "vm1"); err != nil {
			t.Fatal(err)
		}
	}
}

// A removed worker does not count as seen when a submission is checked.
func TestRemovedWorkerIsNotSeen(t *testing.T) {
	e := newEnv(t)
	forgetSeen(t, e.st)
	e.requestToken("vm1", false)
	e.connect("vm1", []string{"kernel"}, nil, "")
	sub := graph.Submission{Workflow: "wf", Jobs: []graph.Job{job("j", tags("kernel"))}}
	if err := e.eng.Validate(t.Context(), sub); err != nil {
		t.Fatalf("control: %v", err)
	}
	if err := e.eng.RemoveWorker("tester", "vm1"); err != nil {
		t.Fatal(err)
	}
	var us *Unsatisfiable
	if err := e.eng.Validate(t.Context(), sub); !errors.As(err, &us) {
		t.Fatalf("after the removal: %v", err)
	}
}
