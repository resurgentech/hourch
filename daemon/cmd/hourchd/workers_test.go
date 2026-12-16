package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	api "github.com/resurgentech/hourch/api"
)

// runWorkers runs `hourchd workers args...` and wants the exit code.
func (c *cli) runWorkers(want int, args ...string) (stdout, stderr string) {
	c.t.Helper()
	var o, e bytes.Buffer
	if code := workers(c.t.Context(), args, &o, &e); code != want {
		c.t.Fatalf("%q: exit %d, want %d\nstdout: %s\nstderr: %s", args, code, want, o.String(), e.String())
	}
	return o.String(), e.String()
}

func TestWorkersNone(t *testing.T) {
	c := newCLI(t)
	if out, _ := c.runWorkers(0); out != "no workers\n" {
		t.Errorf("stdout %q", out)
	}
	if out, _ := c.runWorkers(0, "--json"); out != "[]\n" {
		t.Errorf("--json: stdout %q", out)
	}
}

func TestWorkersList(t *testing.T) {
	c := newCLI(t)
	job := "01JBF6Q9W2X7K3M4N5P6Q7R8S9"
	seen := time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC)
	list := []api.Worker{
		{Id: "vm1", Hostname: "vm1.example", Tags: api.Tags{"kernel", "tiny"}, Capabilities: []api.WorkerCapabilities{"docker"},
			Connected: true, CurrentJob: &job, LastSeen: seen},
		{Id: "vm2", Hostname: "vm2.example", Tags: api.Tags{}, Capabilities: []api.WorkerCapabilities{}, LastSeen: seen},
	}
	c.onRequest(func(_ http.Handler, w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/v1/workers" || r.Header.Get("Authorization") != "Bearer "+subTok {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(list)
	})

	out, _ := c.runWorkers(0)
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 3 {
		t.Fatalf("want a heading and two workers:\n%s", out)
	}
	for i, want := range []string{
		"ID STATE HOSTNAME TAGS CAPABILITIES JOB LAST SEEN",
		"vm1 connected vm1.example kernel,tiny docker " + job + " 2026-12-16T09:00:00Z",
		"vm2 disconnected vm2.example - - - 2026-12-16T09:00:00Z",
	} {
		if got := strings.Join(strings.Fields(lines[i]), " "); got != want {
			t.Errorf("line %d: %q, want %q", i, got, want)
		}
	}

	out, _ = c.runWorkers(0, "--json")
	var got []api.Worker
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Id != "vm1" || !got[0].Connected || got[1].Connected {
		t.Errorf("--json: %+v", got)
	}
}

func TestWorkersRefusedAndUsage(t *testing.T) {
	c := newCLI(t)
	_, stderr := c.runWorkers(2, "vm1")
	contains(t, stderr, "takes no arguments", "hourchd workers [--json]")
	_, stderr = c.runWorkers(2, "--nope")
	contains(t, stderr, "hourchd workers [--json]")
	if n := c.requests(); n != 0 {
		t.Errorf("wrong usage sent %d requests", n)
	}
	t.Setenv("HOURCHD_TOKEN", fileTok) // a worker's token may not list workers
	_, stderr = c.runWorkers(1)
	contains(t, stderr, c.refusal(403, "GET", "/v1/workers", fileTok))
}
