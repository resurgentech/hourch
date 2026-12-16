package hourchflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"time"

	hourchdapi "github.com/resurgentech/hourch/api"
)

// Terminal reports whether a run status is final.
func Terminal(s hourchdapi.RunStatus) bool {
	switch s {
	case "succeeded", "failed", "cancelled":
		return true
	}
	return false
}

type waitConfig struct {
	onJob       func(hourchdapi.JobSummary)
	pollInitial time.Duration
	pollMax     time.Duration
	noSSE       bool
}

// WaitOption tunes Wait.
type WaitOption func(*waitConfig)

// OnJob is called for every job change seen (SSE job events for this run,
// or a status change between polls). It runs on Wait's goroutine.
func OnJob(fn func(hourchdapi.JobSummary)) WaitOption {
	return func(c *waitConfig) { c.onJob = fn }
}

// PollInterval sets the polling backoff (default 1s doubling to 15s).
func PollInterval(initial, max time.Duration) WaitOption {
	return func(c *waitConfig) { c.pollInitial, c.pollMax = initial, max }
}

// WithoutSSE makes Wait poll only.
func WithoutSSE() WaitOption { return func(c *waitConfig) { c.noSSE = true } }

// Wait blocks until run id is terminal and returns it. It follows
// GET /v1/events (SSE, resuming with Last-Event-ID after a drop) and falls
// back to polling GET /v1/runs/{id} with backoff when the stream cannot be
// opened. A terminal run is returned with a nil error whatever its status.
//
// The first read of the run returns any error it meets. After that Wait rides
// out an hourchd restart: a network error or a 5xx answer to a later read
// moves it to polling, which goes on until hourchd answers again. An answer
// below 500 (auth, not found) and the end of ctx are returned at once.
func Wait(ctx context.Context, c *hourchdapi.Client, id string, opts ...WaitOption) (*hourchdapi.Run, error) {
	cfg := waitConfig{pollInitial: time.Second, pollMax: 15 * time.Second}
	for _, o := range opts {
		o(&cfg)
	}
	w := &waiter{c: c, id: id, cfg: cfg, seen: map[string]hourchdapi.JobStatus{}}

	run, err := w.getRun(ctx)
	if err != nil {
		return nil, err
	}
	if Terminal(run.Status) {
		return run, nil
	}
	w.noteJobs(run)
	if !cfg.noSSE {
		run, done, err := w.followEvents(ctx)
		if done || err != nil {
			return run, err
		}
	}
	return w.poll(ctx)
}

// lastingError is the error to end on after a failed request: ctx's own error
// once ctx has ended, else err when hourchd answered below 500. It is nil for
// what a restart looks like (a network error or a 5xx), which is worth
// another try.
func lastingError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var ae *APIError
	if errors.As(err, &ae) && ae.Status < 500 {
		return err
	}
	return nil
}

type waiter struct {
	c    *hourchdapi.Client
	id   string
	cfg  waitConfig
	seen map[string]hourchdapi.JobStatus
}

func (w *waiter) getRun(ctx context.Context) (*hourchdapi.Run, error) {
	resp, err := w.c.GetRun(ctx, w.id)
	if err != nil {
		return nil, err
	}
	// The status decides before the body is parsed: a 4xx whose body does not
	// parse is still a 4xx.
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		resp.Body.Close()
		return nil, newAPIError("getRun", resp.StatusCode, body)
	}
	run, err := hourchdapi.ParseGetRunResponse(resp)
	if err != nil {
		return nil, err
	}
	if run.JSON200 == nil {
		return nil, newAPIError("getRun", run.StatusCode(), run.Body)
	}
	return run.JSON200, nil
}

// noteJobs reports jobs whose status changed since the last call.
func (w *waiter) noteJobs(run *hourchdapi.Run) {
	for _, j := range run.Jobs {
		if w.seen[j.Id] != j.Status {
			w.seen[j.Id] = j.Status
			if w.cfg.onJob != nil {
				w.cfg.onJob(j)
			}
		}
	}
}

// followEvents follows the SSE feed. done is true with the final run when the
// run finished; done false and err nil means fall back to polling, also after
// a read of the run that failed as it does during a restart.
func (w *waiter) followEvents(ctx context.Context) (*hourchdapi.Run, bool, error) {
	var last *int64
	empty := 0 // consecutive streams that ended without an event
	for {
		resp, err := w.c.StreamEvents(ctx, &hourchdapi.StreamEventsParams{LastEventID: last})
		if err != nil {
			if ctx.Err() != nil {
				return nil, true, ctx.Err()
			}
			return nil, false, nil
		}
		if !isEventStream(resp) {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
				return nil, true, newAPIError("streamEvents", resp.StatusCode, body)
			}
			return nil, false, nil
		}
		// The run may have finished before the subscription started.
		run, err := w.getRun(ctx)
		if err != nil {
			resp.Body.Close()
			return nil, false, lastingError(ctx, err)
		}
		if Terminal(run.Status) {
			resp.Body.Close()
			return run, true, nil
		}
		w.noteJobs(run)

		finished, got, err := w.readEvents(ctx, resp.Body, &last)
		resp.Body.Close()
		if err != nil {
			return nil, false, lastingError(ctx, err)
		}
		if finished {
			run, err := w.getRun(ctx)
			if err != nil {
				return nil, false, lastingError(ctx, err)
			}
			return run, true, nil
		}
		if ctx.Err() != nil {
			return nil, true, ctx.Err()
		}
		// Stream dropped: reconnect with Last-Event-ID, unless it keeps
		// dropping without delivering anything; then poll instead.
		if got {
			empty = 0
		} else if empty++; empty >= 3 {
			return nil, false, nil
		}
		t := time.NewTimer(w.cfg.pollInitial)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, true, ctx.Err()
		case <-t.C:
		}
	}
}

// readEvents consumes one stream. finished is true when this run reached a
// terminal status (or a resync shows it has); got is true if any event
// arrived. err is a failed read of the run on resync.
func (w *waiter) readEvents(ctx context.Context, body io.Reader, last **int64) (finished, got bool, err error) {
	sr := newSSEReader(body)
	for {
		ev, rerr := sr.Next()
		if rerr != nil {
			return false, got, nil // EOF or read error: reconnect
		}
		got = true
		if ev.ID != "" {
			if n, err := strconv.ParseInt(ev.ID, 10, 64); err == nil {
				*last = &n
			}
		}
		switch ev.Event {
		case "run":
			var re hourchdapi.RunEvent
			if json.Unmarshal([]byte(ev.Data), &re) != nil || re.Run.Id != w.id {
				continue
			}
			if Terminal(re.Run.Status) {
				return true, got, nil
			}
		case "job":
			var je hourchdapi.JobEvent
			if json.Unmarshal([]byte(ev.Data), &je) != nil || je.Job.RunId != w.id {
				continue
			}
			w.seen[je.Job.Id] = je.Job.Status
			if w.cfg.onJob != nil {
				w.cfg.onJob(je.Job)
			}
		case "resync":
			run, err := w.getRun(ctx)
			if err != nil {
				return false, got, err
			}
			if Terminal(run.Status) {
				return true, got, nil
			}
			w.noteJobs(run)
		}
	}
}

func (w *waiter) poll(ctx context.Context) (*hourchdapi.Run, error) {
	delay := w.cfg.pollInitial
	if delay <= 0 {
		delay = time.Second
	}
	for {
		t := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, ctx.Err()
		case <-t.C:
		}
		run, err := w.getRun(ctx)
		if err != nil {
			if err := lastingError(ctx, err); err != nil {
				return nil, err
			}
			// hourchd is away: keep polling.
		} else {
			if Terminal(run.Status) {
				return run, nil
			}
			w.noteJobs(run)
		}
		delay *= 2
		if w.cfg.pollMax > 0 && delay > w.cfg.pollMax {
			delay = w.cfg.pollMax
		}
	}
}

func isEventStream(resp *http.Response) bool {
	if resp.StatusCode != http.StatusOK {
		return false
	}
	mt, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	return err == nil && mt == "text/event-stream"
}

const (
	// logRetryDelay is the wait before StreamLog connects again.
	logRetryDelay = 500 * time.Millisecond
	// logRetryWindow is how long StreamLog goes on without a connection,
	// counted from the first failure: an hourchd restart, with room to spare.
	logRetryWindow = time.Minute
	// logMaxEmpty is how many streams in a row may end without any text.
	logMaxEmpty = 5
)

// StreamLog copies one attempt's log of job id to w as it is written,
// following GET /v1/jobs/{id}/log/stream and resuming with Last-Event-ID
// after a drop. attempt 0 means the latest. It returns the `end` event when
// the attempt finishes.
//
// It rides out an hourchd restart: a network error or a 5xx answer, the first
// one included, is tried again for a minute before StreamLog gives up with an
// error that wraps the last failure. An answer below 500 (auth, not found)
// and the end of ctx are returned at once.
func StreamLog(ctx context.Context, c *hourchdapi.Client, id string, attempt int, w io.Writer) (*hourchdapi.LogEndEvent, error) {
	params := &hourchdapi.StreamJobLogParams{}
	if attempt > 0 {
		params.Attempt = &attempt
	}
	var downSince time.Time // first failure since a stream last opened
	empty := 0              // consecutive streams that ended without any text
	for {
		resp, err := c.StreamJobLog(ctx, id, params)
		if err == nil && !isEventStream(resp) {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			err = newAPIError("streamJobLog", resp.StatusCode, body)
		}
		if err != nil {
			if err := lastingError(ctx, err); err != nil {
				return nil, err
			}
			if downSince.IsZero() {
				downSince = time.Now()
			}
			if down := time.Since(downSince); down >= logRetryWindow {
				return nil, fmt.Errorf("stream log of job %s: no connection for %s: %w", id, down.Round(time.Second), err)
			}
		} else {
			downSince = time.Time{}
			end, progressed, err := readLog(resp.Body, w, params)
			resp.Body.Close()
			if err != nil || end != nil {
				return end, err
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if progressed {
				empty = 0
			} else if empty++; empty >= logMaxEmpty {
				return nil, fmt.Errorf("stream log of job %s: stream keeps dropping", id)
			}
		}
		t := time.NewTimer(logRetryDelay)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, ctx.Err()
		case <-t.C:
		}
	}
}

// readLog reads one log stream. It returns the end event, or nil with
// progressed telling whether any chunk arrived before the drop. A write
// error to w is returned.
func readLog(body io.Reader, w io.Writer, params *hourchdapi.StreamJobLogParams) (*hourchdapi.LogEndEvent, bool, error) {
	sr := newSSEReader(body)
	progressed := false
	for {
		ev, err := sr.Next()
		if err != nil {
			return nil, progressed, nil
		}
		switch ev.Event {
		case "log":
			var ch hourchdapi.LogChunkEvent
			if err := json.Unmarshal([]byte(ev.Data), &ch); err != nil {
				return nil, progressed, fmt.Errorf("log event: %w", err)
			}
			if _, err := io.WriteString(w, ch.Data); err != nil {
				return nil, progressed, err
			}
			off := ch.Offset
			params.LastEventID = &off
			progressed = true
		case "end":
			var end hourchdapi.LogEndEvent
			if err := json.Unmarshal([]byte(ev.Data), &end); err != nil {
				return nil, progressed, fmt.Errorf("end event: %w", err)
			}
			return &end, progressed, nil
		}
	}
}
