package dispatch

import (
	"errors"
	"fmt"

	"github.com/resurgentech/hourch/daemon/internal/graph"
	"github.com/resurgentech/hourch/daemon/internal/store"
)

// Event kinds of adding and removing workers; the detail names the caller.
const (
	KindWorkerTokenRequested = "worker_token_requested"
	KindWorkerTokenReplaced  = "worker_token_replaced"
	KindWorkerRemoved        = "worker_removed"
)

// Why a worker request was refused (besides ErrNotFound).
var (
	// ErrWorkerExists: the worker already has a token from hourchd.
	ErrWorkerExists = errors.New("the worker already has a token")
	// ErrWorkerInFile: tokens_file names the worker, so it is managed there.
	ErrWorkerInFile = errors.New("the worker is named in tokens_file")
)

// WorkerRefused is a refused worker request. Reason is ErrWorkerExists,
// ErrWorkerInFile or ErrNotFound (errors.Is finds it). Msg is shown to people
// as it is, so it says what to do next.
type WorkerRefused struct {
	Reason error
	Msg    string
}

func (e *WorkerRefused) Error() string { return e.Msg }

func (e *WorkerRefused) Unwrap() error { return e.Reason }

func refuse(reason error, f string, a ...any) error {
	return &WorkerRefused{Reason: reason, Msg: fmt.Sprintf(f, a...)}
}

// WorkerInFile reports whether tokens_file names worker id. Such a worker is
// changed in the file only.
func (e *Engine) WorkerInFile(id string) bool {
	return e.o.WorkerInFile != nil && e.o.WorkerInFile(id)
}

// checkWorker refuses a bad worker id and a worker of tokens_file.
func (e *Engine) checkWorker(id string) error {
	if !graph.WorkerIDRe.MatchString(id) {
		return &graph.BadRequest{Msg: fmt.Sprintf("invalid worker id %q: use 1 to 128 letters, digits, '_', '.' or '-'", id)}
	}
	if e.WorkerInFile(id) {
		return refuse(ErrWorkerInFile, "worker %s is named in hourchd's tokens_file: change or remove it there, then restart hourchd", id)
	}
	return nil
}

// RequestWorkerToken makes a token for worker id, asked for by by, and returns
// it; only its hash is kept. With replace the worker must have a token, which
// stops working: its connection is closed, and its job stays leased, so that
// it can re-attach with the new token. Errors: *graph.BadRequest,
// *WorkerRefused.
func (e *Engine) RequestWorkerToken(by, id string, replace bool) (string, error) {
	if err := e.checkWorker(id); err != nil {
		return "", err
	}
	token, hash := NewWorkerToken()
	kind := KindWorkerTokenRequested
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.o.Clock.Now()
	err := e.tx(func(q store.Q, f *fx) error {
		has, err := q.HasWorkerToken(id)
		if err != nil {
			return err
		}
		switch {
		case has && !replace:
			return refuse(ErrWorkerExists, "worker %s already has a token, which hourchd cannot show again: "+
				"ask to replace it (the old token then stops working), or use another name", id)
		case !has && replace:
			return refuse(ErrNotFound, "worker %s has no token from hourchd to replace: "+
				"check the name, or request a token without replacing one", id)
		case has:
			kind = KindWorkerTokenReplaced
			if err := q.DeleteWorkerToken(id); err != nil {
				return err
			}
		}
		if err := q.InsertWorkerToken(store.WorkerToken{WorkerID: id, TokenHash: hash, CreatedAt: now, CreatedBy: by}); err != nil {
			return err
		}
		if s := e.sessions[id]; s != nil {
			f.workers[id] = true
			if err := q.SetWorkerState(id, false, s.job, now); err != nil {
				return err
			}
		}
		return event(q, now, "", "", id, kind, map[string]any{"by": by})
	})
	if err != nil {
		return "", err
	}
	e.endSession(id, "worker token replaced")
	if kind == KindWorkerTokenReplaced {
		e.log.Info("worker token replaced", "worker", id, "by", by)
	} else {
		e.log.Info("worker token requested", "worker", id, "by", by)
	}
	return token, nil
}

// RemoveWorker deletes worker id, asked for by by: its token, its row (a
// listed worker may have no token) and its connection. Its job ends when the
// lease lapses. Errors: *graph.BadRequest, *WorkerRefused.
func (e *Engine) RemoveWorker(by, id string) error {
	if err := e.checkWorker(id); err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	err := e.tx(func(q store.Q, f *fx) error {
		has, err := q.HasWorkerToken(id)
		if err != nil {
			return err
		}
		w, err := q.GetWorker(id)
		switch {
		case err == nil:
			w.Connected = false
			f.removed = append(f.removed, w)
		case !errors.Is(err, store.ErrNotFound):
			return err
		case !has:
			return refuse(ErrNotFound, "hourchd knows no worker %s: check the name", id)
		}
		if err := q.DeleteWorkerToken(id); err != nil {
			return err
		}
		if err := q.DeleteWorker(id); err != nil {
			return err
		}
		return event(q, e.o.Clock.Now(), "", "", id, KindWorkerRemoved, map[string]any{"by": by})
	})
	if err != nil {
		return err
	}
	e.endSession(id, "worker removed")
	e.log.Info("worker removed", "worker", id, "by", by)
	return nil
}

// endSession unregisters worker id's session, if it has one, and closes its
// connection. The caller holds e.mu and has committed the worker's row.
func (e *Engine) endSession(id, reason string) {
	s := e.sessions[id]
	if s == nil {
		return
	}
	s.gone = true
	delete(e.sessions, id)
	s.conn.Close(reason)
}
