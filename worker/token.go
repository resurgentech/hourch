package hourchworker

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

// tokenLook is the time between two looks at the token file while a request
// that was answered 401 waits for a new token.
const tokenLook = time.Second

// tokenFileMax is the largest token file taken after the start.
const tokenFileMax = 4096

// tokenSource holds the worker token for the connection, the transfers and
// the job environment. After a 401 the token file is read again.
type tokenSource struct {
	path string
	look time.Duration
	log  *slog.Logger

	mu sync.Mutex
	// held is every token so far; the last one is current. A token is
	// known by its number, its place in held counted from 1, so that
	// errors and logs never carry it.
	held []string
	bad  string // why the file was last unusable; logged once per reason
}

func newTokenSource(path, token string, log *slog.Logger) *tokenSource {
	return &tokenSource{path: path, look: tokenLook, log: log, held: []string{token}}
}

// current returns the token to use and its number.
func (s *tokenSource) current() (string, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.held[len(s.held)-1], len(s.held)
}

// has reports whether v is a token the worker uses or has used.
func (s *tokenSource) has(v string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Contains(s.held, v)
}

// newer reports whether there is a token newer than number used, which
// hourchd refused. It reads the file unless another request already did. An
// unusable file is logged and the token kept.
func (s *tokenSource) newer(used int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.held) != used {
		return true
	}
	tok, err := rereadTokenFile(s.path)
	if err != nil {
		if s.bad != err.Error() {
			s.bad = err.Error()
			s.log.Warn("token file not usable, keeping the current token", "err", err)
		}
		return false
	}
	s.bad = ""
	if tok == s.held[len(s.held)-1] {
		return false
	}
	s.held = append(s.held, tok)
	s.log.Info("new worker token read", "token_file", s.path)
	return true
}

// await waits for a token newer than number used, for at most d. It returns
// false at once when ctx is done.
func (s *tokenSource) await(ctx context.Context, used int, d time.Duration) bool {
	if s.newer(used) {
		return true
	}
	s.log.Warn("hourchd refused the worker token for a transfer, waiting for a new one", "token_file", s.path, "wait", d)
	end := time.NewTimer(d)
	defer end.Stop()
	look := time.NewTicker(s.look)
	defer look.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-end.C:
			return s.newer(used)
		case <-look.C:
			if s.newer(used) {
				return true
			}
		}
	}
}

// rereadTokenFile is ReadTokenFile for a running worker. It also refuses what
// could not be sent as a token: such a request gets no 401, so the file would
// not be read again. Errors do not show the content.
func rereadTokenFile(path string) (string, error) {
	st, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if !st.Mode().IsRegular() {
		return "", fmt.Errorf("%s: not a regular file", path)
	}
	if st.Size() > tokenFileMax {
		return "", fmt.Errorf("%s: too long for a token (over %d bytes)", path, tokenFileMax)
	}
	tok, err := ReadTokenFile(path)
	if err != nil {
		return "", err
	}
	if strings.ContainsFunc(tok, func(r rune) bool { return r < ' ' && r != '\t' || r == 0x7f }) {
		return "", fmt.Errorf("%s: not one token: it holds a line break or another control character", path)
	}
	return tok, nil
}
