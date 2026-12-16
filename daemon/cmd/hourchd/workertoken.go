package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"time"

	api "github.com/resurgentech/hourch/api"
	flow "github.com/resurgentech/hourch/flow"
)

const workerTokenUsage = `  hourchd worker-token request [--replace] --out FILE ID
  hourchd worker-token remove ID
`

// workerTokenTimeout bounds one call; hourchd answers at once.
const workerTokenTimeout = time.Minute

// workerToken is `hourchd worker-token`, a client of hourchd's API: it reads
// no config.yaml and opens no database. It returns the exit code: 0 done, 1
// refused or failed, 2 wrong usage. The token goes to FILE and nowhere else.
func workerToken(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	wrong := func(why string) int {
		fmt.Fprintf(stderr, "hourchd: worker-token: %s\nusage:\n%s", why, workerTokenUsage)
		return 2
	}
	help := func() int {
		fmt.Fprintf(stderr, "usage:\n%s", workerTokenUsage)
		return 0
	}
	if len(args) == 0 {
		return wrong("no subcommand")
	}
	cmd := args[0]
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(io.Discard) // wrong prints the error and the usage
	var out string
	var replace bool
	switch cmd {
	case "request":
		fs.StringVar(&out, "out", "", "file for the token")
		fs.BoolVar(&replace, "replace", false, "replace the worker's token, and FILE")
	case "remove":
	case "-h", "--help", "help":
		return help()
	default:
		return wrong(fmt.Sprintf("unknown subcommand %q", cmd))
	}
	err := fs.Parse(args[1:])
	switch {
	case errors.Is(err, flag.ErrHelp):
		return help()
	case err != nil:
		return wrong(err.Error())
	case fs.NArg() != 1 || fs.Arg(0) == "":
		return wrong("want one worker ID, after the flags")
	case cmd == "request" && out == "":
		return wrong("--out FILE is required")
	}

	id := fs.Arg(0)
	c, err := clientFromEnv(ctx)
	if err == nil {
		if cmd == "request" {
			err = requestWorkerToken(ctx, c, id, out, replace)
		} else {
			err = removeWorker(ctx, c, id)
		}
	}
	if err != nil {
		fmt.Fprintln(stderr, "hourchd:", err)
		return 1
	}
	if cmd == "request" {
		fmt.Fprintf(stdout, "token for worker %s saved in %s\n", id, out)
	} else {
		fmt.Fprintf(stdout, "worker %s removed\n", id)
	}
	return 0
}

// clientFromEnv is flow.NewClientFromEnv, given up when ctx ends: it takes no
// context and may wait for a person to approve a key request.
func clientFromEnv(ctx context.Context) (*api.ClientWithResponses, error) {
	type result struct {
		c   *api.Client
		err error
	}
	ch := make(chan result, 1)
	go func() {
		c, err := flow.NewClientFromEnv()
		ch <- result{c, err}
	}()
	select {
	case <-ctx.Done():
		return nil, errors.New("interrupted")
	case r := <-ch:
		if r.err != nil {
			return nil, r.err
		}
		return &api.ClientWithResponses{ClientInterface: r.c}, nil
	}
}

// requestWorkerToken asks hourchd for a token for worker id and saves it in
// the file out, which is made ready before hourchd is asked.
func requestWorkerToken(ctx context.Context, c *api.ClientWithResponses, id, out string, replace bool) error {
	f, err := newTokenFile(out, replace)
	if err != nil {
		return err
	}
	defer f.discard()
	ctx, cancel := context.WithTimeout(ctx, workerTokenTimeout)
	defer cancel()
	resp, err := c.RequestWorkerTokenWithResponse(ctx, id, &api.RequestWorkerTokenParams{Replace: &replace})
	if err == nil && (resp.JSON201 == nil || resp.JSON201.Token == "") {
		if msg := refusalMessage(resp.Body); msg != "" {
			return errors.New(msg)
		}
		err = fmt.Errorf("unexpected answer: %s", resp.Status())
	}
	var op *net.OpError
	if errors.As(err, &op) && op.Op == "dial" { // nothing was sent
		return err
	}
	if err != nil {
		return fmt.Errorf("%w\nhourchd may have made a token all the same; if so it is lost: request another with --replace", err)
	}
	if err := f.save(resp.JSON201.Token); err != nil {
		return fmt.Errorf("hourchd made a token for worker %s, but it could not be saved and is lost: %w\n"+
			"request another with --replace", id, err)
	}
	return nil
}

func removeWorker(ctx context.Context, c *api.ClientWithResponses, id string) error {
	ctx, cancel := context.WithTimeout(ctx, workerTokenTimeout)
	defer cancel()
	resp, err := c.RemoveWorkerWithResponse(ctx, id)
	if err != nil {
		return err
	}
	if resp.StatusCode() == 204 {
		return nil
	}
	if msg := refusalMessage(resp.Body); msg != "" {
		return errors.New(msg)
	}
	return fmt.Errorf("unexpected answer: %s", resp.Status())
}

// refusalMessage is the message of hourchd's error body, or "" when the body
// is not one (a proxy's error page, say).
func refusalMessage(body []byte) string {
	var e api.Error
	if json.Unmarshal(body, &e) != nil {
		return ""
	}
	return e.Message
}

// tokenFile is the file a token will be saved in, made before the token is.
// When replacing it is a temporary file beside path, renamed over path by
// save; until then path is as it was.
type tokenFile struct {
	f     *os.File
	path  string
	saved bool
}

func newTokenFile(path string, replace bool) (*tokenFile, error) {
	var f *os.File
	var err error
	if replace {
		st, lerr := os.Lstat(path)
		switch {
		case lerr == nil && !st.Mode().IsRegular():
			// A rename would put a file in place of a link, not in its target.
			return nil, fmt.Errorf("%s is not a regular file", path)
		case lerr != nil && !errors.Is(lerr, os.ErrNotExist):
			return nil, lerr
		}
		f, err = os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	} else {
		f, err = os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if errors.Is(err, os.ErrExist) {
			return nil, fmt.Errorf("%s already exists: name another file, or use --replace to replace the worker's token and this file", path)
		}
	}
	if err != nil {
		return nil, err
	}
	t := &tokenFile{f: f, path: path}
	if err := f.Chmod(0o600); err != nil { // whatever the umask took away
		t.discard()
		return nil, err
	}
	return t, nil
}

func (t *tokenFile) save(token string) error {
	if _, err := t.f.WriteString(token + "\n"); err != nil {
		return err
	}
	if err := t.f.Sync(); err != nil {
		return err
	}
	if err := t.f.Close(); err != nil {
		return err
	}
	if t.f.Name() != t.path {
		if err := os.Rename(t.f.Name(), t.path); err != nil {
			return err
		}
	}
	t.saved = true
	return nil
}

// discard removes the file unless save succeeded.
func (t *tokenFile) discard() {
	if t.saved {
		return
	}
	t.f.Close()
	os.Remove(t.f.Name())
}
