package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	api "github.com/resurgentech/hourch/api"
)

const workersUsage = `  hourchd workers [--json]
`

// workers is `hourchd workers`, a client of hourchd's API like worker-token:
// it lists connected and recently seen workers, as a table or as the API's
// JSON. Exit codes: 0 done, 1 refused or failed, 2 wrong usage.
func workers(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("workers", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	asJSON := fs.Bool("json", false, "print the API's JSON")
	err := fs.Parse(args)
	if err == nil && fs.NArg() > 0 {
		err = errors.New("takes no arguments")
	}
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintf(stderr, "usage:\n%s", workersUsage)
		return 0
	}
	if err != nil {
		fmt.Fprintf(stderr, "hourchd: workers: %s\nusage:\n%s", err, workersUsage)
		return 2
	}
	list, err := listWorkers(ctx)
	if err == nil {
		err = printWorkers(stdout, list, *asJSON)
	}
	if err != nil {
		fmt.Fprintln(stderr, "hourchd:", err)
		return 1
	}
	return 0
}

func listWorkers(ctx context.Context) ([]api.Worker, error) {
	c, err := clientFromEnv(ctx)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, workerTokenTimeout)
	defer cancel()
	resp, err := c.ListWorkersWithResponse(ctx)
	if err != nil {
		return nil, err
	}
	if resp.JSON200 == nil {
		if msg := refusalMessage(resp.Body); msg != "" {
			return nil, errors.New(msg)
		}
		return nil, fmt.Errorf("unexpected answer: %s", resp.Status())
	}
	return *resp.JSON200, nil
}

func printWorkers(out io.Writer, list []api.Worker, asJSON bool) error {
	if asJSON {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(list)
	}
	if len(list) == 0 {
		_, err := fmt.Fprintln(out, "no workers")
		return err
	}
	dash := func(s string) string {
		if s == "" {
			return "-"
		}
		return s
	}
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tSTATE\tHOSTNAME\tTAGS\tCAPABILITIES\tJOB\tLAST SEEN")
	for _, w := range list {
		state, job := "disconnected", ""
		if w.Connected {
			state = "connected"
		}
		if w.CurrentJob != nil {
			job = *w.CurrentJob
		}
		caps := make([]string, 0, len(w.Capabilities))
		for _, c := range w.Capabilities {
			caps = append(caps, string(c))
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n", w.Id, state, dash(w.Hostname), dash(strings.Join(w.Tags, ",")),
			dash(strings.Join(caps, ",")), dash(job), w.LastSeen.UTC().Format(time.RFC3339))
	}
	return tw.Flush()
}
