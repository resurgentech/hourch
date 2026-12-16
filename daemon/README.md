# hourchd daemon

The hourch job daemon: owns every run and job in SQLite, pushes jobs to
workers over one websocket each, and is the only MinIO client. Design:
[`docs/DESIGN-hourchd.md`](../docs/DESIGN-hourchd.md).
Contracts: [`specs/openapi/hourchd.yml`](../specs/openapi/hourchd.yml) (HTTP, types in
the `api` module, package `hourchdapi`) and
[`specs/hourchd/worker-protocol.schema.json`](../specs/hourchd/worker-protocol.schema.json)
(websocket, types in the `protocol` module, package `hourchdprotocol`).

It also serves the operator web UI at `/ui` and publishes demand and worker
liveness to powerwarden.

## Layout

| Path | What |
|---|---|
| `cmd/hourchd` | `serve`, `check-config` and the API client `worker-token`; Dockerfile |
| `internal/config` | `config.yaml` parsing; defaults equal `config.yaml.example` |
| `internal/store` | SQLite schema, migrations and every query |
| `internal/graph` | Submission validation, effective `depends_on`, `${outputs.<job>.<key>}` substitution |
| `internal/dispatch` | The engine: submission, lifecycle, one-transaction assignment, leases, reaper, timeouts, cancel, job tokens, worker tokens, live-log upload |
| `internal/wsserver` | `GET /v1/worker/connect` (coder/websocket) |
| `internal/httpapi` | Every route in the spec; tokens file |
| `internal/secrets` | Volatile-key AES-256-GCM sealing of run-secrets objects; log redaction |
| `internal/objects` | Object store interface; MinIO and in-memory implementations |
| `internal/logs` | Live log files per job attempt and tail subscriptions |
| `internal/events` | SSE hub (seq ring, `Last-Event-ID`, resync) |
| `internal/maint` | Retention pruning and the SQLite backup |
| `internal/pwpub` | Powerwarden publisher: demands and worker liveness (`powerwardenapi` client) |
| `internal/pwfake` | In-memory powerwarden for tests |
| `internal/ui` | Web UI at `/ui` (html/template, embedded assets, htpasswd) |
| `internal/app` | Wiring |
| `internal/e2e` | End-to-end test: daemon, two real workers, fake powerwarden, `flow` runs |

## Configuration

`/etc/hourchd/config.yaml`; every key with its default is in
[`config.yaml.example`](config.yaml.example). Unknown keys are an error.
`minio.endpoint` has no default and is required; the example's host is only
an illustration. `powerwarden.url` defaults to `""` (publisher disabled).
`hourchd check-config --config FILE` validates the config, the tokens file,
the powerwarden token (when enabled) and the UI htpasswd file or proxy secret file (when the UI is enabled).

`tokens_file` (mode 0600):

```yaml
submitters:            # submitter/operator tokens: every route outside /v1/worker/
  alice: <token>
workers:               # one per worker id: only /v1/worker/ routes
  builder01: <token>
  tiny-1: <token>
```

hourchd reads the file only at start. A worker can also be added while hourchd
runs: anyone who may submit runs can ask it for a token for a named worker.

```sh
curl -X POST -H "Authorization: Bearer $TOKEN" https://hourchd.example.com/v1/workers/vm1/token
curl -X POST -H "Authorization: Bearer $TOKEN" 'https://hourchd.example.com/v1/workers/vm1/token?replace=true'
curl -X DELETE -H "Authorization: Bearer $TOKEN" https://hourchd.example.com/v1/workers/vm1
```

The first answers `{"worker_id": "vm1", "token": "hwt_..."}` once: hourchd keeps
only a hash, so put the token in the worker's `token_file` straight away. The
second gives the worker a new token and the third removes the worker; both
refuse the old token and close the worker's connection at once. A worker named
under `workers:` is changed in the file only (409 `worker_in_file`). Such a
token is a real permission: its holder can connect a worker that claims any
tags, and is sent the secrets of the jobs it is given. Revoking a submitter
does not revoke the worker tokens it requested. See the DESIGN doc, "Security &
Privacy Considerations".

`hourchd worker-token` does the same from a command line; see
[Worker tokens from a command line](#worker-tokens-from-a-command-line).

Run secrets have no configuration. hourchd generates a 32-byte key and an
instance id (ULID) at startup and keeps the key only in memory. A run's
values are sealed (AES-256-GCM, bound to the run and instance id) into one
object, `secrets/<instance>/<run>` in the bucket; SQLite records only which
object hourchd owns (`secret_objects`). hourchd deletes the object as soon
as every job naming a secret has succeeded; a failed or cancelled run keeps
it so a retry (API or UI) reuses it. The pruner deletes it with the run, and
any `secrets/` object hourchd does not own. There is no bucket lifecycle rule.

**A restart loses every stored secret.** At startup hourchd deletes the
earlier instance's objects and fails every pending or ready job that names a
secret with `secret_unavailable` (dependents cancelled); leased jobs keep
running. healthz, stats (`runs_holding_secrets`) and the UI header
("holding secrets") show how many runs a restart would hit. A leftover
`secrets:` section (`key_file`) is a startup error.

MinIO credentials come from the environment variables named in `minio:`
(`HOURCHD_MINIO_ACCESS_KEY`, `HOURCHD_MINIO_SECRET_KEY`).

`powerwarden.token_file` (mode 0600): the bearer token powerwarden's own
tokens file names `hourchd`. `powerwarden.url: ""` disables the publisher.

`ui.auth` is `htpasswd` (default) or `proxy`. `ui.htpasswd_file` (only for
`htpasswd`): `htpasswd -B -c ui.htpasswd alice` (bcrypt only; other
hash types are a startup error). With `ui.auth: proxy` a reverse proxy that
authenticates users (e.g. oauth2-proxy) names the user: set all of
`ui.proxy.secret_file` (mode 0600 with no group or other bits; one shared
secret per line, each at least 16 characters; blank lines and `#` lines
skipped), `ui.proxy.secret_header` and `ui.proxy.user_header` (no defaults;
setting any of them while `ui.auth` is `htpasswd` is an error); the proxy
must strip client-supplied copies of both headers and set them itself. See
the DESIGN doc, "Web UI". In proxy mode `check-config` prints
`config ok ui=proxy`. `ui.enabled: false` turns the UI off.
`ui.path_prefix` (default `""`) moves the UI to `{prefix}/ui` for a reverse
proxy that keeps the prefix in the path (`/p` serves `/p/ui/...`; it must start
with `/`, not end with `/`, not contain `..`, and each segment may hold only
`A-Z a-z 0-9 . _ ~ -`). The `/v1` API is not prefixed.

`personal_keys.request_url` (default `""`) is optional: the absolute `http(s)`
URL (with a host, no user info, no fragment) of an external key provider where
a tool without a token files a key request. hourchd advertises it, exactly as
written and without authentication, at `GET /v1/key-request` as
`{"request_url": "..."}`; unset, that route answers 404 and nothing else
changes. When it is set `check-config` appends ` key_request=on` (after
` ui=proxy`). See the DESIGN doc, "Key-request discovery".

`personal_keys.url` (default `""`, which turns it off) is the key list: a URL
that serves the hashes of the personal keys to accept as submitter tokens.
`cache_file` is required with it and has no default; `token_file`, `refresh`
(`1m`), `refresh_on_miss` (`5s`; `0s` turns it off) and `allow_insecure_http` (`false`) are
optional, and setting any of them while `url` is empty is an error.
`check-config` appends ` key_list=on` (and ` key_list_insecure_http=on`);
`GET /v1/stats` gains `personal_keys`. See the DESIGN doc, "Key list".

## Web UI

`https://hourchd.example.com/` redirects to `/ui/runs` (or to
`{ui.path_prefix}/ui/runs`). Every `/ui` route needs
basic auth from `ui.htpasswd_file` (or, with `ui.auth: proxy`, the proxy headers); the POST actions (cancel run, retry run,
cancel job, request a worker token, remove worker) also need a same-origin `Origin` or `Referer` (CSRF guard).

- **Runs**: newest first, filter by workflow and status; status, number,
  submitter, age, duration, job counts.
- **Run**: job graph (SVG, coloured by status), params, jobs, outputs,
  cancel; retry for a finished run that used no secrets or still holds its
  stored secrets (the retry reuses them). Once they are gone (restart, or
  every secret-using job succeeded) the button is replaced by an
  explanation: re-run the workflow binary, which sends the values again.
- **Job**: details, attempts, outputs, artifacts (downloads stream through
  hourchd), live log (`EventSource` on `/ui/jobs/{id}/log/stream`, with
  follow).
- **Workers**: connected and recent workers, current job. The form below the
  list requests a token for a named worker, or replaces the one it has when
  "replace its token" is checked; the next page shows the token once, so copy
  it into the worker's `token_file` before leaving. Remove takes a worker's
  token, row and connection away. Workers named in `tokens_file` are marked as
  managed there and cannot be changed here.
- **Header**: ready count, oldest ready age, leased count, connected workers,
  runs holding secrets (what a restart would lose), powerwarden state.

Live updates use `/ui/events` (the `/v1/events` hub). No page shows a run's secret
value: views carry secret names only, logs and outputs are redacted when
stored.

## Powerwarden

With `powerwarden.url` set, hourchd is powerwarden's demand source
(`docs/DESIGN-powerwarden.md`):

- A ready job that no connected idle worker covers (tags ⊆ worker tags,
  `docker` capability for container jobs) and whose concurrency key is free
  is `PUT /v1/demands/hourchd:<job id>` (`source: hourchd`, the job's tags,
  `lease_seconds: 3600`). It is deleted when the job is assigned,
  cancelled or finished.
- Every connected worker is `PUT /v1/workers/<id>` (`hostname` from the
  worker's `hello`, its tags, `idle`, or `busy` with `demand_id:
  hourchd:<job id>`), lease 6 × `refresh` (90s at 15s). A worker that leaves
  idle is deleted; one that leaves holding a job is left to expire, so
  powerwarden keeps its host busy-held.
- Every `refresh` it re-PUTs all of that and deletes `source=hourchd`
  demands hourchd no longer has (stale rows after a restart of either side).
- Publishing never blocks dispatch: the engine only wakes the publisher,
  which sends diffs from its own goroutine, coalesces changes and retries
  (backoff up to 5s) while powerwarden is down. healthz and stats report
  `connected`, `unreachable` or `disabled`; the UI header shows the last
  error.

## Unsatisfiable and unschedulable jobs

- **At submission** (`POST /v1/runs`, retry, and `?validate_only=true`): a
  job needs a worker whose tags include its tags, plus `docker` for an
  `image` (the dispatch rule). If no worker hourchd has ever seen (the
  `workers` table, connected or not, until `retention.rows` prunes it or the
  worker is removed)
  offers that, and, for a job without an image, no powerwarden host that is
  neither locked nor excluded has non-empty tags covering the job's, the
  submission is 422 `unsatisfiable`, one line per job:
  `job "build:hello" needs tags [kernel] + docker; known workers offer
  [tiny]; powerwarden hosts offer [kernel] (no docker known)`. A host never
  seen as a worker has unknown capabilities, so hosts never satisfy an image
  job. hourchd asks powerwarden (`GET /v1/hosts`, cached 15s, 3s timeout)
  only when the workers do not cover a job; when powerwarden is disabled or
  unreachable only workers count and the message says powered-off hosts
  could not be checked.
- **`validate_only=true`** runs every check (graph, secrets present,
  satisfiability, `context_ref` only when given) and stores nothing; 200
  `{"valid": true}` or the same 4xx. flow's `Run.Check` and the workflows'
  `--dry-run` use it.
- **At runtime** the reaper fails with `no_worker` (dependents
  `dependency_failed`) a `ready` job that no *connected* worker, idle or
  busy, has covered for `dispatch.unschedulable_timeout` (default 30m, `0s`
  disables), measured from when it became ready, when it was last covered or
  when hourchd started, whichever is latest. A busy fleet never trips it.
  The first tick that finds a job uncovered logs a warning;
  `/v1/stats.unschedulable_ready` counts such jobs now.

## Adding a worker

A worker needs a token that hourchd knows. Each step can be done by a person in
the web UI or, by a person, script or agent, from a command line. No step
restarts hourchd.

Before using the command line, set `HOURCHD_URL` (hourchd's base URL, e.g.
`https://hourchd.example.com`) and have a submitter key in `HOURCHD_TOKEN` or
`~/.config/hourchd/token`.

1. **Request a token.** Pick a worker id, here `vm1`.
   - UI: on the Workers page, enter the name under "Request a worker token" and
     copy the token from the next page. It is shown once.
   - Command line: `hourchd worker-token request --out vm1.token vm1`. The token
     is saved in `vm1.token` and not printed.
2. **Set up the worker's machine.** Put the token in the worker's `token_file`
   (default `/etc/hourch/worker.token`), mode 0600 and readable by the user the
   worker runs as. In `/etc/hourch/worker.yaml` set `worker_id: vm1`, the same id
   as in step 1, and `hourchd_url`, e.g.
   `wss://hourchd.example.com/v1/worker/connect`. Set `tags` for the jobs it
   should take. The rest is in the [worker README](../worker/README.md).
3. **Start the worker**: `hourch-worker --config /etc/hourch/worker.yaml`, or its
   service.
4. **Check that it connected.**
   - UI: it is on the Workers page as "connected".
   - Command line: `hourchd workers` lists it as `connected`. A script or agent
     can read `hourchd workers --json` and wait for the entry with its `id` and
     `"connected": true`.

   A worker is listed only once it has connected. If it does not appear, look at
   the worker's own log: a 401 means a wrong or replaced token.

Later:

- **Replace a token** that is lost or may have leaked: check "replace its token"
  in the UI form, or add `--replace` to the command. The old token stops working
  at once. Put the new one in the worker's `token_file`; the worker finds it
  there within seconds and needs no restart. If the worker is running a job, do
  this before the job's lease runs out, 45 s by default (`dispatch.lease`): later
  than that, the job is requeued or fails.
- **Remove a worker**: the Remove button on the Workers page, or
  `hourchd worker-token remove vm1`. A worker that never connected is not on the
  page, so remove it from the command line.

Workers can also be named in `tokens_file` (see [Configuration](#configuration)),
which suits a fixed set managed by deployment tooling. Adding or changing one
there needs a restart of hourchd, which loses stored run secrets, and the UI and
the commands refuse to change it.

A token is a real permission: whoever holds it can connect a worker that claims
any tags and is sent the secrets of the jobs it is given.

## Worker tokens from a command line

```sh
hourchd worker-token request --out vm1.token vm1             # a token for a new worker
hourchd worker-token request --replace --out vm1.token vm1   # a new token; the old one stops working
hourchd worker-token remove vm1                              # remove the worker
hourchd workers                                              # list connected and recently seen workers
```

These are clients of the API: they need no `config.yaml` and run on any
machine. The URL and submitter key are found as for workflow programs
(`HOURCHD_URL`, `HOURCHD_TOKEN`, `~/.config/hourchd/`; see the
[`flow` README](../flow/README.md)). Flags come before the worker id.

- The token goes only to the `--out` file (mode 0600), which is the worker's
  `token_file`; it is never printed. The file is made before hourchd is asked.
- An existing file is refused. With `--replace` it is swapped once the new token
  has arrived, and then belongs to the user who ran the command; it must be a
  regular file, not a link. With `--replace` the file need not exist.
- A failed request leaves no new file and an old one as it was. If the token
  was made but could not be saved, or the answer was lost, request another with
  `--replace`.
- `hourchd workers` prints a table; `--json` prints what `GET /v1/workers` answers.
- Exit status: 0 done, 1 refused or failed (hourchd's message is printed), 2
  wrong usage.

## Deploy

hourchd is one container (or one binary) with a state volume; run it under
any orchestrator (compose, systemd, Kubernetes, ...). Your deployment
tooling should:

1. Build and publish the image: set `IMAGE_REGISTRY` (and `IMAGE_CA_CERT` if
   hourchd must trust a private CA, e.g. for MinIO or powerwarden) in the
   environment or in an `images.env` file that just finds by searching upward
   from this directory (see `images.env.example`), then `just push`, which
   builds `$IMAGE_REGISTRY/hourchd:latest` first. See [Recipes](#recipes).
2. Provide `config.yaml` (from `config.yaml.example`; at least
   `minio.endpoint`), `tokens.yaml`, `powerwarden.token` (when the publisher
   is enabled) and `ui.htpasswd` (when the UI is enabled), all mode 0600 and
   taken from your secret store, plus a persistent volume for
   `/var/lib/hourchd`.
3. Mount the files read-only at the paths in `config.yaml.example`, set
   `HOURCHD_MINIO_ACCESS_KEY`/`HOURCHD_MINIO_SECRET_KEY`, and put port 8093
   behind a TLS reverse proxy (e.g. `hourchd.example.com`) that passes
   websockets through.
4. Run `hourchd check-config --config /etc/hourchd/config.yaml` (it validates
   config, tokens, powerwarden token and htpasswd), then
   `hourchd serve --config /etc/hourchd/config.yaml` (the image's default
   command). Before restarting a running hourchd, check
   `runs_holding_secrets` in `/v1/healthz` is 0 (or accept that those runs
   lose their secrets).
5. Check `curl https://hourchd.example.com/v1/healthz` (`minio` and
   `powerwarden` should say `connected`, or `disabled` for powerwarden) and
   log in to `/ui`.

## Run locally

```sh
mkdir -p /tmp/hourchd && cd /tmp/hourchd
printf 'submitters:\n  me: devtoken\nworkers:\n  w1: workertoken\n' > tokens.yaml && chmod 600 tokens.yaml
cat > config.yaml <<'EOF'
state_dir: /tmp/hourchd/state
tokens_file: /tmp/hourchd/tokens.yaml
minio:
  endpoint: localhost:9000
powerwarden:
  url: ""                # no powerwarden locally
ui:
  htpasswd_file: /tmp/hourchd/ui.htpasswd
EOF
htpasswd -B -b -c /tmp/hourchd/ui.htpasswd me devpass   # then http://localhost:8093/ as me/devpass
export HOURCHD_MINIO_ACCESS_KEY=minioadmin HOURCHD_MINIO_SECRET_KEY=minioadmin
cd -   # back to this directory
just build
./cmd/hourchd/hourchd check-config --config /tmp/hourchd/config.yaml
./cmd/hourchd/hourchd serve --config /tmp/hourchd/config.yaml
curl -s localhost:8093/v1/healthz
```

## Recipes

`just test` (race detector), `just vet`, `just build`, `just image [tag]`,
`just push [tag]` (builds the image first; fails when `IMAGE_REGISTRY` is
empty), `just logs [host]` (follows the compose logs in `$LOGS_DIR/hourchd` on
`host` or `LOGS_HOST` over ssh; no defaults: it fails when either is unset). `just test` includes the end-to-end tests
(`internal/e2e`).

`just hello` runs the hello world test against a deployed hourchd, as a check
after a deploy. It needs a connected worker with the tag `tiny` and a submitter
key, found as for any workflow program. It runs a job on the tiny worker and
reads back its log and artifact. Then it requests a token, starts a throwaway
worker on this machine, replaces the token while that worker runs a job, and
removes the worker. `just test` runs the same test against an in-process
hourchd and also restarts that one during the job.

`just image` tags `$IMAGE_REGISTRY/hourchd:<tag>`, or a local-only
`hourchd:<tag>` when `IMAGE_REGISTRY` is empty. When `IMAGE_CA_CERT` names
an absolute PEM path, the recipe copies it to `cmd/hourchd/extra-ca/` for the
build (removed afterwards) and the image trusts it; otherwise the image
trusts the system CAs only.
