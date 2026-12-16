# Work log

Append-only history of what shipped from `ROADMAP.md`. FOREMAN appends
an entry per landed step or tranche. Newest at the bottom. Corrections
are appended, never edited in; a hook refuses rewrites.

```
## YYYY-MM-DD — <step id and title>

- What shipped
- Commits: <shas>
```

---

## 2026-11-19 — initial import

- hourchd (`daemon`), the worker (`worker`), the workflow library (`flow`), the generated client (`api`) and the
  worker protocol types (`protocol`), their OpenAPI spec, worker-protocol schema and design doc imported as five Go
  modules under `github.com/resurgentech/hourch/`, joined by a committed `go.work`; each module tagged
  `<dir>/v0.1.0`. orch process files seeded.
- Commits: the initial commit.

## 2026-11-19 — A7a hourchd UI: path prefix

- `ui.path_prefix` (default `""`): with `/p` the web UI is served under `/p/ui/...` and `/`, `/p`, `/p/` redirect to
  `/p/ui/runs`; every page link, the script's event stream, the log stream, the in-process API forwards and the
  POST redirects carry the prefix. Must start with `/`, no trailing `/`, no `..`. Empty prefix: every URL as before.
  The `/v1` API is not prefixed. Example config, DESIGN doc and daemon README updated.
- Commits: the commit "A7a: hourchd UI path prefix (ui.path_prefix)".

## 2026-11-19 — A7b hourchd UI: proxy identity

- `ui.auth` (`htpasswd`, the default, or `proxy`) and `ui.proxy.secret_file`, `ui.proxy.secret_header`,
  `ui.proxy.user_header` (all required in proxy mode, no defaults). In proxy mode a UI request is accepted only when
  the secret header (exactly once) equals a line of the secret file (constant-time, every line) and the user header
  (exactly once) matches `^[A-Za-z0-9_.@-]{1,64}$`; otherwise 401 with no `WWW-Authenticate`. No basic auth in that
  mode. The caller is `ui:<user>` (retry, logs, `AsUIUser` on the in-process API calls); the proxy headers are
  removed before those calls. A group- or other-readable secret file fails startup and `check-config`. `sameOrigin`
  and `/v1` unchanged; with `ui.auth` unset htpasswd works as before. Example config, DESIGN doc, daemon README.
- Release: `daemon/v0.2.0` (A7a + A7b) to be tagged after review; no intra-repo require moves.
- Commits: the commit "A7b: hourchd UI proxy identity (ui.auth: proxy)".

## 2026-11-19 — A7 alignment: UI prefix and proxy settings match the shared contract

- `ui.proxy.*` set while `ui.auth` is htpasswd is now a config error naming the key; secret file skips `#` lines,
  needs each secret >= 16 characters, and is refused with any group/other bit (`mode & 0077`); `ui.path_prefix`
  segments may hold only `A-Z a-z 0-9 . _ ~ -`; an unprefixed page has no `data-base` (byte-for-byte as before);
  `check-config` prints `config ok ui=proxy` in proxy mode. Docs and example updated. Release still `daemon/v0.2.0`.

## 2026-11-19 — B6 hourchd: key-request discovery

- Spec first: `GET /v1/key-request` (no authentication, operationId `getKeyRequestDiscovery`, tag `key-request`) and
  the `KeyRequestDiscovery` schema (`{"request_url": <absolute http(s) URL>}`) in `specs/openapi/hourchd.yml`
  (spec version 0.2.0); the api client regenerated. `specs/fixtures/keyrequest/discovery.json` and
  `discovery-none.json` hold the two exchanges; the api tests check the spec's example against them and the daemon
  tests check hourchd's answers.
- hourchd: optional `personal_keys.request_url` (default `""`). Set: the route answers `200 {"request_url": ...}`;
  unset: `404` (`not_found` Error body) and nothing else changes. Must be an absolute `http`/`https` URL with a host,
  else startup and `check-config` fail naming the key. Example config, DESIGN doc ("Key-request discovery") and
  daemon README updated.
- `daemon` and `flow` require `api v0.2.0`; the `go.work` replace moved with them. go.sum lines for the untagged
  `api v0.2.0` came from a local file proxy built with `zip.CreateFromVCS` from the commit below.
- Release (after review): `api/v0.2.0`, then `daemon/v0.3.0`, both on the second commit below; no follow-up commit.
- Commits: "B6: hourchd key-request discovery (GET /v1/key-request)" and "B6: go.sum for api v0.2.0; log".
- Commits: the commit "A7: align UI prefix and proxy settings with the shared contract".

## 2026-11-19 — B6 alignment: request URL rule and check-config line match the shared contract

- `personal_keys.request_url` must also have no user info and no fragment (scheme still case-insensitive, value
  still served exactly as written); a refused value with user info is not echoed in the error. When the setting is
  set, `check-config` appends ` key_request=on` (after ` ui=proxy`); unset, its output is unchanged. Example config,
  DESIGN doc and daemon README updated. `api` unchanged. Release unchanged: `api/v0.2.0`, then `daemon/v0.3.0`, now
  both on this commit.
- Correction to the log: the B6 entry above was inserted inside the "A7 alignment" entry, so the last line above it
  ("Commits: the commit \"A7: align UI prefix and proxy settings with the shared contract\"") belongs to that A7
  alignment entry, not to B6.
- Commits: the commit "B6: align request_url rule and check-config line with the shared contract".

## 2026-11-19 — B7 hourchd: key list source

- Spec first: the shared `PersonalKeysStatus` schema and an optional `personal_keys` on `GET /v1/stats` (present
  only when the key list is on); spec version 0.3.0; api client regenerated. The `last_error` description is
  double-quoted: unquoted, its commas end the value inside the YAML flow mapping and the spec does not validate.
- hourchd: `personal_keys.url`, `token_file`, `cache_file` (required with `url`, no default), `refresh` (1m),
  `refresh_on_miss` (5s), `allow_insecure_http` (false), through `github.com/resurgentech/keyclient` `keylist`. A
  sub-key written while `url` is `""` is a config error. Bearer order: `tokens_file`, then `hjt_` job tokens (never
  the list), then the list, only on routes a submitter may call; only role `submitter` is accepted, and an entry
  that clashes with a local token by name or SHA-256 is skipped. Worker and job-only routes never consult the list.
  `check-config` builds the source without starting it and appends ` key_list=on` (and
  ` key_list_insecure_http=on`); `serve` starts it before the listener and logs one line. `GET /v1/healthz`
  unchanged. Without `url`, nothing changes. Tests named after the keyclient STATES rows (K-1, K-10, K-5/K-8, R-2,
  R-7), plus revoke, local-token collision, unknown role, worker routes and job tokens, insecure http, stats.
  Example config, DESIGN doc ("Key list") and daemon README updated.
- `daemon` requires `api v0.3.0` and `keyclient v0.1.1`; the `go.work` api replace moved to v0.3.0. `flow` stays on
  `api v0.2.0`. go.sum lines for the untagged `api v0.3.0` came from a local file proxy built with
  `zip.CreateFromVCS` from the first commit below (api unchanged after it); `GOWORK=off go mod tidy` leaves every
  module clean.
- Release (after review): `api/v0.3.0`, then `daemon/v0.4.0`, both on the commit that carries this entry.
- Commits: "B7: PersonalKeysStatus on /v1/stats (spec, api)", "B7: hourchd key list source (personal_keys.url)"
  and "B7: log".

## 2026-11-19 — B7 alignment: start log age in whole seconds; durations with a unit

- The start line `personal_keys: list origin=<origin> entries=<n> age=<age>` gives the age rounded to whole
  seconds, `0s` when origin is `none`. hourchd already refuses a bare number as a duration (`refresh_on_miss: 0`
  is a decode error; `0s` turns refresh on miss off), now pinned by a test; the example config, README and DESIGN
  doc write durations with a unit. `api` unchanged.
- Release: `api/v0.3.0` stays as planned (api unchanged); `daemon/v0.4.0` moves to this commit.
- Commits: the commit "B7: start log age in whole seconds; durations with a unit".

## 2026-11-19 — B7 fix: a malformed tokens file never echoes a token

- `LoadTokens` (used by `serve` and `check-config`) returned `tokens file <path>: <yaml error>`, and yaml.v3 quotes
  the offending value in backticks: a file holding only a bare token printed its first characters, and a value
  tagged `!!int` printed the whole token. Every backtick-quoted span of that error is now replaced with
  `` `<redacted>` ``, as in the sibling daemons; the `tokens file <path>:` context is kept. The rest of the loader
  prints names, paths and modes only. Test: `TestLoadTokensNeverEchoesAToken` (bare token, `!!int` value, a list
  instead of a map, a syntax error; through the loader and through `check-config`'s `app.Check`). `api` unchanged.
- Release: `api/v0.3.0` stays as planned; `daemon/v0.4.0` moves to this commit.
- Commits: the commit "B7: a malformed tokens file never echoes a token".

## 2026-11-20 — B10: flow requests a key on first use

- `NewClientFromEnv`, with neither `HOURCHD_TOKEN` nor a token in the token file (missing or empty), runs
  keyclient's `request.Ensure` for the token file, role `submitter`, tool `hourchflow/<module version>`, name hint
  `$USER@<short host>`. New `HOURCHD_KEY_REQUEST_URL` (`EnvHourchdKeyRequestURL`) overrides the request URL;
  otherwise hourchd's `GET /v1/key-request` is asked. With no provider the "no token" errors are unchanged.
- Stderr a terminal: `Wait: true`, the notice on one line to stderr, the client returned. Otherwise `Wait: false`
  and an error wrapping `*request.ErrPending` whose text is the notice, a new line, then
  `key request pending; run this again after approving`; the next run collects the key. `ErrBusy`, denied,
  expired, consumed and provider errors are worded as the shared tool rules and wrap keyclient's errors. It never
  exits and never opens the approval address. With a token, nothing changes.
- A client built right after a fresh key (`Result.Name != ""`) retries its first call once, 5 s after a `401`,
  through a wrapper of the client's doer that is active for that call only; the wait ends with the request's
  context. A body without `GetBody` (the streamed context upload) is not retried.
- Tests named after keyclient STATES rows (T-1, T-7, T-10/T-16, T-15, T-17, T-22, L-13..L-16, T-8) against
  `keyclienttest`'s provider, plus the retry's rules. README section "Requesting a key on first use".
- `flow` requires `keyclient v0.1.1` (standard library only) and stays on `api v0.2.0`; `GOWORK=off go mod tidy`
  leaves it clean; `go.work` unchanged.
- Release (after review): `flow/v0.2.0`, on the commit that carries this entry.
- Commits: "B10: flow requests a key on first use" and "B10: log".

## 2026-11-20 — B10 follow-up: preflight for a fresh key; name hint without $USER

- The usual first call of a run is the streamed context upload, which cannot be replayed, so the retry wrapped
  around the caller's first call could not cover it. The doer wrapper is removed. When `NewClientFromEnv` has just
  received a key (`Result.Name != ""`) it sends one `GET /v1/stats` (submitter route, read-only, small reply; a
  pulled key's miss triggers hourchd's refresh there) before returning the client, and once more 5 s later if
  that gets `401`. Bounded to 20 s in all, outcome ignored, the client returned either way; the caller's calls are
  never retried. With a token already present nothing extra is sent (pinned by a request-counting test).
- The key request's name hint is the short host alone when `$USER` is empty (keyclient requires one).
- Tests: `TestFreshKeyStreamedUploadFirstSucceeds` (upload as the first call, daemon accepting the key only after
  one refusal), the preflight's once / only-on-401 / bounded / caller's-client rules, `TestNameHintWithoutUser`.
  README updated. `go.mod` unchanged.
- Release (after review): `flow/v0.2.0` moves to the commit that carries this entry.
- Commits: "B10: preflight GET /v1/stats for a fresh key; name hint without $USER" and "B10: log the follow-up".

## 2026-12-16 — WK1 The docs and the log say the key list holds SHA-512 hashes

- Commit 9fa4020 (after `daemon/v0.4.0`, never logged) moved the daemon to keyclient v0.2.0, whose key list entries
  carry `sha512`. An entry that clashes with a local token is found by name or SHA-512. Bearer lookup of
  `tokens_file` stays SHA-256.
- **Before this daemon is deployed the key provider must serve `sha512` entries.** A list that still carries `sha256`
  is refused as a bad body, so personal keys would stop working.
- DESIGN ("Key list") and `config.yaml.example` (`personal_keys.url`) now say SHA-512.
- Gate: the `.orch.json` gate green on the whole tranche.
- Commits: 9fa4020 and "WK: a worker token can be requested from hourchd".
- Report: docs/reports/2026-12-16-WK1-keylist-sha512-docs.md

## 2026-12-16 — WK2 A worker whose token hash is in the database can connect

- Migration 3 adds `worker_tokens` (worker id, SHA-256 of the token, when, who asked). Tokens hourchd makes are `hwt_`
  and 32 random bytes in hex. Bearer order: `tokens_file`, `hjt_`, `hwt_`, key list; an `hwt_` token never reaches the
  key list.
- The file wins a clash: at start hourchd deletes each stored entry whose worker id, or whose token, is in
  `tokens_file`, logs one warning per entry with the worker id, and starts. `check-config` is unchanged.
- The SQLite backups hold the hashes: restoring one brings back tokens removed or replaced since.
- Gate: the `.orch.json` gate green on the whole tranche.
- Commits: "WK: a worker token can be requested from hourchd".
- Report: docs/reports/2026-12-16-WK2-worker-token-lookup.md

## 2026-12-16 — WK3 A worker's token can be requested, replaced and removed over the API

- `POST /v1/workers/{id}/token` (201 with the token, once; `?replace=true` replaces) and `DELETE /v1/workers/{id}` (204),
  for any submitter caller, without a restart. New 409 codes `worker_exists` and `worker_in_file`; spec version 0.4.0.
- Replacing or removing closes the worker's connection. A removal is a `worker` event with `removed: true`, and the
  worker no longer counts when a submission is checked. Each success writes an `events` row naming the caller.
- An added worker can claim any tags and is sent the secrets of its jobs; revoking a submitter does not revoke the
  worker tokens it requested (DESIGN, Security).
- Gate: the `.orch.json` gate green on the whole tranche.
- Commits: "WK: a worker token can be requested from hourchd".
- Report: docs/reports/2026-12-16-WK3-worker-token-api.md

## 2026-12-16 — WK4 A worker's token can be requested, replaced and removed on the Workers page

- The Workers page has a form that requests or replaces a token, and a Remove button on each listed worker that is not in
  `tokens_file`. The token is shown once, in the answer to the POST, never in a URL.
- The page's header shows the number of connected workers instead of a raw Go value.
- Gate: the `.orch.json` gate green on the whole tranche.
- Commits: "WK: a worker token can be requested from hourchd".
- Report: docs/reports/2026-12-16-WK4-worker-token-ui.md

## 2026-12-16 — WK5 A worker's token can be requested, replaced and removed from a command line

- `hourchd worker-token request [--replace] --out FILE ID` and `hourchd worker-token remove ID`: clients of the API that
  take the URL and key as workflow programs do. The token goes only to FILE (0600), which is made before the request.
- `daemon` requires `flow v0.2.0` and the `go.work` replace moved with it. `GOWORK=off` builds of `daemon` fail until
  `api v0.4.0` is published and required.
- Gate: the `.orch.json` gate green on the whole tranche.
- Commits: "WK: a worker token can be requested from hourchd".
- Report: docs/reports/2026-12-16-WK5-worker-token-command.md

## 2026-12-16 — XO Worker tokens: `hourchd workers`, a guide, an e2e test race

- `hourchd workers [--json]` lists connected and recently seen workers (`GET /v1/workers`), so that a script or agent can
  check that its worker connected. URL and key are found as for `worker-token`.
- `daemon/README.md` has "Adding a worker": request, set up, start, check, replace and remove, by UI and by command
  line. The worker README links to it.
- The e2e helper `waitShared` could read a job's file before its content was written; "cancel a running job" then sent an
  empty job id and got a 404. It now waits for content.
- Tests: three added for `hourchd workers`, red then green. None for the helper.
- Commits: "hourchd workers, a guide to adding a worker, and an e2e test race".

## 2026-12-16 — XO flow: a refused personal key is replaced

- `NewClientFromEnv` checks a key from the token file with `GET /v1/stats`. A 401 is checked once more 5 s later; a second
  401 moves the file to `<path>.refused` and requests a new key. Any other failure is returned and the file stays.
  `HOURCHD_TOKEN` is not checked.
- The check came from the SHA-512 key change of 2026-12-08 (keyclient v0.2.1, `Options.Accept`), left uncommitted until
  now. The second check was added in review: hourchd can refuse a good key it has not pulled yet.
- A client now can't be built from a token file while hourchd is down or answers 5xx.
- Tests: one added for the second check, red then green. Gate: the `.orch.json` gate green.
- Commits: "flow: a refused personal key is replaced".

## 2026-12-16 — FR1 Waiting on a run and following a log survive a 5xx answer

- `Wait`: once its first read of the run has succeeded, a 5xx or a network error on a later read moves it to polling
  instead of ending it.
- `StreamLog`: a 5xx is retried like a network error, resuming where it stopped. Both give up after a minute without a
  connection (before: about 2 s for a network error, at once for a 5xx); the error wraps the last cause.
- A 4xx answer and the end of the caller's context still end both at once.
- Gate: the `.orch.json` gate green; `TestEndToEnd` passed 20 times in a row.
- Commits: "FR: flow rides out an hourchd restart".
- Report: docs/reports/2026-12-16-FR1-flow-rides-out-5xx.md

## 2026-12-16 — Correction to 2026-12-16 FR1

- "Both give up after a minute" means both kinds of failure in `StreamLog`. `Wait` goes on polling until the caller's
  context ends.

## 2026-12-16 — WR1 A worker that hourchd refuses reads its token file again

- After a 401 the worker looks at its `token_file` about once a second and reconnects with the new token; no restart. A
  transfer that gets a 401 waits for the new token, at most the lease, instead of failing the job.
- A busy worker keeps its job if the new token is in the file before the lease runs out (45 s by default).
- A missing, empty, readable-by-others or malformed file is logged and the old token kept. Checks at start are unchanged.
- Artifact uploads send `Expect: 100-continue`, so a refusal is not lost in a connection reset.
- Gate: the `.orch.json` gate green.
- Commits: "WR: a worker picks up a new token without a restart". Report: docs/reports/2026-12-16-WR1-worker-rereads-token.md

## 2026-12-16 — WK6 The api, flow, worker and daemon releases are out

- Tags `api/v0.4.0`, `flow/v0.4.0` and `worker/v0.2.0` on 81bab0d; `daemon/v0.5.0` on this entry's commit. `flow` and
  `worker` joined the release because FR1 and WR1 changed them.
- `daemon` requires the three new versions and keyclient v0.2.1; the `go.work` replaces moved with them. `GOWORK=off`
  builds of `daemon` work again.
- Images `hourchd:v0.5.0` and `hourch-worker:v0.2.0` are built from the tagged commit, after this entry.
- Update the workers before hourchd, or with it: the new token page says a replaced token needs no restart.
- Gate: the `.orch.json` gate green.
- Commits: "daemon: require api v0.4.0, flow v0.4.0 and worker v0.2.0".

## 2026-12-16 — XO A hello world end-to-end test, also for a deployed hourchd

- `TestHelloWorld` (`daemon/internal/e2e`): a job on a tiny worker, then a throwaway `hourch-worker` that joins with a
  requested token, has it replaced during a job, rides out an hourchd restart, and is removed. Part of the gate.
- `just hello` in `daemon` runs the same against a deployed hourchd, without the restart.
- Checked by breaking the code: with the token re-read or `StreamLog`'s 5xx retry turned off, the test fails.
- Gate: the `.orch.json` gate green.
- Commits: "e2e: a hello world test, also for a deployed hourchd".
