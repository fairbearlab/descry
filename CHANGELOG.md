# Changelog

All notable changes to this project are documented here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
Pre-1.0, the minor version carries breaking changes.

## [Unreleased]

### Fixed

- **Go toolchain: `go.mod` now requires go 1.26.12 (was 1.26.11).** go1.26.12
  carries the `net/http` fixes for GO-2026-7049 (CVE-2026-97053, HTTPS-proxy
  HTTP/2 connections pooled under the target's authority), GO-2026-7051
  (CVE-2026-97044, excessive CPU in IDNA processing) and GO-2026-7052
  (CVE-2026-97047, excessive CPU in `ReverseProxy` forwarding many trailers),
  which `govulncheck` reports as reachable from the HTTP check. `.tool-versions`
  and `tools/go.mod` move with it.

## [0.6.1] — 2026-11-10

### Fixed

- **Go toolchain: `go.mod` now requires go 1.26.11 (was 1.26.10), and the
  release binaries and image are rebuilt with it.** go1.26.11 carries the fix
  for GO-2026-6859 (CVE-2026-97054, `net/http`), which `govulncheck` reports
  against the v0.6.0 builds. The bug lets a client crash an HTTP/1 server
  whose handler is wrapped in `MaxBytesReader` or `MaxBytesHandler`; descry
  uses neither, so the `--listen` admin server was not exposed, but scanners
  flag the v0.6.0 binaries and image. `.tool-versions` and `tools/go.mod`
  move with it. No other change from 0.6.0.

## [0.6.0] — 2026-11-10

### Upgrading from 0.5.1

- **Before upgrading, compare `timeout` to observed cold-connection time on
  targets checked more often than 90s.** In 0.5.1 those targets ran on a warm
  pooled connection; from 0.6.0 every check pays DNS, TCP and TLS, so a target
  whose cold time is close to `timeout` starts failing with class `timeout`.
  From the descry host (each figure is seconds from the start of the request):

  ```
  curl -so /dev/null -w 'dns=%{time_namelookup} connect=%{time_connect} tls=%{time_appconnect} total=%{time_total}\n' https://example.com/
  ```

- **Re-check `concurrency`.** Every check now holds a worker for its full cold
  duration. Size it from the cold p99 as in
  [Sizing `concurrency`](docs/OPERATIONS.md#sizing-concurrency): at least
  `2 × N × p99 / interval`. The published runs, with the dial delayed 50ms or
  200ms on loopback, had zero skips at 44 targets every 60s with
  `concurrency` 1, and at 500 targets every 10s with `concurrency` 6 (50ms)
  and 21 (200ms); measure your own targets. Each check also leaves one
  `TIME_WAIT` socket (about `checks per second × 60` on Linux), so about 470
  checks per second to one destination address use up the default ephemeral
  port range; the symptom is `EADDRNOTAVAIL`, reported as a check that could
  not run.
- **To keep 0.5.1's pooled connections, opt back into reuse.** In the config
  file, at the top level:

  ```yaml
  connection_reuse: true
  ```

  In Go:

  ```go
  c := httpcheck.New(timeout, httpcheck.WithConnectionReuse())
  ```

- **Reuse does not restore 0.5.1 exactly.** In both modes the TCP dial and the
  TLS handshake are capped at the check `timeout` (0.5.1: 30s and 10s), the
  check returns `check.ErrNotRun` on local resource exhaustion, the error class
  no longer follows the URL's text, `descry_check_up` is removed after three
  not-runs in a row, and shutdown drops in-flight results. Reuse mode adds
  `extra.conn_reused` to every event that got a connection, and the CLI warns
  at startup that reuse is on.
- **A program draining `Results()` must handle `check.ErrNotRun`.** In 0.5.1
  the bundled HTTP check never returned an error; it now returns one wrapping
  `check.ErrNotRun` when this host runs out of a local resource. That is no
  verdict and not the target, so test for it before treating an error as a
  failure:

  ```go
  for res := range r.Results() {
      switch {
      case errors.Is(res.Err, check.ErrNotRun):
          // no verdict: this host, not the target; retries next interval
      case res.Err != nil:
          // a skip, a check error, or a publish failure
      }
  }
  ```

  The `descry` CLI already does this.
- **`descry_check_up` can be absent.** After three checks in a row that could
  not run, a target's `descry_check_up` series is removed, and the next
  completed run recreates it. While it is gone `DescryTargetDown` resolves even
  for a target that is really down, so treat an absent series as "no current
  evidence", not up, and load the new `DescryChecksNotRun` rule from
  `contrib/prometheus`.
- **Expect one missing sample per target at each rollout.** Shutdown drops
  in-flight checks instead of publishing `down` (see Fixed).
- **Rolling back.** Pin the image to `v0.5.1` (`newTag: v0.5.1` in
  `examples/kubernetes/kustomization.yaml`, or your own), or for an embedding
  program:

  ```
  go get github.com/fairbearlab/descry@v0.5.1
  ```

  Remove `connection_reuse` from the config file first, because 0.5.1 rejects
  unknown keys, and remove any use of `check.ErrNotRun`,
  `httpcheck.WithConnectionReuse` or `metrics.NotRunReason`, which 0.5.1 does
  not have.

### Added

- **`check.ErrNotRun`: a check can say it could not run.** A `Check` returns an
  error wrapping `check.ErrNotRun` when it could not run for a reason local to
  the prober (out of file descriptors or ephemeral ports, say), so it has no
  verdict. The metrics decorator records no verdict for it and counts it in
  the new `descry_checks_not_run_total{reason}` (`EMFILE`, `ENFILE`,
  `EADDRNOTAVAIL`, `ENOBUFS`, `ENOMEM`, `other`) and
  `descry_checks_not_run_last_timestamp_seconds`; `metrics.NotRunReason` gives
  the reason. The `descry` CLI prints a rate-limited `check not run:` line
  with the reason and an action instead of `check failed:`, and does not count
  it in `descry_runner_result_errors_total`.
- **The bundled HTTP check returns `check.ErrNotRun` when this host runs out of
  a local resource.** A request that fails at any stage (the dial, the DNS
  lookup, or a socket read or write) with `EMFILE`, `ENFILE`,
  `EADDRNOTAVAIL`, `ENOBUFS` or `ENOMEM` is no longer a `down` target: `Run`
  returns an error wrapping `check.ErrNotRun` and the `syscall.Errno`, with
  the text `check not run: <op>: <errno text>`, which never contains the URL.
  Before, `httpcheck.Check.Run` never returned an error; a program draining
  `Results()` should test `errors.Is(res.Err, check.ErrNotRun)` before
  treating an error as a failure. Exhaustion during lookup used to read as
  `dns_failure`.
- **`httpcheck.WithConnectionReuse()` and the top-level YAML key
  `connection_reuse: true`** keep connections open between checks, as 0.5.1
  did. Reuse-mode results carry `Extra["conn_reused"]` (bool): whether the
  check's last request hop ran on a pooled connection, omitted when that hop
  got no connection. The CLI logs `connection_reuse=<bool>` at startup and
  warns when it is on.
- `docs/OPERATIONS.md`: a verdict contract (what `up` and each `down` class
  observed and do not prove, the local causes descry cannot see), and
  cold-connection sizing for `concurrency` with measured runs and
  `TIME_WAIT` guidance. The README states the contract in one line.
- `checks/http/verdict_matrix_test.go`: the HTTP check's fault table, run in
  both connection modes. A standing rule in CONTRIBUTING.md, enforced by a
  test for the file's presence, requires a new check or transport change to
  add its fault cases there.
- `contrib/prometheus`: `DescryChecksNotRun` (warning, no wait) fires for 10
  minutes after a check could not run, with a runbook in
  `docs/OPERATIONS.md`.

### Changed

- **The HTTP check opens a fresh connection for every check and every
  redirect hop**, so `up` proves a new connection to the target can be made.
  Before, connections were reused within the 90s idle window, which could hide
  DNS, TCP, TLS and certificate changes behind a working pooled connection.
  Targets checked more often than every 90s now see a one-time rise in
  measured latency, which includes DNS, TCP and TLS on every check; targets
  checked less often already paid it. No `contrib/prometheus` rule reads
  latency, so no rule changes; re-baseline any latency threshold of your own,
  and re-check `concurrency` against the cold-connection check time. Each
  check also leaves a `TIME_WAIT` socket on the descry host. Embedders
  calling `httpcheck.New` get this with no code change;
  `httpcheck.WithConnectionReuse()` is the way back.
- **The HTTP check's TCP dial and TLS handshake are each capped at the check
  timeout**, in both modes (the handshake was a fixed 10s and the dial 30s).
  Go runs both on a context detached from the request's deadline, so a
  stalled handshake now releases its socket and goroutines when the check
  times out, and a handshake longer than 10s succeeds inside a longer
  timeout.
- **govulncheck moved out of the root module.** The `tool golang.org/x/vuln/cmd/govulncheck`
  directive now lives in a separate `tools/` module (`go tool -modfile=tools/go.mod
  govulncheck ./...`), so importers no longer inherit the scanner's dependency
  floor (it held `golang.org/x/sys` at v0.49.0; the root now requires v0.48.0).
- **`descry_check_up` is removed after three checks in a row that could not
  run**, and recreated by the next completed run, so verdict alerts do not
  keep firing on evidence nobody refreshed. `last_run` and the other
  per-target series keep their values, so `DescryChecksStale` still fires
  for a target that has completed a run. A URL that has never completed but
  shares its `url` label with one that has counts toward that label's streak.
- **Checks run on a context that `Runner.Run`'s context cancels.** It carries
  `Run`'s context values but not its deadline, and ends as
  `context.Canceled` whether `Run`'s context was cancelled or hit its
  deadline, so a run cut short at shutdown never reads as a timeout of the
  target.

### Fixed

- **`check.RedactURL` no longer prints passwords from misparsed URLs.**
  `url.Parse` accepts an opaque URL (`https:user:pass@host`) and a password
  with a literal `/`, `?` or `#` (`https://user:12/34@host/p`, where the
  authority ends early and the `@` lands in the path) without error and finds
  no userinfo, so `RedactURL` returned them as written and the password
  reached the `descry` startup warnings and its `check failed` / `check
  skipped` lines on stderr, and the engine's `skipping slot`, `publish failed`
  and `dropping results` log lines. It now applies the metrics `url` label's
  rule: a URL with any literal `@` beyond the userinfo delimiter prints as
  `<unparseable>`; a scheme-less `localhost:8080` still prints as written. A
  URL with a literal `@` in its path, query or fragment (`/users/@me`) now
  prints as `<unparseable>` in log lines too; escape it as `%40` to keep it
  readable. Events and metrics labels were never affected.
- **`checks/http`: the error class no longer follows the target URL's text.**
  The classifier's text fallback matched the whole error message, which
  includes the request URL, so a target such as `https://tls-gateway.example/`
  or `/api/timeout` could be counted under the wrong class. It now matches
  only the underlying cause, and a malformed status line, a malformed header
  line or an HTTP/2 GOAWAY, whose error text quotes what the target sent, is
  `unknown`. Some other response-parsing errors (a bad `Content-Length`,
  `Transfer-Encoding` or `Location` value, an invalid HTTP/2 header field)
  still quote target bytes and can still steer the class; the verdict is
  `down` either way. See TODOS.md.
- **Shutdown no longer publishes a false `down`.** A run that returns after
  `Run`'s context is done (cancelled or past its deadline) is dropped: no
  event and no `Result`. A run cut short by it records nothing in the
  metrics decorator either (which ignores any run whose context was
  cancelled); one that finished in the moment between `Run`'s context ending
  and its checks' context being cancelled is a real observation and may still
  be recorded. A rollout or drain used to publish one `down` event per
  target that was mid-check. Under `WithShutdownGrace`, only a run whose check
  returned before the cancel can still publish after `Run` returns.

## [0.5.1] — 2026-11-08

### Added

- `bin/env-check`: an optional contributor check of a checkout before you
  build in it (Go, golangci-lint and goreleaser pins against CI, local tool
  versions, a module cache that already has what the tests and the
  `govulncheck` tool need, and use of a git worktree). It wraps the shared `loops env-check` engine and is
  configured in `.loops/env-check.toml`; exit 3 means the engine is not
  installed and can be ignored. See CONTRIBUTING.md.

### Changed

- **Go toolchain: `go.mod` now requires go 1.26.10 (was 1.26.9).** go1.26.10
  carries the fix for GO-2026-6809 (`crypto/x509`), which `govulncheck`
  reports against 1.26.9 on the file sink's `Close` path. `.tool-versions`
  moves with it.

### Fixed

- **`checks/http`: a dead pooled HTTP/2 connection no longer fails a target for
  many minutes.** Before this release, descry could report a healthy site as
  down because of its own stale connection. A check's timeout reset only its own
  stream, so the connection
  stayed pooled and later checks reused it until the kernel gave up. Connections
  are now pinged after 15s without a received frame and closed if the ping goes
  unanswered for 15s, so a dead connection is replaced within 30s: at most one
  failed check at a 60s interval with a 10s timeout. Targets now receive HTTP/2
  PINGs, and a check interrupted by the eviction is usually class `unknown`, so
  `unknown` may appear briefly. This narrows the false failures and does not end
  them: a dead connection can still cost a check before it is replaced, and a
  connection that answers pings while its requests stall is not replaced. See
  "Reused connections and false failures" in docs/OPERATIONS.md.

## [0.5.0] — 2026-10-13

### Added

- **`metrics`: a Prometheus collector for programs that embed descry.**
  `metrics.New(opts)` builds a `Collector` on its own registry (descry_* series
  only, no Go or process collectors; serve it with
  `promhttp.HandlerFor(c.Registry(), ...)`). `c.Check(inner)` decorates a
  check so every run records per-target series (`descry_check_up`,
  `status_code`, `latency_seconds`, `last_run_timestamp_seconds`,
  `tls_expiry_timestamp_seconds`, `runs_total{status}`) and fleet series (a
  `duration_seconds` histogram up to 30s and `errors_total{class}` over a
  closed class set). Once the runner exists, `c.SetRunner(r)` backs the exact
  `descry_runner_skipped_slots_total` and `dropped_results_total` counters;
  `ObserveSkip`, `SetTargetCount` and `Options.ResultErrors` feed the
  best-effort triage series. The `url` label comes from `metrics.TargetLabel`,
  which keeps only scheme, host and path: userinfo, query and fragment are
  always dropped, and a URL it cannot render safely (including one with a
  stray literal `@`) becomes `<unparseable>`. Targets that differ only in
  dropped parts share one series set. `Options.DisablePerTarget` drops the
  per-target family (about seven series per target) for large fleets. Adds
  `github.com/prometheus/client_golang` v1.25.0 to the module; the engine
  packages do not import it, and CI now fails if they ever do (the engine set
  is every package except `metrics/` and `cmd/`, derived from `go list` for
  the linux, darwin and windows builds, so a new package is covered
  automatically).

- **`descry --listen host:port` serves `/metrics`, `/healthz` and `/readyz`.**
  Off by default; without it no port is opened and no collector is built.
  `/metrics` serves the collector's registry (at most 2 scrapes in flight, a
  third gets 503; 10s scrape timeout). `/healthz` is 200 whenever the server is
  serving. `/readyz` is 503 until the runner starts, 200 while it runs and 503
  from the first shutdown signal on; it does not wait for a first observation.
  At shutdown the run drains first, so a scrape still in flight sees every
  counter (there is no linger for a later one), then the admin server shuts
  down (5s, then forced with a WARN), then the sink is closed. A bind failure
  exits 1 before the sink is opened, an address that is not `host:port` (or
  whose port is empty, not a number or above 65535) exits 2, and an admin
  server error is printed at once, cancels the run and exits 1. A metrics
  collector that cannot be built also exits 1 before the sink is opened. The
  server bounds header reads (5s, about 8 KiB), whole-request reads (10s),
  response writes (30s) and open connections (64; more wait in the accept
  backlog), and keep-alives are off, so each connection serves one request.
  The endpoints are unauthenticated: bind them to loopback or a private
  interface.

- **`--metrics-per-target` (default `true`).** `false` drops the per-target
  `descry_check_*` series and keeps only the fleet-wide ones, for large fleets
  or targets that carry a secret in their path. Setting it without `--listen`
  logs a WARN, since it then has no effect.

- **Shared metrics labels are refused.** With `--listen` and per-target series
  on, two targets whose URLs render to the same metrics label (exact
  duplicates, URLs that differ only in userinfo, query, fragment or
  normalisation such as `https://h` and `https://h/`, or more than one
  `<unparseable>` URL) exit 2 with an error naming the label and the targets'
  config positions, never the URLs. Without
  `--listen`, or with `--metrics-per-target=false`, nothing changes: exact
  duplicates still get the startup warning.

- **`contrib/prometheus/`: alerting rules for the exported series.**
  `descry-rules.yaml` is a Prometheus Operator `PrometheusRule` with six
  alerts: `DescryProberAbsent`, `DescryTargetDown`, `DescryChecksStale` (a
  target whose last completed run is more than 15 minutes old, which catches a
  prober that is still scraped but no longer completing checks),
  `DescrySkipsClimbing` (the exact skipped-slots total, not the best-effort
  per-kind series), `DescryResultsDropped` (a dropped `Result` can hide a
  failed check or publish, and its diagnostics are lost) and
  `DescryPublishErrors`. A README covers applying them with the Operator (with
  a `PodMonitor` for the scrape) or extracting them with `yq '.spec'` for
  plain Prometheus, sizing the stale budget against your longest interval, a
  fleet-wide stale rule for `--metrics-per-target=false`, a scrape interval of
  1m or less, and what they do not catch: `DescryProberAbsent` fires only when
  no descry instance reports, so the README suggests `up` and `absent(up)`
  rules for per-instance coverage. They are covered by promtool unit tests in
  a new CI `rules` job (pinned `yq` and `promtool`, checked by sha256, with
  `--lint-fatal`), and Go tests in `metrics/` fail if a series named in the
  rules, or a label they read from it, is renamed or removed.

- **`examples/kubernetes/`: plain manifests that run descry in a cluster.** A
  Deployment (one replica with the `Recreate` strategy, so a rollout never
  runs two probers at once, `--listen=:9090`, a TCP liveness probe and an HTTP
  readiness probe on `/readyz`, Prometheus scrape annotations, a read-only
  root filesystem, a non-root, capability-free security context, no service
  account token, `GOMEMLIMIT` under the memory limit and no CPU limit, since
  throttling would inflate the measured latency), a ConfigMap with two example
  targets, and a kustomization that sets the image tag, so apply it with
  `kubectl apply -k`. An opt-in `networkpolicy.yaml`, outside the
  kustomization, limits the metrics port to the scraper and egress to DNS and
  ports 80 and 443 outside the special-purpose ranges (adapt it with the
  cluster's own Service and pod ranges where those are public, and for
  NodeLocal DNSCache). The kustomization pins the image tag `v0.5.0`, the
  first release that publishes it; the README also builds one locally with ko
  and walks through trying it on a kind cluster. It also notes
  the limits that matter in a cluster: the dial guard refuses in-cluster
  Services only where the Service range is private (kind, kubeadm, EKS; not
  GKE's default public range), it refuses ports other than 80 and 443, and the
  metrics port is unauthenticated. The new CI `manifests` job renders it with
  `kubectl kustomize` and validates it, and the NetworkPolicy, with
  `kubeconform -strict` (pinned binaries, checked by sha256, and schemas
  pinned to one commit).

- **Container image: `ghcr.io/fairbearlab/descry`, starting with this
  release.** The release workflow builds it with ko on a distroless static
  nonroot base (pinned by digest) for linux/amd64 and linux/arm64, with an
  SPDX SBOM and OCI labels. It is tagged with the release tag, `v` included,
  so it matches `newTag` in `examples/kubernetes/kustomization.yaml`; final
  releases also move `latest`. The CI `release-check` snapshot builds the
  image locally on every pull request without pushing it.

- **Signed releases.** The image (in the registry: its index and each
  per-platform manifest) and the checksums file (a `.sigstore.json` bundle on
  the release) are signed with cosign keyless signing from the release
  workflow's GitHub OIDC identity. README.md has the `cosign verify` and
  `cosign verify-blob` commands, pinned to `.github/workflows/release.yml` at
  the tag, and says to deploy the image by its verified digest.

### Changed

- **Breaking (behaviour), for consumers keyed on the event subject: the
  `descry` CLI's event `subject` and `data.final_url` drop userinfo, query and
  fragment.** Both are rendered as `scheme://host[:port]/path` (the metrics
  label rule, `metrics.TargetLabel`), or `<unparseable>` when the URL has no
  safe rendering; an empty `final_url` stays empty. Before, the subject was the
  raw target URL and `final_url` could carry the target's credentials and
  query (including through a relative redirect). An explicit `url` label on a
  target is still published verbatim as the subject. Targets that differ only
  in userinfo, query, fragment or normalisation now share a subject; `descry` warns once per shared subject at
  startup, and a `url` label tells them apart. The rendering also normalises,
  so subjects change even for URLs that carried no secret: a bare host gains
  a trailing `/` (`https://example.com` becomes `https://example.com/`), the
  path is re-escaped, the scheme is lower-cased and the fragment is dropped.
  A target whose subject renders as `<unparseable>` (and has no `url` label)
  gets a startup WARN that names its config position rather than its URL.
  `source` and `data.extra.body` are not rewritten.

- **`descry --version` prints the commit date, not the build time.** Release
  builds stamp the tagged commit's date, so a re-run of the release for the
  same tag builds identical binaries and image digests.

### Fixed

- **Release binaries no longer report a dirty build.** goreleaser's `dist/`
  output directory was not ignored by git, so Go stamped every release binary
  (v0.4.0's included) as built from a modified tree: `go version -m` showed
  the version with `+dirty` and `vcs.modified=true`. `dist/` is now ignored,
  and the CI `release-check` snapshot fails if its binary is stamped dirty.
  `descry --version` was never affected.

## [0.4.0] — 2026-10-11

### Added

- **`event.Encoder` / `event.NewEncoder(cfg)`: validate the event config once,
  encode many.** Like `regexp.MustCompile`, `NewEncoder` does the config work
  (default type, source/type validation) up front and returns
  `invalid cloudevent: ...` on a bad config; `Encode(obs)` then builds only the
  per-event fields and marshals the payload, with no per-event `Validate`. An
  `Encoder` is safe for concurrent use and each event owns its own context. A
  nil or zero `Encoder` returns an error from `Encode` rather than panicking.
  `runner.New` builds one at construction. Measured with a pre-built Encoder
  (darwin/arm64, go1.26.6, cloudevents/sdk-go v2.16.2): minimal event 8
  allocs/op and 488 B/op (was 13 and 800), full event 13 allocs/op and 688 B/op
  (was 18 and 1001); about 280-300 ns/op vs 480-550 minimal and 460-495 vs
  670-700 full (ns/op noisy, load average ~6.5). The `ToCloudEvent` wrapper
  builds an Encoder per call and is about 15-20% *slower* than before: 22 / 17
  allocs/op and 1641 / 1441 B/op full / minimal (was 18 / 13 and 1001 / 800,
  so +4 allocs and 64-80% more memory per call). Repeated callers should hold
  an `Encoder`. `Encode`'s 8 / 13 allocs/op also hold on linux/amd64.

- **`runner.WithShutdownGrace(d)` bounds `Run`'s shutdown wait.** By default
  `Run` still waits for in-flight runs without limit. With the option, if runs
  are still in flight `d` after the scheduler stops, `Run` logs a Warn with the
  count of workers still running and returns
  `errors.Join(ctx.Err(), runner.ErrShutdownTimeout)`. On that path `Results()`
  is **not** closed and a straggling run may still `Publish` after `Run`
  returns — see `docs/OPERATIONS.md` § Shutdown before closing a sink right
  after `Run`. `runner.New` gains a trailing `...runner.Option` parameter for
  it; existing calls compile unchanged (a program that stores `runner.New` as a
  function value of the old type does not).

### Changed

- **Breaking (behaviour): an invalid event config is now a startup error.**
  `runner.New` validates the event config once; if it is invalid, `Run` closes
  `Results()` and returns `runner: event config: ...` before any check starts,
  instead of every event failing with a `Result.Err`. The `descry` CLI checks
  the config before opening the sink, prints `error: invalid event config` and
  exits 2 like any other config error. `runner.New`'s signature is unchanged.
- The `descry` CLI now reports a non-cancellation error from `Run` on stderr
  and exits 1, instead of discarding it.
- **Breaking (behaviour): `event.ToCloudEvent` validates the config before the
  payload.** When both are bad, the config error is returned (previously the
  `set data` error could win), and every error return is a zero `Event`. Output
  for valid inputs is byte-identical apart from the id, enforced by an
  equivalence test against the previous implementation plus `FuzzToCloudEvent`,
  which now runs in the `perf` workflow.
- **Breaking (config): `config.Load` rejects an effective interval below 1ms**
  — a top-level `interval` or a `targets[].interval` override — with an error
  naming the floor, exported as `config.MinInterval`. Below that the scheduler
  spins on one core and drives `Skipped()`/`Dropped()` up at millions per
  second behind one rate-limited warning; no network probe needs it. Zero
  still means "inherit" and a negative per-target value is still its own
  error. `runner.New` is unchanged and accepts any positive interval: the floor
  is config/CLI policy.
- **Breaking (behaviour): `check.RedactURL` returns the fixed placeholder
  `<unparseable>` when the input does not parse**, instead of echoing input
  that may still carry credentials; log and diagnostic lines for a target URL
  that does not parse now show `<unparseable>` rather than the URL. The
  placeholder is a fixed point, so redacting twice is the same as redacting
  once.
- **Go toolchain: `go.mod` now requires go 1.26.9 (was 1.26.6).** go1.26.9
  carries the fixes for nine standard-library advisories (GO-2026-6603 through
  GO-2026-6617, in `net/http`, `net/textproto` and `crypto/tls`) that
  `govulncheck` reports against 1.26.6. Builders on an older patch release get
  the toolchain fetched automatically under `GOTOOLCHAIN=auto`; `.tool-versions`
  moves with it.

### Fixed

- The `descry` CLI exits 1 when the file sink's `Close` fails (the final flush
  or the file close itself), instead of printing the error and exiting 0.
- The `descry` CLI's `invalid event config` error prints the configured
  `source` through `check.RedactURL`, so userinfo in the source URI no longer
  lands on stderr.

## [0.3.0] — 2026-08-16

### Added

- **Per-target intervals.** `check.Target.Interval` sets a target's own cadence;
  zero means "use the runner's default interval". Config gained
  `targets[].interval` (a duration string) and `cmd/descry` wires it through.
  An unparseable or negative value is a `config.Load` error. This is the standard
  design for monitoring systems (Prometheus per-job `scrape_interval`, Blackbox
  Exporter, Uptime Kuma, Checkly all expose per-target cadence).
- **Skip observability.** Skipped slots are now reported on `Results()`, not just
  counted:
  - `runner.ErrSkipped` — the prior run had **started** and was still running:
    the check is slower than the target's interval.
  - `runner.ErrSkippedQueued` — the prior run was still **queued** behind a
    saturated worker pool: `concurrency` is too small. It wraps `ErrSkipped`, so
    `errors.Is(err, runner.ErrSkipped)` is true for both; test for
    `ErrSkippedQueued` first when classifying.
- `runner.Runner.Dropped() int64` — the count of `Result`s discarded because
  `Results()` was full (the consumer stopped draining). Mirrors `Skipped()`.
  Together they close the accounting identity: per target,
  `completed + ErrSkipped + ErrSkippedQueued == slots processed` while
  `Dropped() == 0`, and fleet-wide `+ dropped` otherwise (a dropped `Result`
  takes its target with it).
- `docs/OPERATIONS.md` — operator's guide: what each skip kind and counter means,
  how to size `concurrency` from `Σ p99 / interval`, first-fire delay, restart
  gap, the `interval < timeout` warning, and a triage table. Linked from the
  README.
- `cmd/descry` logs one startup warning per target whose effective interval is
  not longer than the check `timeout`, naming the target. Not a config error — a
  fast endpoint on a tight cadence is legitimate — but slow responses on that
  target will surface as `ErrSkipped`. It also warns once per URL that appears
  more than once (duplicates are independent targets to the runner), and now
  waits for the results drain to finish before exiting so the last buffered
  diagnostics reach stderr; a second Ctrl-C after the first terminates the
  process even if a check or sink ignores its context. Its per-skip stderr
  lines are rate-limited to one per target per interval (with the suppressed
  count on the next line), so a saturated fleet cannot stall the drain on a
  slow stderr; failures always print.
- `runner.New` caps `concurrency` at the number of targets (more workers than
  targets can never be busy at once). `Run` is single-use: a second call on the
  same `Runner` returns an error instead of panicking on the closed results
  channel.

### Changed

- **Scheduler rewritten: one goroutine + a fixed worker pool, replacing a ticker
  and a goroutine per target.** Scheduler-owned goroutines are now
  O(`concurrency`) regardless of target count (measured: 10,000 targets went from
  10,007 peak goroutines to 69), and start-lateness p99 dropped from ~3.1s to
  ~158µs at that scale.
- **Breaking (behavioral): the first check of each target now happens at a stable
  per-URL offset within its interval, not immediately at start.** Phase is
  `FNV-1a-64(url) mod interval`, anchored to the wall clock, which spreads a large
  fleet across the interval instead of stampeding, and keeps a target on the same
  slot across restarts. **Health gates should allow ≥ 1 interval — 2× is
  safer — before expecting a target's first result.**
- **Breaking (behavioral): a restart shorter than one interval loses at most one
  slot per target** (gap between two observations ≤ 2× interval). Slots inside
  downtime are not made up. Health gates that already allow ≥ 2× interval are
  unaffected.
- **Breaking: `runner.New` panics on a non-positive default interval.** It
  previously panicked later, inside `Run`, from `time.NewTicker`; the message now
  names the argument. `New`'s signature is unchanged.
- Consumers that count every errored `Result` as a lost observation now count
  skips too. That is correct — a skip *is* a lost observation — but a skip says
  nothing about the target's health. Classify with `errors.Is` before alarming.
- Per-skip logging moved from Warn to Debug. `Results()` is the signal; under
  saturation the log was a flood. The results-channel-full warning stays at Warn,
  rate-limited to once per default interval.
- A wall-clock step backward now re-anchors every stale entry in one pass and logs
  once at Info, bounding the stall to one interval plus at most the step size (one
  interval exactly when the step exceeds the longest interval; see
  `docs/OPERATIONS.md`). A forward step still yields one late run per target and
  an O(1) catch-up, never a skip flood.
- `sink.StdoutSink` buffers its writer internally. The
  "flushed before `Publish` returns" contract is unchanged; the write path is now
  allocation-free (`StdoutSink.Publish` 4 → 3 allocs/op, both sinks now at
  `MarshalJSON`'s own floor). `StdoutSink` now buffers through a `bufio.Writer`
  like `FileSink` (still flushed inside the lock before `Publish` returns), and
  both sinks reset the buffer after a failed write or flush so one transient
  error of the underlying writer no longer wedges the sink for good. A partial
  write leaves a torn fragment; the next successful record is preceded by a
  newline so the fragment is its own skippable line, and `FileSink` applies the
  same rule to a file it reopens whose last byte is not a newline. Lines larger
  than the buffer are written in one call so concurrent appenders cannot
  interleave between JSON and newline.
- `check.RedactURL` now also masks a bare username (the `https://<token>@host`
  shape, where the username is the secret); passwords are masked as before and
  the username kept.
- `config.Load` rejects a file with more than one YAML document (a stray `---`
  previously dropped every target after it silently).

**Unchanged.** `runner.New`'s signature, `Results()`, `Skipped()`, the publish
retry ladder, the `Check` and `EventSink` interfaces, and `EventSink`'s
durability contract ("flushed before `Publish` returns").

## [0.2.1] — 2026-08-14

### Changed

- Dependency bumps: `github.com/oklog/ulid/v2`, `goreleaser/goreleaser-action`,
  `actions/setup-go`, `actions/checkout`.

## [0.2.0] — 2026-08-14

### Added

- Lint, vulnerability-scanning, and coverage hygiene in CI; security policy,
  contributing guide, badges, and Dependabot.

## [0.1.2] — 2026-08-07

### Added

- `httpcheck.WithUserAgent` functional option, seam-boundary docs, and repo
  hygiene for the public release. `WithUserAgent("")` or omitting the option
  leaves net/http's stdlib User-Agent in place — the engine never impersonates a
  browser unless the caller opts in.

## [0.1.1] — 2026-06-05

### Added

- `httpcheck.WithUserAgent` functional option.

## [0.1.0] — 2026-06-03

Initial release: `Check` → `Observation` → CloudEvents 1.0 → `EventSink`
(stdout and append-only file), a bounded worker pool with per-check timeouts, the
two-layer SSRF guard, and the YAML-configured `descry` binary.

<!-- Entries for 0.1.0–0.2.1 were reconstructed from git history when this file
     was added in 0.3.0; the GitHub release notes are authoritative for those tags. -->

[Unreleased]: https://github.com/fairbearlab/descry/compare/v0.6.1...HEAD
[0.6.1]: https://github.com/fairbearlab/descry/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/fairbearlab/descry/compare/v0.5.1...v0.6.0
[0.5.1]: https://github.com/fairbearlab/descry/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/fairbearlab/descry/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/fairbearlab/descry/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/fairbearlab/descry/compare/v0.2.1...v0.3.0
[0.2.1]: https://github.com/fairbearlab/descry/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/fairbearlab/descry/compare/v0.1.2...v0.2.0
[0.1.2]: https://github.com/fairbearlab/descry/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/fairbearlab/descry/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/fairbearlab/descry/releases/tag/v0.1.0
