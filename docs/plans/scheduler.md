# Scheduler Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A `scheduler` binary that publishes one fetch job to the `FETCH` stream for every feed that is due.

**Architecture:** The schedule is a Valkey sorted set of feed IDs scored by next fetch time. Every second the service aligns it with `feeds.yaml`, publishes the due feeds, then pushes each one 600 s ahead. NATS keeps at most one pending job per feed.

**Tech Stack:** Go 1.27, `nats.go` (jetstream), `rueidis`, `zap`, `pflag` + `viper`, Prometheus client, `go.yaml.in/yaml/v3`, `golang.org/x/net/publicsuffix`, `testify`, `testcontainers-go`.

**Spec:** [README.md](../../README.md), rules in [AGENTS.md](../../AGENTS.md).

## Global Constraints

- Module `github.com/MrColorado/news-search`, `go 1.27.0`.
- Layers: `domain` is pure; `repository` makes no business decision; `service` depends only on interfaces it declares. Constructors accept interfaces and return concrete types.
- Tests under `repository/` use real components from `internal/testutil`; tests under `service/` use hand-written fakes. Tests use `t.Context()`.
- Table tests first; one test per behaviour, none that checks what another already covers.
- Every outbound call has a context with a deadline.
- "Not found" and other expected outcomes are sentinel errors.
- Repeating actions use `time.NewTicker`; the action runs once before the loop.
- Lease `600 * time.Second`, tick `time.Second`, default fetch interval `5 * time.Minute`.
- The partition count is a setting, `--partition-count` / `PARTITION_COUNT` (default 64), read in `main` and passed to the services of the scheduler and the fetcher. Its default is declared once, in `internal/config`.
- Stream `FETCH`: subjects `fetch.>`, one subject per feed `fetch.<partition>.<feedID>`, work queue, file storage, `MaxMsgsPerSubject: 1`, `DiscardNew`, `DiscardNewPerSubject`.
- Metrics are prefixed with the service name (`scheduler_`) through their `Namespace`.
- `repository` and `service` are flat packages, without sub-packages. `repository` has one file and one type per technology (`Valkey`, `NATS`). Each has a `metrics.go` with its metrics as package variables and an `InitMetrics(namespace string)` that builds them with `promauto`: `Namespace`, a `Subsystem`, a `Name`. Each `main` declares its namespace as a constant and calls both once. A metric only one binary uses is a `Vec`, even without labels, so the others do not expose it at zero.
- Every task ends with `make test` and `make lint` passing.

## Review Focus

1. Valkey loses its data while the scheduler runs: the feeds must come back without a restart (Task 5, `TestTick`).
2. A typo in `feeds.yaml` (`langue:` for `lang:`) or an empty list: the scheduler refuses to start (Task 2).
3. A full `FETCH` stream returns the same NATS error code as a pending job: it must be an error, not "already pending" (Task 4).
4. NATS unreachable: feeds stay due, the tick logs and the process keeps running (Task 5, `TestTick`).
5. `SIGTERM` during a tick: the process exits cleanly (Task 6).

---

### Task 1: Domain feed

**Files:**
- Create: `domain/feed.go`, `domain/errors.go`
- Test: `domain/feed_test.go`

**Interfaces:**
- Produces:

```go
type Feed struct {
    ID       string
    Name     string
    URL      string
    Lang     Language
    Interval time.Duration
    SiteID   uint32 // FNV-1a 32 of the registrable domain
}

type Language string // LanguageEN = "en", LanguageFR = "fr"

func NewFeed(name string, rawURL string, lang Language, interval time.Duration) (Feed, error)

var ErrJobPending = errors.New("a job is already pending for this feed")
```

- [ ] **Step 1: Write the failing tests**

`TestNewFeed`, one table:

| Case | Input | Expected |
|---|---|---|
| defaults | `https://www.lemonde.fr/rss/une.xml`, `fr`, interval 0 | ID `25c31057212aad17`, interval 5 min, `SiteID` of `lemonde.fr` |
| registrable domain | `https://feeds.leparisien.fr/leparisien/rss` | `SiteID` of `leparisien.fr` |
| rejected | empty name; `ftp://example.com/rss`; `not a url`; `http://localhost/rss`; language `de`; negative interval | error |

- [ ] **Step 2: Run** `go test ./domain/...` — expected: FAIL, undefined symbols.
- [ ] **Step 3: Implement.** ID: first 16 hex characters of SHA-256 of the URL. Partition: `SiteID`: FNV-1a 32 (`hash/fnv`) of the registrable domain (`publicsuffix.EffectiveTLDPlusOne` of the lowercased hostname).
- [ ] **Step 4: Run** `go test ./domain/...` — expected: PASS.
- [ ] **Step 5: Commit** — `feat: add feed domain model`

### Task 2: Feed list repository

**Files:**
- Create: `repository/feeds.go`
- Test: `repository/feeds_test.go`

**Interfaces:**
- Consumes: `domain.NewFeed`.
- Produces: `func LoadFeeds(path string) ([]domain.Feed, error)`

The file format is the current `feeds.yaml`, plus an optional `interval` per feed (`10m`).

- [ ] **Step 1: Write the failing test** `TestLoadFeeds`, one table of file contents written to `t.TempDir()`: two valid feeds, one with `interval: 10m` (expected `Name`, `Lang`, `Interval`); rejected: unknown field `langue`, empty list, same URL twice, invalid feed (the error names it); missing file. One more row loads `../feeds.yaml`.
- [ ] **Step 2: Run** `go test ./repository/` — expected: FAIL.
- [ ] **Step 3: Implement** with a yaml decoder set to `KnownFields(true)`.
- [ ] **Step 4: Run** the tests — expected: PASS.
- [ ] **Step 5: Commit** — `feat: load the feed list`

### Task 3: Valkey schedule repository

**Files:**
- Create: `internal/testutil/valkey.go`, `repository/valkey.go`, `repository/metrics.go`
- Test: `repository/valkey_test.go`

**Interfaces:**
- Produces:

```go
// internal/testutil
func Valkey(t *testing.T) rueidis.Client // empty database, container shared by the package

// repository
func InitMetrics(namespace string)
func NewValkey(client rueidis.Client) *Valkey
func (v *Valkey) SyncSchedule(ctx context.Context, feedIDs []string, now time.Time) error
func (v *Valkey) DueFeeds(ctx context.Context, now time.Time) ([]string, error)
func (v *Valkey) PostponeFeed(ctx context.Context, feedID string, until time.Time) error
```

Key `schedule`, score in Unix milliseconds. `SyncSchedule` adds missing IDs as due at `now` (`ZADD NX`), removes unknown ones, and leaves existing scores untouched. `Postpone` never creates a member (`ZADD XX`).

Metric: histogram `<namespace>_valkey_response_time_seconds{operation="sync_schedule|due_feeds|postpone_feed", result="ok|error"}`.

- [ ] **Step 1: Write the failing test** `TestValkeySchedule`, one scenario against a real Valkey:
  1. `SyncSchedule([a b])` at `now`: `DueFeeds(now)` returns `a` and `b`.
  2. `PostponeFeed(a, now+1h)`, `PostponeFeed(x, now)`, `SyncSchedule([a c])`: `DueFeeds(now)` returns only `c`, `DueFeeds(now+1h)` returns `a` and `c`.
  3. The gathered registry holds `<namespace>_valkey_response_time_seconds` with `operation="due_feeds", result="ok"`.
- [ ] **Step 2: Run** `go test ./repository/` (Docker running) — expected: FAIL.
- [ ] **Step 3: Implement.** The client is built with `DisableCache: true`. The testutil container runs `valkey/valkey:9-alpine` and is flushed for each test.
- [ ] **Step 4: Run** the tests — expected: PASS.
- [ ] **Step 5: Commit** — `feat: add the Valkey feed schedule`

### Task 4: NATS job publisher

**Files:**
- Create: `internal/testutil/nats.go`, `repository/nats.go`
- Test: `repository/nats_test.go`
- Modify: `README.md` (Scheduling section)

**Interfaces:**
- Consumes: `domain.Feed`, `domain.ErrJobPending`.
- Produces:

```go
// internal/testutil
func JetStream(t *testing.T) jetstream.JetStream // embedded server, store in t.TempDir()

// repository, with its metric added to metrics.go
func NewNATS(js jetstream.JetStream) *NATS
func (n *NATS) EnsureFetchStream(ctx context.Context) error
func (n *NATS) PublishFetchJob(ctx context.Context, feed domain.Feed, partition int) error
```

The job is self-contained, so fetchers never read `feeds.yaml`:

```json
{"feed_id":"25c31057212aad17","name":"Le Monde","url":"https://www.lemonde.fr/rss/une.xml","lang":"fr","interval_seconds":300}
```

`Publish` returns `domain.ErrJobPending` only when the API error has `ErrorCode == 10077` **and** `Description == "maximum messages per subject exceeded"`.

Metric: histogram `<namespace>_nats_response_time_seconds{operation="ensure_fetch_stream|publish_fetch_job", result="ok|already_pending|error"}`.

- [ ] **Step 1: Write the failing test** `TestNATSFetchJobs`, one scenario on an embedded server:
  1. `Publish`: the message is on `fetch.59.25c31057212aad17` with the JSON above.
  2. `Publish` again returns `ErrJobPending`, also once the message is delivered and unacked; after `DoubleAck`, `Publish` succeeds.
  3. `EnsureFetchStream` again keeps the pending message.
  4. With the stream reconfigured with `MaxMsgs: 1`, publishing another feed returns an error that is not `ErrJobPending`.
- [ ] **Step 2: Run** `go test ./repository/` — expected: FAIL.
- [ ] **Step 3: Implement** with `CreateOrUpdateStream` and the configuration in Global Constraints.
- [ ] **Step 4: Run** the tests — expected: PASS.
- [ ] **Step 5: Update the README**: NATS keeps one pending job per feed; when a job is already pending, the scheduler pushes the feed 600 s ahead as if it had published; the fetcher sets the real time when done.
- [ ] **Step 6: Commit** — `feat: publish fetch jobs to JetStream`

### Task 5: Scheduler service

**Files:**
- Create: `service/scheduler.go`, `service/metrics.go`
- Test: `service/scheduler_test.go`

**Interfaces:**
- Consumes: the methods of Tasks 3 and 4, through these interfaces.
- Produces:

```go
type Schedule interface {
    SyncSchedule(ctx context.Context, feedIDs []string, now time.Time) error
    DueFeeds(ctx context.Context, now time.Time) ([]string, error)
    PostponeFeed(ctx context.Context, feedID string, until time.Time) error
}

type JobPublisher interface {
    PublishFetchJob(ctx context.Context, feed domain.Feed, partition int) error
}

func InitMetrics(namespace string)
func NewScheduler(feeds []domain.Feed, partitionCount int, schedule Schedule, publisher JobPublisher, logger *zap.Logger) *Scheduler
func (s *Scheduler) Run(ctx context.Context) // returns when ctx is done
func (s *Scheduler) tick(ctx context.Context, now time.Time)
```

A tick calls `SyncSchedule`, then `DueFeeds`, then for each due feed `PublishFetchJob` followed by `PostponeFeed(now+600s)`. The service computes the partition, `feed.SiteID % partitionCount`. Publishing first means a crash gives a duplicate, never a forgotten feed. Syncing at every tick costs two Valkey commands and restores the schedule after data loss.

| Outcome of `Publish` | Postpone | Result label |
|---|---|---|
| `nil` | yes | `published` |
| `ErrJobPending` | yes | `already_pending` |
| other error | no, logged | `error` |

Each tick has a 10 s deadline. A `SyncSchedule` or `DueFeeds` error is logged and ends the tick.

Metrics: `jobs_total{result}`, histogram `tick_duration_seconds`, gauge `feeds`.

- [ ] **Step 1: Write the failing tests** (in-package, with in-memory fakes)
  - `TestTick`, one table of publisher outcomes for a schedule with one due feed and one not due:

    | Publisher returns | Postponed to `now+600s` | `jobs_total` label |
    |---|---|---|
    | `nil` | yes | `published` |
    | `ErrJobPending` | yes | `already_pending` |
    | another error | no | `error` |

    With a partition count of 64, each publication carries the expected partition (59 for `lemonde.fr`). The fake schedule starts empty, so every row also covers its restoration by `SyncSchedule`.
  - `TestRun`: publishes before the first interval and returns after cancel.
- [ ] **Step 2: Run** `go test ./service/...` — expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the tests — expected: PASS.
- [ ] **Step 5: Commit** — `feat: schedule due feeds`

### Task 6: Binary, admin server and compose

**Files:**
- Create: `internal/config/config.go`, `internal/logging/logging.go`, `api/admin/admin.go`, `cmd/scheduler/main.go`, `Dockerfile`, `.dockerignore`
- Modify: `docker-compose.yml`, `README.md` (Operations section)
- Test: `internal/config/config_test.go`, `api/admin/admin_test.go`

**Interfaces:**
- Produces:

```go
// internal/config
type Scheduler struct {
    NATSURL    string
    ValkeyAddr string
    FeedsFile  string
    AdminAddr  string
    LogLevel   string

    PartitionCount int
}
func LoadScheduler(args []string) (Scheduler, error)

// internal/logging
func New(level string) (*zap.Logger, error) // JSON output

// api/admin, package admin
type Check func(ctx context.Context) error
func NewHandler(gatherer prometheus.Gatherer, checks map[string]Check) http.Handler
```

Precedence is flag, then environment variable, then default. The environment name is the flag in upper case with `_` for `-`.

| Flag | Default |
|---|---|
| `--nats-url` | `nats://127.0.0.1:4222` |
| `--valkey-addr` | `127.0.0.1:6379` |
| `--feeds-file` | `feeds.yaml` |
| `--admin-addr` | `:9090` |
| `--log-level` | `info` |
| `--partition-count` | `64` |

`LoadScheduler` rejects a partition count below 1.

- [ ] **Step 1: Write the failing tests**
  - `TestLoadScheduler`: defaults; `NATS_URL` overrides the default; `--nats-url` overrides `NATS_URL`; an unknown flag is an error; a partition count of 0 is an error.
  - `TestHandler`: `/healthz` is 200; `/readyz` is 200 when all checks pass and 503 naming the failed one; `/metrics` and `/debug/pprof/` are 200.
- [ ] **Step 2: Run** `go test ./internal/config/ ./api/...` — expected: FAIL.
- [ ] **Step 3: Implement** config, logging and the admin handler. Each readiness check has a 2 s deadline.
- [ ] **Step 4: Write `main.go`**: settings and wiring only. `const namespace = "scheduler"`, passed to `repository.InitMetrics` and `service.InitMetrics` before any constructor. The admin handler serves `prometheus.DefaultGatherer`. Connect, `EnsureFetchStream` within 10 s, exit on failure. `signal.NotifyContext` for `SIGINT` and `SIGTERM`, goroutines with `wg.Go`, admin server shutdown within 5 s. Readiness checks: Valkey `PING`, NATS connection status.
- [ ] **Step 5: Containerise.** Multi-stage `Dockerfile` with a `SERVICE` build argument, `golang:1.27-alpine` then `alpine`, non-root user. Compose service `scheduler`: `feeds.yaml` mounted read-only, `depends_on` both services healthy, healthcheck on `/healthz`, `restart: unless-stopped`, no published port. `PARTITION_COUNT` is passed through from the host when set, and the fetcher services will take it the same way.
- [ ] **Step 6: Verify end to end.**
  - `make up` — expected: all services healthy.
  - `docker compose exec scheduler wget -qO- http://127.0.0.1:9090/metrics | grep '^scheduler_jobs_total'` — expected: `published` equals the number of feeds; 10 minutes later `already_pending` increases, since nothing consumes the jobs yet.
  - `docker compose stop scheduler` — expected: exit code 0.
- [ ] **Step 7: Commit** — `feat: run the scheduler in compose`
