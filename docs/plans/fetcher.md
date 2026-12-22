# Fetcher Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A `fetcher` binary that turns the fetch jobs of its partitions into articles on the `ARTICLES` stream.

**Architecture:** One goroutine per owned partition takes one job at a time. It reads the feed with a conditional GET, publishes each unseen article, marks it `seen`, then acks the job and sets the next fetch time. Politeness is a per-host slot reserved in Valkey before every request.

**Tech Stack:** Go 1.27, `nats.go` (jetstream), `rueidis`, `github.com/mmcdole/gofeed/v2` v2.0.1, `codeberg.org/readeck/go-readability/v2` v2.1.3, `github.com/temoto/robotstxt` v1.1.2, `golang.org/x/net`.

**Spec:** [fetcher-design.md](fetcher-design.md), [README.md](../../README.md), rules in [AGENTS.md](../../AGENTS.md).

## Global Constraints

- Follow the current layout: flat packages `domain`, `repository`, `service`; settings and wiring in `cmd/<binary>/main.go`.
- `domain` is pure; `repository` makes no business decision; interfaces are declared where they are used.
- Tests under `repository/` use real components from `internal/testutil` (and `httptest` for the web); tests under `service/` use hand-written fakes. Table tests first, `t.Context()`, no duplicated coverage.
- Constants in one `const (...)` block at the top of the file. One variable per line. No grouped struct fields.
- 20 articles per job; retry delay 30 s; `AckWait` 60 s; `MaxAckPending` 1.
- One request per second per host; waits at most 10 s for the slot; 10 s per request; 5 MiB per response; `User-Agent: news-search/1.0`.
- `seen:<id>` and `validators:<feedID>` live 30 days; `host:<host>` 1 s.
- `ARTICLES`: subject `articles`, limits retention, 30 days, 1 GiB, `DiscardNew`, file storage.
- Every outbound call has a context with a deadline (5 s for Valkey and NATS calls made by the service).
- Every task ends with `make test` and `make lint` passing.
- Show each commit message and wait for confirmation. No `Co-Authored-By` line.

## Review Focus

1. A feed item with no link or a relative one: it is skipped and logged, the job still completes (Task 6).
2. The same article twice in one feed, or with and without `utm_*`: handled once (Tasks 2 and 6).
3. More than 20 articles failing at the head of a feed: the ones after them are still reached (Task 6).
4. A link or a redirect to a private address: refused, never requested (Task 5).
5. A page in ISO-8859-1: accents survive extraction (Task 5).

---

### Task 1: Shared logger and partition setting

**Files:**
- Create: `internal/logging/logging.go`, `internal/config/config.go`
- Modify: `cmd/scheduler/main.go`

**Interfaces:**
- Produces:

```go
// internal/logging
func New(level string) (*zap.Logger, error) // the current newLogger, moved

// internal/config
const FlagPartitionCount = "partition-count"
func AddPartitionCount(flags *pflag.FlagSet)        // default 64, declared only here
func CheckPartitionCount(partitionCount int) error  // below 1 is an error
```

- [ ] **Step 1:** Move the code, use it in the scheduler. No new test: behaviour is unchanged.
- [ ] **Step 2:** Run `make test lint build`, then `./bin/scheduler --help` — expected: `--partition-count` still shows default 64.
- [ ] **Step 3:** Commit — `refactor: share the logger and the partition setting`

### Task 2: Domain

**Files:**
- Create: `domain/article.go`, `domain/fetch.go`, `domain/partition.go`, `domain/address.go`
- Modify: `domain/errors.go`
- Test: `domain/article_test.go`, `domain/fetch_test.go`

**Interfaces:**
- Produces:

```go
type Article struct { ID, URL, Title, Summary, Text, Source string; Lang Language; PublishedAt, FetchedAt time.Time } // one field per line
func CanonicalURL(rawURL string) (string, error) // http(s) with a host only; lowercases scheme and host, drops fragment and utm_* parameters
func ArticleID(canonicalURL string) string       // full SHA-256, hex

type FetchJob struct { FeedID, Name, URL string; Lang Language; Interval time.Duration }
type Validators struct { ETag, LastModified string }
type FeedItem struct { URL, Title, Summary string; PublishedAt time.Time }
type FetchedFeed struct { Items []FeedItem; Validators Validators }

type Delivery struct {
    Job        FetchJob
    Invalid    error // set when the job cannot be decoded
    InProgress func(ctx context.Context) error
    Done       func(ctx context.Context) error // acks and waits for the confirmation
    Drop       func(ctx context.Context) error // terminates
}

type JobOutcome string // OutcomeComplete "complete", OutcomePartial "partial", OutcomeFailed "failed"
func Outcome(transientFailures int, leftover int) JobOutcome
func (o JobOutcome) NextDelay(interval time.Duration) time.Duration // unknown value panics

func Partitions(index int, count int, partitionCount int) ([]int, error)
func IsPublicAddress(addr netip.Addr) bool

var ErrNotFound, ErrNotModified, ErrPermanent error
```

- [ ] **Step 1: Write the failing tests**, one table each:

| Test | Cases |
|---|---|
| `TestCanonicalURL` | `HTTPS://WWW.Example.com/A?utm_source=x&id=1#top` gives `https://www.example.com/A?id=1`; errors: empty, `/relative`, `ftp://example.com/a` |
| `TestOutcome` | `(0,0)` complete, delay = interval; `(0,3)` partial, delay 0; `(1,0)` and `(1,3)` failed, delay 30 s |
| `TestPartitions` | `(0,2,4)` gives `[0 2]`; `(1,2,4)` gives `[1 3]`; errors: `(-1,2,4)`, `(2,2,4)`, `(0,5,4)`, `(0,0,4)` |
| `TestIsPublicAddress` | true: `93.184.216.34`, `2606:4700::1111`; false: `127.0.0.1`, `10.0.0.1`, `172.18.0.2`, `192.168.1.1`, `169.254.169.254`, `::1`, `fd00::1`, `0.0.0.0`, `::ffff:127.0.0.1` |

- [ ] **Step 2:** Run `go test ./domain/` — expected: FAIL, undefined symbols.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run `go test ./domain/` — expected: PASS.
- [ ] **Step 5:** Commit — `feat: add the fetch domain model`

### Task 3: Valkey fetch state

**Files:**
- Modify: `repository/valkey.go`
- Test: `repository/valkey_test.go`

**Interfaces:**
- Produces:

```go
func (v *Valkey) IsSeen(ctx context.Context, articleID string) (bool, error)
func (v *Valkey) MarkSeen(ctx context.Context, articleID string) error // already marked is not an error
func (v *Valkey) Validators(ctx context.Context, feedID string) (domain.Validators, error) // domain.ErrNotFound
func (v *Valkey) SaveValidators(ctx context.Context, feedID string, validators domain.Validators) error
func (v *Valkey) ReserveHost(ctx context.Context, host string) (bool, error) // SET host:<host> 1 NX PX 1000
```

- [ ] **Step 1: Write the failing test** `TestFetchState`, one scenario:
  - `IsSeen("a")` false, `MarkSeen("a")` twice without error, `IsSeen("a")` true.
  - `Validators("f")` is `ErrNotFound`; after `SaveValidators`, both fields come back.
  - `ReserveHost("h")` true, then false; `ReserveHost("other")` true; `assert.Eventually` `ReserveHost("h")` true again within 2 s.
- [ ] **Step 2:** Run `go test ./repository/ -run TestFetchState` — expected: FAIL.
- [ ] **Step 3:** Implement. Validators are one JSON string. A `SET NX` that does not set returns a Redis nil (`rueidis.IsRedisNil`). Each operation is observed like the existing ones.
- [ ] **Step 4:** Run the test — expected: PASS.
- [ ] **Step 5:** Commit — `feat: add the Valkey fetch state`

### Task 4: Articles stream and job consumption

**Files:**
- Modify: `repository/nats.go`
- Test: `repository/nats_test.go`

**Interfaces:**
- Consumes: `domain.Article`, `domain.Delivery`.
- Produces:

```go
func (n *NATS) EnsureArticlesStream(ctx context.Context) error
func (n *NATS) PublishArticle(ctx context.Context, article domain.Article) error // returns after the stream ack
// ConsumeFetchJobs calls handle for one job at a time until ctx is done.
func (n *NATS) ConsumeFetchJobs(ctx context.Context, partition int, handle func(context.Context, domain.Delivery)) error
```

Article JSON: `id`, `url`, `title`, `summary`, `text`, `source`, `lang`, `published_at` (`omitzero`), `fetched_at`. The indexer will read it.

- [ ] **Step 1: Write the failing tests**
  - `TestPublishArticle`: after `EnsureArticlesStream`, the published article is on `articles` with those JSON keys; `published_at` is absent when zero.
  - `TestConsumeFetchJobs`: publish two jobs with `PublishFetchJob` on partition 3 and one on partition 4. The handler for partition 3 receives the first with every `FetchJob` field; the second only arrives after `Done`; partition 4's never does; a raw non-JSON message on `fetch.3.bad` arrives with `Invalid` set and is gone after `Drop`; the call returns after cancel.
- [ ] **Step 2:** Run `go test ./repository/` — expected: FAIL.
- [ ] **Step 3:** Implement. Consumer: durable `fetch-p<N>`, filter `fetch.<N>.>`, explicit ack, `AckWait` 60 s, `MaxAckPending` 1; `Consume` with `PullMaxMessages(1)`; on cancel, `Stop` then wait for `Closed`. `Done` is `DoubleAck`.
- [ ] **Step 4:** Run the tests — expected: PASS.
- [ ] **Step 5:** Commit — `feat: consume fetch jobs and publish articles`

### Task 5: Web client

**Files:**
- Create: `repository/web.go`, `repository/transport.go`, `repository/robots.go`
- Modify: `repository/metrics.go`
- Test: `repository/web_test.go`

**Interfaces:**
- Consumes: `domain` types of Task 2.
- Produces:

```go
type HostReserver interface {
    ReserveHost(ctx context.Context, host string) (bool, error)
}

func NewWeb(hosts HostReserver, allowAddress func(netip.Addr) bool) *Web
func (w *Web) FetchFeed(ctx context.Context, url string, validators domain.Validators) (domain.FetchedFeed, error)
func (w *Web) FetchPage(ctx context.Context, url string) (string, error) // "" without error when there is no text
```

Errors: `ErrNotModified` for a `304`; `ErrPermanent` (wrapped) for a `4xx` other than `408` and `429`, a `robots.txt` disallow, a refused address, an unparseable or oversized feed. Anything else is transient. An oversized or non-HTML page gives `""`.

Behaviour fixed here:
- A `RoundTripper` reserves the host before every request, redirects and `robots.txt` included, polling every 100 ms for at most 10 s. The 10 s request timeout starts after the reservation.
- The dialer's `Control` hook rejects addresses `allowAddress` refuses, so DNS results and redirects are covered. `Transport.Proxy` is nil.
- `robots.txt` is cached 1 h per scheme and host, under a mutex, and applies to feeds and pages. `4xx` allows all; `5xx` and network errors are transient and not cached.
- Feed: `gofeed.NewParser().ParseResponse`. Item summary is `Description` with tags stripped; `PublishedAt` is `Published`, else `Updated`.
- Page: decode with `golang.org/x/net/html/charset`, then `readability.FromReader` and `RenderText`.
- Metric `web_response_time_seconds{operation="feed|page|robots", result="ok|not_modified|error"}`.

- [ ] **Step 1: Write the failing tests** against `httptest`, with a fake `HostReserver` recording hosts and an `allowAddress` that accepts loopback:
  - `TestFetchFeed`, table: `200` gives items and both validators; stored validators are sent as `If-None-Match` and `If-Modified-Since` and a `304` gives `ErrNotModified`; `404` and an HTML body give `ErrPermanent`; `500` and `429` give an error that is not `ErrPermanent`.
  - `TestFetchPage`, table: an article page gives its text; an ISO-8859-1 page keeps `é`; `application/pdf` and a 6 MiB body give `""`; a path disallowed by `robots.txt` gives `ErrPermanent` without requesting the page; `robots.txt` in `500` gives a transient error.
  - `TestWebPoliteness`: a redirect reserves a slot per request; a reserver that always answers false makes the call fail with a transient error.
  - `TestWebRefusesAddress`: with `domain.IsPublicAddress`, a loopback server receives no request and the error is `ErrPermanent`.
- [ ] **Step 2:** Run `go test ./repository/ -run 'TestFetch|TestWeb'` — expected: FAIL. The always-false reserver row bounds the call with a short context deadline instead of waiting 10 s.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run the tests — expected: PASS.
- [ ] **Step 5:** Commit — `feat: fetch feeds and pages politely`

### Task 6: Fetcher service

**Files:**
- Create: `service/fetcher.go`
- Modify: `service/metrics.go`
- Test: `service/fetcher_test.go`

**Interfaces:**
- Consumes: the methods of Tasks 3 to 5 and `PostponeFeed`.
- Produces:

```go
type JobSource interface {
    ConsumeFetchJobs(ctx context.Context, partition int, handle func(context.Context, domain.Delivery)) error
}
type ArticlePublisher interface {
    PublishArticle(ctx context.Context, article domain.Article) error
}
type FetchState interface { // IsSeen, MarkSeen, Validators, SaveValidators, PostponeFeed
}
type Web interface { // FetchFeed, FetchPage
}

func NewFetcher(partitions []int, jobSource JobSource, publisher ArticlePublisher, state FetchState, web Web, logger *zap.Logger) *Fetcher
func (f *Fetcher) Run(ctx context.Context) error // one wg.Go per partition; the first failure cancels the others
func (f *Fetcher) handle(ctx context.Context, delivery domain.Delivery)
```

`handle`:
1. `Invalid`: log, `Drop`, return.
2. Read the validators (`ErrNotFound` is empty ones), fetch the feed. `ErrNotModified` or `ErrPermanent` leaves no article to handle; another error is one transient failure.
3. For each item: canonical URL and ID (invalid: log and skip), skip duplicates within the feed and `seen` ones. Once 20 articles are handled, the remaining unseen ones are leftover. Before each, `InProgress`.
4. Fetch the page. `ErrPermanent`: `MarkSeen`, counts as handled. Other error: transient, continue, **does not count** towards the 20. Success: `PublishArticle`, then `MarkSeen`, counts as handled.
5. A `PublishArticle` or Valkey error is a transient failure and ends the loop: the next articles would fail the same way.
6. If `ctx` is done, return without acking.
7. Outcome complete: save non-empty validators. Then `Done`. Then `PostponeFeed(now + NextDelay)`. If `Done` fails, do not postpone.

Metrics: `jobs_total{result="complete|partial|failed"}` (reuse the counter, help text "Fetch jobs by outcome."), `articles_total{result="published|permanent|transient|invalid"}`.

- [ ] **Step 1: Write the failing tests** (in-package, fakes recording calls in one shared log)
  - `TestHandle`, one table giving the feed and failures, expecting the published URLs, the `seen` IDs, whether validators are saved and the delay:

| Case | Published | Validators | Next fetch |
|---|---|---|---|
| two new articles | both | saved | interval |
| `304` | none | untouched | interval |
| one already `seen`, one duplicate with `utm_*`, one without link | the one new | saved | interval |
| 25 new articles | 20 | not saved | now |
| 21 transient page failures then 2 good | the 2 good | not saved | 30 s |
| permanent page failure | none, marked `seen` | saved | interval |
| publish fails on the first of two | none, nothing `seen`, second page not fetched | not saved | 30 s |
| feed permanent error | none | not saved | interval |
| feed transient error | none | not saved | 30 s |

  - `TestHandleOrder`: the call log is publish, mark seen, save validators, done, postpone; with `Done` failing there is no postpone; with a canceled context there is no done.
  - `TestHandle` covers an `Invalid` delivery as one more row: only `Drop`.
- [ ] **Step 2:** Run `go test ./service/` — expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run the tests — expected: PASS.
- [ ] **Step 5:** Commit — `feat: turn fetch jobs into articles`

### Task 7: Binary, compose and README

**Files:**
- Create: `cmd/fetcher/main.go`
- Modify: `docker-compose.yml`, `README.md`

**Interfaces:**
- Consumes: everything above.

- [ ] **Step 1:** Write `main.go` like the scheduler's: flags `--nats-url`, `--valkey-addr`, `--admin-addr`, `--log-level`, `--partition-count`, `--fetcher-index` (default 0), `--fetcher-count` (default 1); `domain.Partitions` rejects a bad assignment before connecting; ensure both streams within 10 s; `NewWeb(valkeyRepository, domain.IsPublicAddress)`; same readiness checks and shutdown.
- [ ] **Step 2:** Compose: `fetcher-0` and `fetcher-1`, `SERVICE: fetcher`, `FETCHER_COUNT=2`, `PARTITION_COUNT` passed through, same dependencies, healthcheck and restart as the scheduler.
- [ ] **Step 3:** README: diagram `MaxAckPending 1` and `host:<host>` slot; Fetching: politeness slot, 20 articles per job, next fetch table, `408`/`429` transient, private addresses refused; Write order: validators, ack, then next fetch time.
- [ ] **Step 4: Verify end to end.** `make up`, wait 2 minutes:
  - `docker compose ps` — every service healthy.
  - `docker compose exec fetcher-0 wget -qO- http://127.0.0.1:9090/metrics | grep -E '^fetcher_(jobs|articles)_total'` — `published` above 0 on each fetcher.
  - `docker compose restart fetcher-0` — logs show no lost job and `complete` outcomes resume.
- [ ] **Step 5:** Commit — `feat: run the fetchers in compose`
