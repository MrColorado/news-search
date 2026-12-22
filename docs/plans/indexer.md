# Indexer Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** An `indexer` binary that writes the articles of the `ARTICLES` stream to its own Bleve index and serves `GET /search`.

**Architecture:** A background loop reads `ARTICLES` from the position stored in the index and writes up to 100 articles and the new position in one Bleve batch. A search is one Bleve request: a match query per language field, wrapped in a custom score query that applies freshness. The API does not wait for NATS.

**Tech Stack:** Go 1.27, `github.com/blevesearch/bleve/v2` v2.6.4, `github.com/gin-gonic/gin` v1.12.0, `nats.go` (jetstream), `zap`, `pflag` + `viper`, Prometheus client, `testify`.

**Spec:** [indexer-design.md](indexer-design.md), [README.md](../../README.md), rules in [AGENTS.md](../../AGENTS.md).

**Starts after:** tasks 1 to 6 of the [fetcher plan](fetcher.md) are committed (`domain.Article`, `EnsureArticlesStream`, `PublishArticle`, `internal/logging`, the `articles` counter).

## Global Constraints

- Follow the current layout: flat packages `domain`, `repository`, `service`, one repository file and type per technology; settings and wiring in `cmd/<binary>/main.go`.
- `domain` is pure; `repository` makes no business decision; interfaces are declared where they are used.
- Tests under `repository/` use real components from `internal/testutil`; tests under `service/` use hand-written fakes. Table tests first, `t.Context()`, no duplicated coverage.
- Constants in one `const (...)` block at the top of the file. One variable per line. No grouped struct fields. Two `require` blocks in `go.mod`.
- Batch: 100 messages, or 1 s after the first one. Ordered ephemeral consumer, no acks. Retry every 2 s.
- The position is written in the same Bleve batch as the articles, never apart.
- BM25, title boost 2, `score = BM25 x (0.5 + 0.5 * 2^(-age / 48h))`.
- `limit`: default 10, maximum 50. Languages: `en`, `fr`.
- Every outbound call has a context with a deadline (5 s for NATS calls made by the service, 2 s for a search).
- Every task ends with `make test` and `make lint` passing.
- Show each commit message and wait for confirmation. No `Co-Authored-By` line.

## Review Focus

1. A query with no searchable word (`the`, `de la`): `200` with an empty list (Task 2).
2. A query with syntax characters (`c++`, `"a -b`, `title:x`): searched as plain text, never an error (Task 2).
3. Markup in an article body: escaped in the snippet (Task 2).
4. A publication date in the future: freshness stays at 1, no boost above relevance (Task 1).
5. NATS down when the indexer starts: search answers, consumption starts later (Task 4).

---

### Task 1: Domain

**Files:**
- Create: `domain/search.go`
- Modify: `domain/article.go`, `domain/errors.go`
- Test: `domain/search_test.go`

**Interfaces:**
- Consumes: `domain.Article`, `domain.Language`.
- Produces:

```go
const (
    DefaultSearchLimit = 10
    MaxSearchLimit     = 50
)

type SearchQuery struct {
    Text      string
    Languages []Language
    Limit     int
}

type SearchResult struct { // one field per line
    Title, URL, Source string
    Lang               Language
    PublishedAt        time.Time
    Snippet            string
    Score              float64
}

type ArticleDelivery struct {
    Article  Article
    Invalid  error // set when the message cannot be indexed
    Sequence uint64
}

type StreamPosition struct {
    StreamCreated time.Time
    Sequence      uint64
}

var (
    ErrInvalidQuery = errors.New("invalid query")
    ErrNoPosition   = errors.New("no read position")
)

func NewSearchQuery(text string, lang Language, limit int) (SearchQuery, error) // empty lang: both
func Freshness(age time.Duration) float64
func (a Article) Body() string    // Text, else Summary
func (a Article) Date() time.Time // PublishedAt, else FetchedAt
func (p StreamPosition) ResumeAfter(streamCreated time.Time) uint64 // 0 for another stream
```

- [ ] **Step 1: Write the failing tests**

`TestNewSearchQuery`, one table:

| Case | Input | Expected |
|---|---|---|
| one language | `"ai"`, `fr`, 10 | `Languages` = `[fr]` |
| both | `"ai"`, `""`, 50 | `Languages` = `[en fr]` |
| rejected | `""`; `"   "`; lang `de`; limit 0; limit 51 | `ErrorIs(err, ErrInvalidQuery)` |

`TestFreshness`, one table: `-time.Hour` → 1, `0` → 1, `48h` → 0.75, `96h` → 0.625, `10000h` → 0.5 (`InDelta`, 1e-9).

`TestResumeAfter`, one table: same creation date → the sequence; another date → 0; zero position → 0.

`TestArticleFallbacks`: with text and publication date, both are returned; without, the summary and the fetch time.

- [ ] **Step 2:** Run `go test ./domain/` — expected: FAIL, undefined symbols.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run the tests — expected: PASS.
- [ ] **Step 5:** Commit — `feat: add the search domain model`

### Task 2: Bleve index

**Files:**
- Create: `repository/bleve.go`, `internal/testutil/bleve.go`
- Modify: `repository/metrics.go`, `go.mod`, `go.sum`
- Test: `repository/bleve_test.go` (package `repository_test`, as needed to import `testutil`)

**Interfaces:**
- Consumes: Task 1.
- Produces:

```go
type ScoreFunc = func(publishedAt time.Time, relevance float64) float64

func IndexMapping() mapping.IndexMapping
func OpenBleve(path string) (*Bleve, error) // creates the index when path does not exist
func NewBleve(index bleve.Index) *Bleve
func (b *Bleve) Upsert(ctx context.Context, articles []domain.Article, position domain.StreamPosition) error
func (b *Bleve) Position(ctx context.Context) (domain.StreamPosition, error) // ErrNoPosition when none
func (b *Bleve) Search(ctx context.Context, query domain.SearchQuery, score ScoreFunc) ([]domain.SearchResult, error)
func (b *Bleve) Check(ctx context.Context) error
func (b *Bleve) Close() error

// internal/testutil: closed at the end of the test
func BleveIndex(t *testing.T, indexMapping mapping.IndexMapping) bleve.Index
```

- [ ] **Step 1:** `go get github.com/blevesearch/bleve/v2@v2.6.4`
- [ ] **Step 2: Write the failing tests**

`TestSearch`: one set of indexed articles, one table of queries, expecting the IDs in order.

| Case | Expected |
|---|---|
| `elections`, `en` | finds the English article that says `election` |
| `élection`, `fr` | finds the French article that says `élections` |
| word in one title and in another text, same dates | title match first |
| word shared by both languages, no `lang` | both |
| same word with `lang` | that language only |
| two identical texts, one 10 days older | the recent one first |
| limit 1 with two matches | one result |
| `the` (`en`), `de la` (`fr`) | empty, no error |
| `c++`, `"a -b`, `title:x` | no error |

The score function of the test is `relevance * domain.Freshness(now.Sub(publishedAt))`.

`TestSearchResult`, on one article whose body holds `<script>` next to the searched word:
- every field of `domain.SearchResult` equals the article's (`PublishedAt` with `WithinDuration` 0);
- the snippet contains `<mark>` around the word and `&lt;script&gt;`, never `<script>`;
- a query matching the title only still returns the start of the body as snippet;
- the score function receives the exact publication date, and `Score` is what it returns.

`TestUpsert`: the same ID twice with a new title gives one result with the new title; `Position` returns the last one written, also after an upsert with no article.

`TestOpenBleve`, in `t.TempDir()`: a new index gives `ErrNoPosition`; after `Upsert`, `Close` and `OpenBleve` again, the article is found and `Position` returns what was written.

- [ ] **Step 3:** Run `go test ./repository/` — expected: FAIL.
- [ ] **Step 4:** Implement.
  - Mapping: `ScoringModel = "bm25"`, dynamic off; `title_en`, `text_en` with analyzer `en`; `title_fr`, `text_fr` with `fr`; `url`, `source`, `lang` stored and not indexed; `published_at` datetime, stored, doc values.
  - Upsert: one `Batch`, document ID = `Article.ID`, `Body()` in `text_<lang>`, `Date()` in `published_at`.
  - Search: disjunction of `MatchQuery` on `title_<lang>` (boost 2) and `text_<lang>` for each language, wrapped in `query.NewCustomScoreQueryWithScorer(disjunction, fn, []string{"published_at"}, nil)`. In `fn`, `d.Score` is the relevance and `d.Fields["published_at"]` an RFC 3339 string.
  - Highlight: style `html` on the `text_<lang>` fields.
  - Position: JSON, written with `Batch.SetInternal` in the upsert batch, read with `GetInternal`.
  - Metric: `bleve_response_time_seconds{operation="upsert|search",result}`, built like the NATS one.
- [ ] **Step 5:** Run the tests — expected: PASS.
- [ ] **Step 6:** Commit — `feat: index and search articles with Bleve`

### Task 3: Article consumption

**Files:**
- Modify: `repository/nats.go`
- Test: `repository/nats_test.go`

**Interfaces:**
- Consumes: `domain.ArticleDelivery`, `EnsureArticlesStream`, `PublishArticle`.
- Produces:

```go
func (n *NATS) ArticleStreamCreated(ctx context.Context) (time.Time, error)
// ConsumeArticles hands the messages after the sequence to handle, in order.
// It returns nil when ctx is done, and the error of handle or of the consumer otherwise.
func (n *NATS) ConsumeArticles(ctx context.Context, after uint64, handle func(context.Context, []domain.ArticleDelivery) error) error
```

- [ ] **Step 1: Write the failing test**

`TestConsumeArticles`, one scenario:
1. Publish two articles, a raw non-JSON message, one without `id` and one with `lang: "de"`.
2. Consume after 0: the five messages arrive in order with their sequences, the two articles with every field, the other three with `Invalid` set. The call returns nil after cancel.
3. Consume after 0 again: the same five arrive (nothing was consumed).
4. Consume after the sequence of the first: the other four arrive.
5. A `handle` that returns an error: the call returns that error and `handle` is not called again.
6. `ArticleStreamCreated` is not zero and is the same on two calls.

- [ ] **Step 2:** Run `go test ./repository/` — expected: FAIL.
- [ ] **Step 3:** Implement. `OrderedConsumer` with `DeliverByStartSequencePolicy` and `OptStartSeq: after+1`. Read with `Messages()`, not `Fetch`, which creates a consumer on every call. A batch closes at 100 messages or 1 s after its first one. `Created` comes from the stream info.
- [ ] **Step 4:** Run the tests — expected: PASS.
- [ ] **Step 5:** Commit — `feat: consume articles`

### Task 4: Services

**Files:**
- Create: `service/indexer.go`, `service/search.go`
- Modify: `service/metrics.go`
- Test: `service/indexer_test.go`, `service/search_test.go`

**Interfaces:**
- Consumes: the methods of Tasks 2 and 3, `domain.Freshness`.
- Produces:

```go
type ArticleQueue interface { // EnsureArticlesStream, ArticleStreamCreated, ConsumeArticles
}
type ArticleIndex interface { // Position, Upsert
}
type SearchIndex interface { // Search
}

func NewIndexer(queue ArticleQueue, index ArticleIndex, logger *zap.Logger) *Indexer
func (i *Indexer) Run(ctx context.Context)
func (i *Indexer) consume(ctx context.Context) error // ensure stream, read the position, consume
func (i *Indexer) handle(ctx context.Context, streamCreated time.Time, deliveries []domain.ArticleDelivery) error

func NewSearch(index SearchIndex, now func() time.Time) *Search
func (s *Search) Search(ctx context.Context, query domain.SearchQuery) ([]domain.SearchResult, error)
```

- `Run`: call `consume` once, then again on each tick of a 2 s ticker, until `ctx` is done; log its errors.
- `consume`: `EnsureArticlesStream`; `ArticleStreamCreated`; `Position` (`ErrNoPosition` is the zero position, any other error stops); `ConsumeArticles` after `ResumeAfter(created)`.
- `handle`: invalid deliveries are logged and left out; the others are upserted in one call with the position of the last delivery, invalid or not. An `Upsert` error is returned, which stops the consumption.
- Metric: the existing `articles` counter, `result="indexed|invalid|error"`.

- [ ] **Step 1: Write the failing tests** (in-package, fakes recording calls in one shared log)

`TestHandleArticles`, one table:

| Case | Calls |
|---|---|
| two valid | upsert of both, position 2 |
| one invalid last among three | upsert of two, position 3 |
| only invalid | upsert of none, position of the last |
| upsert fails | the error is returned |

`TestConsume`, one table:

| Case | Calls |
|---|---|
| no position | ensure, created, position, consume after 0 |
| position of this stream | consume after its sequence |
| position of a recreated stream | consume after 0 |
| position cannot be read | no consume, error |
| stream cannot be ensured | ensure only, error |

`TestSearch`: with `now` fixed, the score function given to the index returns `relevance * 0.75` for an article 48 h old; the results are returned unchanged.

- [ ] **Step 2:** Run `go test ./service/` — expected: FAIL.
- [ ] **Step 3:** Implement. `Search` reads `now` once per request.
- [ ] **Step 4:** Run the tests — expected: PASS.
- [ ] **Step 5:** Commit — `feat: index and search articles`

### Task 5: Search API

**Files:**
- Create: `api/search.go`
- Test: `api/search_test.go`

**Interfaces:**
- Consumes: `domain.NewSearchQuery`.
- Produces:

```go
// service
type SearchService interface {
    Search(ctx context.Context, query domain.SearchQuery) ([]domain.SearchResult, error)
}

// api
type SearchController struct // logger, searchService
func SetupSearchController(router *gin.Engine, srv service.SearchService, logger *zap.Logger) // GET /search
```

- [ ] **Step 1: Write the failing test**

`TestSearchHandler`, one table with a fake searcher:

| Request | Status | Expected |
|---|---|---|
| `?q=ai` | 200 | searched with both languages, limit 10; JSON keys `title`, `url`, `source`, `lang`, `published_at`, `snippet`, `score` under `results` |
| `?q=ai&lang=fr&limit=50` | 200 | searched as asked |
| `?q=nothing` (no match) | 200 | body `{"results":[]}` |
| no `q`; `lang=de`; `limit=0`; `limit=51`; `limit=abc` | 400 | searcher not called |
| searcher fails | 500 | the error text is not in the body |

- [ ] **Step 2:** Run `go test ./api/` — expected: FAIL.
- [ ] **Step 3:** Implement, with a 2 s deadline on the search and `Content-Type: application/json`.
- [ ] **Step 4:** Run the test — expected: PASS.
- [ ] **Step 5:** Commit — `feat: add the search endpoint`

### Task 6: Binary, compose and README

**Files:**
- Create: `cmd/indexer/main.go`
- Modify: `Dockerfile`, `docker-compose.yml`, `README.md`, `AGENTS.md`, `.gitignore`

**Interfaces:**
- Consumes: everything above.

- [ ] **Step 1:** Write `main.go` like the scheduler's: flags `--nats-url`, `--index-path` (default `data/index.bleve`), `--api-addr` (default `:8080`), `--admin-addr`, `--log-level`. Connect with `nats.RetryOnFailedConnect(true)` and `nats.MaxReconnects(-1)`. The API router is `gin.New()` in release mode with `gin.Recovery()`, given to `api.SetupSearchController`. Run the API server, the admin server and `Indexer.Run` in `wg.Go`; readiness checks `index` and `nats`. On shutdown: stop both servers, wait, then close the index.
- [ ] **Step 2:** `Dockerfile`: create `/data` owned by `app` before `USER app`, so a new volume is writable.
- [ ] **Step 3:** Compose: `indexer-0` and `indexer-1`, `SERVICE: indexer`, `INDEX_PATH=/data/index.bleve`, volumes `index-0-data` and `index-1-data` on `/data`, ports `127.0.0.1:8080:8080` and `127.0.0.1:8081:8080`, depends on `nats`, healthcheck and restart as the scheduler. `.gitignore`: `/data/`.
- [ ] **Step 4:** README: Languages (per-language fields, one query), Search (freshness on every match, `400` cases, snippets), Write order and diagram (position written with the articles instead of acks and one consumer per indexer, 100 messages or 1 s, partial results during replay, API independent of NATS), failure table.
- [ ] **Step 5:** AGENTS.md, write path rule: the indexer upserts by ID and moves its read position in the same write as the articles.
- [ ] **Step 6: Verify end to end.** `make up`, wait 2 minutes:
  - `docker compose ps` — every service healthy.
  - `curl 'http://127.0.0.1:8080/search?q=climate&lang=en'` and the same on 8081 — results with `<mark>` in the snippets.
  - `docker compose stop nats && docker compose restart indexer-0` — the search on 8080 still answers; `docker compose start nats` resumes indexing.
  - `docker compose rm -sf indexer-1 && docker volume rm news-search_index-1-data && docker compose up -d indexer-1` — the search on 8081 returns the old articles again.
- [ ] **Step 7:** Commit — `feat: run the indexers in compose`
