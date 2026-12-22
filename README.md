# news-search

A news search engine: it collects articles from RSS feeds, indexes them, and serves them through `GET /search`, ranked by relevance and freshness.
The focus is the backend: a distributed ingestion pipeline (Go, NATS JetStream, Valkey, Bleve) where a process crash can cause duplicate work, but never a lost article.
The architecture is deliberately oversized for a few dozen feeds: a single process would handle this load. It is built this way to show the design we had in mind for a search engine that has to scale and survive crashes.

The reasoning behind the choices, the failure cases and the trade-offs are in [docs/design.md](docs/design.md).

## Run it

```sh
make up
```

Give the fetchers a minute or two to collect the first articles, then try the search in Swagger UI:

- **<http://127.0.0.1:8080/swagger>** (`indexer-0`)
- <http://127.0.0.1:8081/swagger> (`indexer-1`)

Or from a terminal:

```sh
curl 'http://127.0.0.1:8080/search?q=climate&lang=en&limit=5'
```

`make down` stops the stack, `make reset` also wipes its volumes. `make test` needs Docker.

## Architecture

```mermaid
flowchart LR
  client([client])
  sites((news sites))

  subgraph valkey["Valkey (AOF, volume)"]
    schedule[("schedule: sorted set of feeds")]
    seen[("seen:id, 30d")]
    hostlast[("host:name, request slot, 1 s")]
  end

  subgraph nats["NATS JetStream, file storage"]
    FETCH[["stream FETCH: one pending job per feed, partitioned by site"]]
    ARTICLES[["stream ARTICLES: 30 days, bounded, DiscardNew"]]
  end

  subgraph proc["indexer x 2, one full index each"]
    indexer["indexer: batches, upsert by ID"]
    bleve[("Bleve index and read position")]
    api["GET /search: BM25 x freshness"]
  end

  scheduler["scheduler"] -- "due feeds, 600 s lease" --> FETCH
  scheduler <--> schedule
  FETCH -- "one consumer per partition" --> fetcher["fetchers x N: robots.txt, 1 req/s per host"]
  fetcher -- "conditional GET, article pages" --> sites
  fetcher -- "1. publish, wait for ack" --> ARTICLES
  fetcher -- "2. then SET seen" --> seen
  fetcher -- "next fetch time" --> schedule
  fetcher --> hostlast
  ARTICLES -- "read from the position in the index" --> indexer
  indexer --> bleve
  api --> bleve
  client --> api
```

- The **scheduler** publishes one job per due feed listed in `feeds.yaml`.
- The **fetchers** share the sites between them, so a site is fetched by one fetcher only. An article is marked `seen` only once it is stored in `ARTICLES`.
- Each **indexer** keeps its own full index and writes its read position with the articles. It serves search even when NATS is down, and replays the stream if it loses its volume.

## Search API

`GET /search?q=<query>&lang=<en|fr>&limit=<n>` (limit: default 10, maximum 50) returns for each result the title, URL, source, language, publication date, snippet and score.
The snippet is HTML: the matched words are in `<mark>` and the rest is escaped.
An empty `q` or one above 200 characters, an unknown `lang` or a `limit` outside 1 to 50 is a 400.

The OpenAPI description is written by hand in `api/swagger/openapi.yaml`: a change to the API updates it. Swagger UI is loaded from a CDN.

## Operations

- Each setting is a flag or the matching environment variable (`--nats-url` or `NATS_URL`); `--help` lists them.
- To change the number of fetchers, stop **all** of them, edit the compose file and start them again: a rolling restart would let two fetchers own the same site.
- To change `PARTITION_COUNT` (default 64), stop the scheduler and all fetchers, and purge `FETCH` before restarting.

## Metrics and profiling

Every binary runs an admin server on port 9090, not published outside Compose, with `/metrics` (Prometheus), `/debug/pprof/` (Go profiler), `/healthz` and `/readyz`.

Metric names start with the name of the binary:

| Binary | Counters and gauges | Response time histograms |
|---|---|---|
| scheduler | `jobs_total`, `feeds` | `tick_duration_seconds`, `nats_`, `valkey_` |
| fetcher | `jobs_total`, `articles_total` | `nats_`, `valkey_`, `web_` |
| indexer | `articles_total` | `nats_`, `bleve_` (indexing and search) |

```sh
docker compose exec indexer-0 wget -qO- http://127.0.0.1:9090/metrics | grep '^indexer_'

docker compose exec -T indexer-0 wget -qO- 'http://127.0.0.1:9090/debug/pprof/profile?seconds=10' > cpu.pprof
go tool pprof -top cpu.pprof
```

Replace `profile?seconds=10` with `heap` or `goroutine` for the memory or the goroutines.
The stack does not include a Prometheus server or dashboards.

## What is left out

- **Highly available infrastructure:** NATS, Valkey and the scheduler are single instances. Next step: a 3-node NATS cluster with replicated streams, and Valkey with failover.
- **Automatic failover and rebalancing of fetchers:** the partitions of a dead fetcher wait until it restarts.
- **Index sharding:** two full copies give availability and read throughput, not capacity.
- **Load balancer** in front of the indexers.
- **JavaScript rendering and query understanding.**
- **Language detection:** the language is declared per feed.

## Known limits, with more time

Found during development and reviews, and set aside for lack of time. The first ones matter most.

| Limit | What to do |
|---|---|
| A `PARTITION_COUNT` mismatch between the scheduler and the fetchers is silent. | Store the count in the stream metadata and refuse to start. |
| A fetcher takes one job per partition at a time, so two sites of a partition wait for each other. | Several jobs per partition, one per site. |
| The lag of an indexer is not visible, and `/readyz` answers 200 during a replay. | Export the distance to the last sequence of the stream. |
| Without `lang`, a word that is a stop word in one language only (`son`) is ignored. | Detect the language of the query. |
| No automated end-to-end test: the NATS outage and lost volume cases were checked by hand. | A test on the compose stack. |
