# news-search

A news search engine: it collects articles from RSS feeds, indexes them, and serves them through `GET /search`, ranked by relevance and freshness.
The focus is the backend: a distributed ingestion pipeline (Go, NATS JetStream, Valkey, Bleve) where a process crash can cause duplicate work, but never a lost article.

## Goals and non-goals

Goals:

- Fetching scales horizontally: change the number of fetchers and restart them.
- Search survives the loss of one indexer.
- A crash of any process gives duplicates at worst, never losses.
- The whole stack runs with a single `docker compose` file.

Non-goals are listed under [What is left out](#what-is-left-out).

## Target architecture

```mermaid
flowchart LR
  client([client])
  sites((news sites))

  subgraph valkey["Valkey (AOF, volume)"]
    schedule[("schedule: sorted set of feeds")]
    seen[("seen:id, SET NX EX 30d")]
    hostlast[("host:name, request slot, 1 s")]
  end

  subgraph nats["NATS JetStream: FETCH WorkQueue, ARTICLES Limits 30 days, DiscardNew, bounded, file storage"]
    FETCH[["stream FETCH: subjects fetch.p.feedID, one message per feed, p = hash(site) mod partition count"]]
    ARTICLES[["stream ARTICLES: subject articles"]]
  end

  subgraph proc["indexer process x 2, one full index each"]
    indexer["indexer: batches, upsert by ID"]
    bleve[("Bleve index and read position, BM25, volume")]
    api["GET /search: BM25 x freshness"]
  end

  scheduler["scheduler"] -- "due feeds, 600 s lease" --> FETCH
  scheduler <--> schedule
  FETCH -- "consumers fetch-pN, AckWait 60s, MaxAckPending 1" --> fetcher["fetchers x N: robots.txt, 1 req/s per host"]
  fetcher -- "conditional GET, article pages" --> sites
  fetcher -- "1. publish, wait for ack" --> ARTICLES
  fetcher -- "2. then SET seen" --> seen
  fetcher -- "next fetch time" --> schedule
  fetcher --> hostlast
  ARTICLES -- "read from the position in the index, no ack" --> indexer
  indexer --> bleve
  api --> bleve
  client --> api
```

## Scheduling

Feeds are listed in `feeds.yaml`, each with its language and an optional fetch interval (default 5 minutes).
Every article takes the language of its feed.
The scheduler keeps them in a Valkey sorted set scored by next fetch time.
For each due feed it publishes one job to `FETCH` and pushes the score 600 s ahead.
`FETCH` keeps at most one pending job per feed: if the previous one is still there, NATS rejects the new one and the scheduler pushes the score ahead all the same.
A job carries the feed URL, language and interval, so fetchers do not read `feeds.yaml`.
The fetcher sets the real next fetch time when it is done, so a job that gets lost comes due again when the lease expires.

## Partitioning

A feed goes to partition `p = hash(site) mod PARTITION_COUNT`, where the site is the registrable domain.
The partition count defaults to 64. The scheduler and the fetchers must be given the same value.
Each partition has its own durable consumer.

Fetchers get a static assignment from two settings: fetcher `FETCHER_INDEX` consumes the partitions where `p % FETCHER_COUNT == FETCHER_INDEX`.
A fetcher refuses to start unless `0 <= FETCHER_INDEX < FETCHER_COUNT <= PARTITION_COUNT`.
Compose declares one service per fetcher, two by default.

To change the number of fetchers, stop **all** of them, edit the compose file and start them again.
A rolling restart would let two fetchers own the same site.
The partitions themselves do not change, so no message moves. Work in flight at the stop is redelivered.

Changing `PARTITION_COUNT` moves sites between partitions: stop the scheduler and all fetchers, and purge `FETCH` before restarting. The purged jobs are published again when their lease expires.

| Considered | Trade-off |
|---|---|
| Static assignment (chosen) | A few lines and deterministic. The partitions of a dead fetcher wait until it restarts. |
| Leases in Valkey (rejected) | Automatic failover and rebalancing, but lease renewal and expiry to build and test. |

## Fetching

- The fetcher reads the feed with a conditional GET, then the page of each article not yet `seen`.
- Each partition is worked on one job at a time.
- It respects `robots.txt` and sends at most 1 request per second per host. Before each request it takes the slot of the host in Valkey (`SET host:<name> NX PX 1000`). The partitions already keep a site on one fetcher, but an article can be on another host than its feed: the slot holds the limit across fetchers and restarts.
- It only connects to public addresses, so a link in a feed cannot reach Valkey or an admin port.
- A job handles at most 20 new articles, so a large feed does not keep its fetcher busy.
- A feed with many new articles can outlast `AckWait`, so the fetcher sends in-progress acks while it works.
- The article ID is the SHA-256 of its canonical URL: lowercase host, no fragment, no tracking parameter (`utm_*`, `at_*`, `traffic_source`, `fbclid`). That is also the URL fetched.
- `robots.txt` applies to the targets of redirects too.
- NATS accepts messages up to 8 MB (`nats.conf`). A larger article has its text, then its summary, cut to fit.
- If no text can be extracted from a page, or less than 500 bytes of it (a bot challenge, a video player), the article is published with the title and summary from the feed.
- A page the site refuses (401, 403, 451, or disallowed by `robots.txt`) is not read: the article is published with the title and summary from the feed.
- Another permanent failure (other 4xx except 408 and 429, non-public address) is logged and marked `seen`. A transient one is not, and is retried. It does not count towards the 20.

When a job is over, the fetcher sets the next fetch of the feed:

| Outcome | Next fetch | `ETag` / `Last-Modified` saved |
|---|---|---|
| Every article handled | after the feed interval | yes |
| New articles left over | now | no |
| A transient failure | in 30 s | no |

Saving them only for a fully handled feed matters: the server would otherwise answer "not modified" and the articles left would never be read.

## Write order and failure behaviour

1. The fetcher publishes the article to `ARTICLES` and waits for the ack.
2. It then sets `seen:<id>`.
3. Once the job is over, it saves the validators of the feed, acks the `FETCH` message, then sets the next fetch time. The ack comes first: while the job is pending, the scheduler would push the feed 600 s ahead. A failed article does not hold the job back, the schedule brings the feed again.
4. An indexer writes a batch of articles (100, or what arrived within 1 s) and the sequence of the last one in a single Bleve batch. It reads `ARTICLES` from that position and acks nothing, so the index and the position cannot disagree. A batch that fails stops the reading, which starts again from the stored position.

| Failure | Effect |
|---|---|
| Fetcher crashes | Its sites pause until Compose restarts it. Unacked jobs are redelivered; an article published but not yet `seen` is published again and upserted. |
| Indexer crashes | Query the other one. On restart it resumes from the position stored in its index. |
| Indexer loses its volume | It starts with an empty index, hence no position, and replays `ARTICLES` (the last 30 days). It answers with partial results meanwhile. |
| `ARTICLES` is full | `DiscardNew` rejects the publish, the article is not marked `seen` and is retried later. |
| Valkey crashes | Ingestion stops until it is back. Writes lost from the AOF only cause refetches. Search is not affected. |
| NATS crashes | Ingestion stops until it is back. Search is not affected, even by an indexer restart. |

The guarantee covers process crashes, not the loss of a machine or of the NATS volume.
An article that leaves its feed before a failed fetch could be retried is missed.

## Search

Each indexer serves the API on its own port. There is no load balancer: a client that cannot reach one calls the other.

`GET /search?q=<query>&lang=<code>&limit=<n>` (limit: default 10, maximum 50) returns for each result the title, URL, source, language, publication date, snippet and score.
The snippet is HTML: the matched words are in `<mark>` and the rest is escaped.
An empty `q`, an unknown `lang` or a `limit` outside 1 to 50 is a 400.

Ranking is BM25 on title and text, with the title weighted twice, multiplied by a freshness factor `0.5 + 0.5 * 2^(-age / 48h)`: an old article keeps at least half of its relevance score.
The factor is applied inside Bleve to every match, with a custom score query.
An article without a publication date, or with one after its fetch or before 1900, takes its fetch time.

### Languages

English (`en`) and French (`fr`) are supported.
Each language has its own title and text fields (`title_en`, `text_fr`…) with its Bleve analyzer (stemming, stop words), for both indexing and querying.
With `lang`, only the fields of that language are searched, so only its articles are returned.
Without it, the same query searches the fields of every language, each with its own analyzer, after dropping the stop words of all of them: `the` is rare in French and would otherwise outweigh the other words. A word that is a stop word in one language, such as the French `son`, is only searched with `lang`.

An unknown language is rejected: at startup in `feeds.yaml`, with a 400 in the API.
Adding a language changes the index mapping, so the index must be rebuilt.

The two indexers consume independently, so their results can differ for a short while.

## Trying the API

`make up` starts the stack. Give the fetchers a minute or two to collect the first articles, then search either indexer:

| Indexer | Swagger UI | API |
|---|---|---|
| `indexer-0` | <http://127.0.0.1:8080/swagger> | `http://127.0.0.1:8080/search` |
| `indexer-1` | <http://127.0.0.1:8081/swagger> | `http://127.0.0.1:8081/search` |

In Swagger UI, fill `q` and click **Execute**. From a terminal:

```sh
curl 'http://127.0.0.1:8080/search?q=climate&lang=en&limit=5'
```

The OpenAPI description is written by hand in `api/swagger/openapi.yaml`, served at `/openapi.yaml`: a change to the API updates it.
The page loads Swagger UI from a CDN, so the browser needs internet access.

## Operations

`docker compose` runs one NATS, one Valkey, one scheduler, the fetchers and two indexers, with `restart: unless-stopped`.
Every binary serves `/metrics`, `/debug/pprof/`, `/healthz` and `/readyz` on an admin port that is not published outside Compose.
Each setting is a flag or the matching environment variable (`--nats-url` or `NATS_URL`); `--help` lists them.
Metric names start with the name of the binary, for example `scheduler_jobs_total`.

## What is left out

- **Highly available infrastructure:** NATS, Valkey and the scheduler are single instances. Next step: a 3-node NATS cluster with replicated streams, and Valkey with failover.
- **Automatic failover and rebalancing of fetchers:** see [Partitioning](#partitioning).
- **Index sharding:** two full copies give availability and read throughput, not capacity.
- **Load balancer** in front of the indexers.
- **JavaScript rendering and query understanding.**
- **Language detection:** the language is declared per feed.
