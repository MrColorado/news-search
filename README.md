# news-search

A news search engine: it collects articles from RSS feeds, indexes them, and serves them through `GET /search`, ranked by relevance and freshness.
The focus is the backend: a distributed ingestion pipeline (Go, NATS JetStream, Valkey, Bleve) where a process crash can cause duplicate work, but never a lost article.

## Target architecture

```mermaid
flowchart LR
  client([client])
  sites((news sites))

  subgraph valkey["Valkey (AOF, volume)"]
    schedule[("schedule: sorted set of feeds")]
    seen[("seen:id, SET NX EX 30d")]
    hostlast[("host:last fetch time")]
  end

  subgraph nats["NATS JetStream: FETCH WorkQueue, ARTICLES Limits 30 days, DiscardNew, bounded, file storage"]
    FETCH[["stream FETCH: subjects fetch.p.feedID, one message per feed, p = hash(site) mod 64"]]
    ARTICLES[["stream ARTICLES: subject articles"]]
  end

  subgraph proc["indexer process x 2, one full index each"]
    indexer["indexer: batches, upsert by ID, ack after write"]
    bleve[("Bleve index, BM25, volume")]
    api["GET /search: BM25 x freshness"]
  end

  scheduler["scheduler"] -- "due feeds, 600 s lease" --> FETCH
  scheduler <--> schedule
  FETCH -- "consumers fetch-pN, AckWait 60s, MaxAckPending 16" --> fetcher["fetchers x N: robots.txt, 1 req/s per host"]
  fetcher -- "conditional GET, article pages" --> sites
  fetcher -- "1. publish, wait for ack" --> ARTICLES
  fetcher -- "2. then SET seen" --> seen
  fetcher -- "next fetch time" --> schedule
  fetcher --> hostlast
  ARTICLES -- "one consumer per indexer" --> indexer
  indexer --> bleve
  api --> bleve
  client --> api
```
