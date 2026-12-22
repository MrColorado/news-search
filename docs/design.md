# Design

How the pipeline behaves and why. The overview and how to run it are in the [README](../README.md).

## Goals

- Fetching scales horizontally: change the number of fetchers and restart them.
- Search survives the loss of one indexer.
- A crash of any process gives duplicates at worst, never losses.
- The whole stack runs with a single `docker compose` file.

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
Each partition has its own durable consumer (`fetch-pN`, `AckWait` 60 s, `MaxAckPending` 1).

Fetchers get a static assignment from two settings: fetcher `FETCHER_INDEX` consumes the partitions where `p % FETCHER_COUNT == FETCHER_INDEX`.
A fetcher refuses to start unless `0 <= FETCHER_INDEX < FETCHER_COUNT <= PARTITION_COUNT`.

| Considered | Trade-off |
|---|---|
| Static assignment (chosen) | A few lines and deterministic. The partitions of a dead fetcher wait until it restarts. |
| Leases in Valkey (rejected) | Automatic failover and rebalancing, but lease renewal and expiry to build and test. |

## Fetching

- The fetcher reads the feed with a conditional GET, then the page of each article not yet `seen`.
- Each partition is worked on one job at a time.
- It respects `robots.txt`, redirects included, and sends at most 1 request per second per host. Before each request it takes the slot of the host in Valkey (`SET host:<name> NX PX 1000`). The partitions already keep a site on one fetcher, but an article can be on another host than its feed: the slot holds the limit across fetchers and restarts.
- It only connects to public addresses, so a link in a feed cannot reach Valkey or an admin port.
- A request times out after 10 s and reads at most 5 MiB. `robots.txt` is cached for 1 h.
- A job handles at most 20 new articles, so a large feed does not keep its fetcher busy.
- A feed with many new articles can outlast `AckWait`, so the fetcher sends in-progress acks while it works.
- The article ID is the SHA-256 of its canonical URL: lowercase host, no fragment, no tracking parameter (`utm_*`, `at_*`, `traffic_source`, `fbclid`). That is also the URL fetched.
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
They are kept in Valkey (`validators:<feedID>`, 30 days).

## Write order and failures

1. The fetcher publishes the article to `ARTICLES` and waits for the ack.
2. It then sets `seen:<id>` (30 days).
3. Once the job is over, it saves the validators of the feed, acks the `FETCH` message, then sets the next fetch time. The ack comes first: while the job is pending, the scheduler would push the feed 600 s ahead. A failed article does not hold the job back, the schedule brings the feed again.
4. An indexer writes a batch of articles (100, or what arrived within 1 s) and the sequence of the last one in a single Bleve batch. It reads `ARTICLES` from that position and acks nothing. A batch that fails stops the reading, which starts again from the stored position.

| Failure | Effect |
|---|---|
| Fetcher crashes | Its sites pause until Compose restarts it. Unacked jobs are redelivered; an article published but not yet `seen` is published again and upserted. |
| Indexer crashes | Query the other one. On restart it resumes from the position stored in its index. |
| Indexer loses its volume | It starts with an empty index, hence no position, and replays `ARTICLES` (the last 30 days). It answers with partial results meanwhile. |
| `ARTICLES` is full (1 GiB) | `DiscardNew` rejects the publish, the article is not marked `seen` and is retried later. |
| `ARTICLES` is recreated | The indexer sees another creation date and reads the new stream from the start. |
| Valkey crashes | Ingestion stops until it is back. Writes lost from the AOF only cause refetches. Search is not affected. |
| NATS crashes | Ingestion stops until it is back. Search is not affected, even by an indexer restart. |

The guarantee covers process crashes, not the loss of a machine or of the NATS volume.
An article that leaves its feed before a failed fetch could be retried is missed.

## Indexing

Bleve does most of the search work: analyzers, BM25, freshness scoring, highlighting, upsert by ID and durable batches.

The API does not wait for NATS: the stream is read in the background and, after a failure, read again 2 s later.
A message that cannot be decoded, or has no ID, supported language or fetch time, is logged and passed over.
The creation date of the stream is checked before each batch, and every 5 s when idle.

| Where the read position lives | Trade-off |
|---|---|
| In the index, written with the articles (chosen) | One source of truth, a lost volume replays by itself. NATS does not show the lag. |
| Durable consumer and acks (rejected) | NATS tracks the lag. A lost index must be detected and its consumer deleted. |

A publication date that is missing, after the fetch or before 1900 is replaced by the fetch time.
Bleve drops a date out of its range without an error, and every search matching that article would then fail.

## Ranking

BM25 on title and text, with the title weighted twice, multiplied by a freshness factor `0.5 + 0.5 * 2^(-age / 48h)`: an old article keeps at least half of its relevance score.

| Where freshness is applied | Trade-off |
|---|---|
| Inside Bleve, with a custom score query (chosen) | Applies to every match in one search. One callback per match. |
| Re-rank the 200 best BM25 matches (rejected) | Bounded cost. A recent article ranked 201st never shows. |

Bleve also weighs a score by the share of query clauses matched, and the document count of BM25 spans both languages. Both are accepted as they are.

## Languages

Each language has its own title and text fields (`title_en`, `text_fr`…) with its Bleve analyzer (stemming, stop words), so one query covers both languages.
A mapping per language was rejected: the service would have to merge the results.

Without `lang`, the stop words of every language are dropped from the query: `the` is rare in French and would otherwise outweigh the other words.
A word that is a stop word in one language only, such as the French `son`, is therefore only searched with `lang`.

Adding a language changes the index mapping, so the index must be rebuilt.

## Query limits

`q` is limited to 200 characters and a search to 2 s. The time of a search grows with the number of words, and Bleve does not watch the deadline while it builds the query, so only a limit on the length bounds it.
