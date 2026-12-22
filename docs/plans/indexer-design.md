# Indexer design

## Intent

An `indexer` binary that writes the articles of the `ARTICLES` stream to its own Bleve index and serves `GET /search` from it.
A crash gives duplicates, never losses. As much of the search work as possible is left to [Bleve](https://github.com/blevesearch/bleve) v2.6.
The architecture is in the [README](../../README.md); this document only adds or changes what follows.

Non-goals: load balancer, index sharding, pruning old articles, query syntax or understanding, pagination.

## Approaches

Freshness ranking:

| Approach | Trade-off |
|---|---|
| Inside Bleve with `CustomScoreQuery` (chosen) | Applies to every match in one search. Recent API, one callback per match. |
| Re-rank the 200 best BM25 matches in the service | Bounded cost. A recent article ranked 201st never shows, and the sort is ours. |

Languages:

| Approach | Trade-off |
|---|---|
| One field per language: `title_en`, `text_en`, `title_fr`, `text_fr` (chosen) | One query covers both languages and each field has its own BM25 statistics. |
| One document mapping per language, one query per language | Fields keep one name, but the service merges the results. |

Read position:

| Approach | Trade-off |
|---|---|
| In the index, written with the articles (chosen) | One source of truth, a lost volume replays by itself. NATS does not show the lag. |
| Durable consumer and acks | NATS tracks the lag. A lost index must be detected and its consumer deleted. |

## Division of work

| Bleve | Ours |
|---|---|
| Analyzers, BM25, boosts, freshness re-scoring, sorting, limit | The mapping and the query |
| Upsert by ID, durable batches that carry the read position | Consuming `ARTICLES` from that position |
| Highlighted, HTML-escaped snippets | The HTTP handler and the freshness formula |

## Indexing

- Consumer: ephemeral and ordered, no acks, starting after the position stored in the index.
- Gather up to 100 messages, or what arrived 1 s after the first one, and write the articles and the new position in one `Batch`. The default `unsafe_batch = false` makes `Batch` return once the data is on disk.
- A batch that fails stops the consumption, which restarts from the stored position: nothing is skipped.
- A message that cannot be decoded, or has no ID, is logged and passed over.
- A replayed article replaces the document with the same ID.

## Read position

- The position is the stream sequence of the last message written, with the creation date of the stream.
- No position, as in a new index, means reading the whole stream.
- A stream with another creation date has been recreated and numbers from 1 again: it is read from the start.
- An index that exists but cannot be opened stops the process: the volume has to be removed by hand.

## Mapping

- `ScoringModel = bm25` (Bleve defaults to TF-IDF), dynamic mapping off.
- `title_<lang>` and `text_<lang>` with the Bleve `en` or `fr` analyzer, stored. Only the pair of the article language is filled.
- `url`, `source`, `lang`: stored only. `published_at`: datetime, stored, with doc values.
- The body is the article text, or its feed summary when there is no text.
- An article without a publication date takes its fetch time.

## Search

- A disjunction of one match query per field of the requested language, or of both languages without `lang`. Titles are boosted by 2.
- The disjunction is wrapped in a `CustomScoreQuery`: `score = BM25 x (0.5 + 0.5 * 2^(-age / 48h))`. A date in the future counts as age 0.
- The formula is in `domain`. The service passes it to the repository with a single `now` per request.
- Snippet: Bleve HTML highlighter on the body; matched words are in `<mark>`, the rest is escaped.

Two Bleve behaviours are accepted as they are: a disjunction also weighs a score by the share of clauses matched, and the document count used by BM25 spans both languages.

## API

`GET /search?q=&lang=&limit=` returns `{"results": [...]}` with `title`, `url`, `source`, `lang`, `published_at`, `snippet`, `score`.

`400`: empty `q`, unknown `lang`, `limit` not a number between 1 and 50. No match is an empty list.

## Startup and operations

- The API starts first. Connecting to NATS, creating the stream and consuming are retried in the background, so a NATS outage does not stop search.
- While it replays, an indexer answers with partial results.
- `/readyz` checks the index and the NATS connection.
- Compose: `indexer-0` and `indexer-1`, one volume each, API on `127.0.0.1:8080` and `127.0.0.1:8081`.
- Metrics: `indexer_articles_total{result}` and the duration of the Bleve and NATS operations.

## Code

- `domain`: freshness factor, publication date and body fallbacks, search request and result.
- `repository`: Bleve index (open, upsert batch, position, search), NATS article consumption.
- `service`: indexing and search use cases, on interfaces.
- `api`: the `/search` handler.
- `cmd/indexer`: `--nats-url`, `--index-path`, `--api-addr`, `--admin-addr`, `--log-level`.
- `internal/testutil`: in-memory Bleve index.

## Depends on the fetcher

`EnsureArticlesStream`, the article JSON and `domain.Article` come from the [fetcher plan](fetcher.md), tasks 1 to 4. The indexer starts once they are committed.

## README changes

Per-language fields and a single query, freshness applied to every match, read position kept in the index instead of one durable consumer per indexer, batch and API limits. The "ack only after the work is durably done" rule of [AGENTS.md](../../AGENTS.md) becomes, for the indexer, "the position moves in the same write as the articles".
