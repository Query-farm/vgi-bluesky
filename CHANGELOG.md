# Changelog

## 0.5.1 (2026-11-29)

- Container image for Orchard hosting: `ghcr.io/query-farm/vgi-bluesky:0.5.1` (also `:X.Y` and `:latest`),
  multi-arch (amd64 + arm64), cosign-signed. One image serves HTTP on `$PORT` by default
  (`docker run IMAGE`) and stdio (`docker run -i IMAGE stdio`); it runs as an unprivileged user
  with a writable home. Published by the new tag-driven `docker-publish.yml` workflow, which
  reuses the tag commit's passing CI run; `ci.yml` is now callable (`workflow_call`).

## 0.5.0 (2026-11-25)

- Speaks VGI protocol 3.4: require vgi-python `>=0.55.2,<0.56`; uv.lock re-locked. This release
  needs Haybarn 2.0.1 (or stock DuckDB 2.0 with `INSTALL vgi FROM query_farm`): Haybarn 2.0.0
  loads a 3.3 `vgi` extension that cannot attach it.
- SQL tests run on haybarn-unittest 2.0.1rc3 (CI and Makefile).
- `serve` extra includes `vgi-python[http,oauth]` for Orchard hosted mode.

## 0.4.2 (2026-11-16)

- Python 3.14: the floor, CI and tooling move to Python 3.14.
- SQL tests: an offline test/sql suite (5 files) runs through DuckDB against a local mock of the API, over the stdio, launch and http transports (`make test-sql`, CI `integration` matrix).

## 0.4.1 (2026-11-16)

- Bump vgi-python to 0.52.2.

### Fixed

- `jetstream` dropped every operation after the first of a multi-op commit
  (a post's threadgate and postgate, say): it treated `time_us` as unique, but
  Jetstream stamps all the ops of one commit with the same `time_us` — 1–7% of
  events. Reconnects now resume *at* the cursor and drop replayed events by
  content, and a scan ended by `max_events` or `seconds` finishes the commit
  it is in, so `cursor => <last time_us>` still resumes without a gap.

### Changed

- `jetstream(seconds => N)` now counts the N seconds from when the connection
  opens, not from the first tick, so a slow handshake or a failover no longer
  eats the budget (a 3-second scan behind a slow connect returned no rows).
  Connecting stays separately bounded: a 10-second timeout per attempt, with
  failover between Jetstream instances for a live read.

## 0.4.0

### Changed

- Speaks VGI protocol 3.3, which the published vgi extension now requires; 3.2
  extensions are incompatible. Dependencies: vgi-python 0.51.0.
- The `trends` table is unchanged; `all_trends()` stays a public table
  function (it is also listed in the schema functions).
- The end-to-end streaming tests read through `con.sql(...).to_arrow_reader()`:
  on Haybarn 2.0 a DB-API `execute(...).to_arrow_reader()` materializes the
  whole result first, so an endless Jetstream listen never returned.

## 0.3.1

### Fixed

- Filtering `jetstream` by collection failed with "'numpy' is required for this
  operation": DuckDB's filter evaluator needs numpy for that predicate, and
  vgi-python's `duckdb` extra doesn't install it. numpy is now a direct
  dependency.

## 0.3.0

### Changed

- Speaks VGI protocol 3.2, which the published vgi extension (Haybarn 2.0)
  now requires; 0.2.0 is rejected by it. Dependencies: vgi-python 0.50.0,
  vgi-rpc 0.53.1; dev: haybarn 2.0.
- The `trends` table declares its primary key and NOT NULL column as
  constraint records.
- The catalog carries a one-sentence `vgi.subtitle` for listings.

## 0.2.0

### Changed

- Errors carry vgi-rpc's error model (`error_code`, `error_kind`,
  `error_details`), so a client can tell a bad argument from a rate limit from
  an outage without reading the message:

  | Error | Code | Kind | Details |
  |---|---|---|---|
  | Unknown actor | `NOT_FOUND` | `bluesky.actor_not_found` | `ResourceInfo`; the "Did you mean" suggestion as `LocalizedMessage`; each match's profile as a `Help` link |
  | Malformed actor, post or feed reference; Jetstream limits | `INVALID_ARGUMENT` | `bluesky.invalid_argument` | `BadRequest` naming the argument |
  | Handle in a post/feed URL that resolves to nothing | `NOT_FOUND` | `bluesky.actor_not_found` | `ResourceInfo` |
  | Bluesky HTTP 400 / 401 / 403 / 404 / 429 / 5xx | `INVALID_ARGUMENT` / `UNAUTHENTICATED` / `PERMISSION_DENIED` / `NOT_FOUND` / `RESOURCE_EXHAUSTED` / `UNAVAILABLE` | — | `ErrorInfo` with the XRPC method and Bluesky's error name; `RetryInfo` on a 429 that says how long to wait |
  | Jetstream unreachable | `UNAVAILABLE` | — | — |

  Error classes keep their Python bases (`ValueError`, `ConnectionError`), so
  existing `except` clauses still match.
- Dependencies: vgi-python 0.43.1, vgi-rpc 0.50.1 (now declared directly),
  websockets 17.2; dev: ruff 0.17.


### Changed

- A wrong actor now fails with a clear error instead of a raw XRPC one, in
  `author_feed`, `followers`, `follows` and `actor_feeds`:
  `ActorNotFoundError: No Bluesky account 'medriscoll.bsky.social'. Did you mean
  'medriscoll.com' (Mike Driscoll)?` — the suggestion comes from one account
  search, made only when the lookup has already failed. A malformed actor
  raises `InvalidActorError` listing the accepted forms. Every other Bluesky
  error now reads `Bluesky <method> failed (HTTP <status>): <error>: <message>`
  rather than the raw JSON body.

### Documentation

- README recipes: posts from an author (latest, last week, most-liked, media
  only, on a topic, several authors, live by DID) and listening to the firehose
  for a topic (keyword, hashtag, replay, volume per minute, endless).
- A live topic listen from a DuckDB client also needs
  `SET enable_caching_operators = false`: `FILTER` caches output chunks of 64
  rows or fewer until it has a full vector, so a keyword match over an endless
  scan otherwise delivers nothing. Covered by an end-to-end test.

## 0.1.0

First release: a read-only VGI worker over Bluesky's public AppView and its
Jetstream firehose, laid out after `vgi-kalshi`, on current dependencies
(vgi-python 0.37, vgi-rpc 0.47, Python 3.13+).

### Surface

- `trends` table (backed by `all_trends`).
- Lookups, blended and `LATERAL`-composable, batched 25 to a request:
  `profile`, `post`, `thread`.
- Listings, streamed one API page per tick: `search_actors`, `followers`,
  `follows`, `author_feed`, `likes`, `reposted_by`, `quotes`, `feed`,
  `popular_feeds`, `actor_feeds`.
- `search_posts`, one page of up to 100 hits, with filter pushdown on
  `author_handle`, `created_at` and `indexed_at`.
- `jetstream()` — the whole network's events via Jetstream. Bounded by `seconds`
  (default 10), `max_events`, a `LIMIT` or an upper bound on `event_time`, or
  endless with `seconds => 0`; batches close at `batch_events` or `batch_ms`.
  Filtered by `collections` (with `.*` wildcards) and `dids`, or by pushed-down
  `collection`/`did` equality; replayable over the ~36 hours Jetstream buffers.
  `cursor` resumes *after* the `time_us` it names, so chained polls are gapless
  and duplicate-free, and a call with a cursor never fails over to another
  instance.

### Findings baked into the design

- `searchPosts` is refused (403) on `public.api.bsky.app` and served
  anonymously by `api.bsky.app` — but only its first page; any anonymous
  request carrying a cursor is also a 403.
- `getPosts` answers 500 to a handle-authority AT-URI, so post references are
  canonicalised to DIDs first.
- vgi-python evaluates pushed-down filters with an in-process DuckDB engine, so
  it is installed with its `haybarn` extra.
- Jetstream's cursor is inclusive, `time_us` is strictly increasing, and a
  collection filter still delivers identity and account events.
- websockets' `close()` waits its full 10-second timeout against a live
  firehose; sockets close on a background thread with a half-second timeout.
- DuckDB clients hold a streaming result until `streaming_buffer_size` (~1 MB)
  fills; `SET streaming_buffer_size = '1KB'` before consuming a live
  `jetstream()` scan.
- The AppView compresses with gzip and ignores Brotli, so no Brotli dependency.
- vgi-lint 0.82 requires agent-task graders to live outside the catalog, in
  `vgi-agent-tests.yaml`.
