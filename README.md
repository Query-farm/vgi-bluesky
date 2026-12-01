<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">vgi-bluesky</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-bluesky/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-bluesky/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-bluesky/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-bluesky?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/bluesky/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="License: MIT"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-bluesky</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

[Bluesky](https://bsky.app) in DuckDB with SQL: posts, threads, profiles, followers,
likes, feeds, trending topics and the live firehose, as SQL tables. No credentials
needed: everything comes from Bluesky's public API and its Jetstream firehose, and
the worker is read-only, so it can't post, like, follow or change anything.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/bluesky/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'bluesky' AS bluesky (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-bluesky@v0.5.1 vgi-bluesky'
);

-- The trends table is populated and ranked from 1.
SELECT min(rank) = 1 AND count(*) > 0 FROM bluesky.main.trends;

-- The `trends` table and the `all_trends` function behind it have the same
-- shape.
SELECT (SELECT count(*) FROM bluesky.main.trends) > 0 AND (
  SELECT count(*) FROM bluesky.main.all_trends()
) > 0;

-- A handle resolves to the account's permanent DID.
SELECT did FROM bluesky.main.profile('bsky.app');
```

## Documentation

- **[Orchard: vgi-bluesky](https://query.farm/products/orchard/connectors/bluesky/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/bluesky/#catalog): the full list of functions and tables with their arguments and columns.
- [Executed notebooks](notebooks/README.md): worked analyses using the published worker.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

MIT, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
