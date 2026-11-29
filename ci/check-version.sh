#!/usr/bin/env bash
# Fail unless the release tag (e.g. v1.2.3) matches vgi_bluesky.__version__, the single source of the
# package version (pyproject.toml reads it via hatch). Called by docker-publish.yml on a tag push.
set -euo pipefail
tag="${1:?usage: check-version.sh <tag>}"
want="${tag#v}"
have="$(sed -n -E 's/^__version__ = "([^"]+)"/\1/p' vgi_bluesky/__init__.py | head -1)"
[ "$want" = "$have" ] || { echo "tag $tag != vgi_bluesky.__version__ $have" >&2; exit 1; }
echo "version OK: $have"
