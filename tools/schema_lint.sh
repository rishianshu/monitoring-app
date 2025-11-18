#!/bin/sh
set -eu

repo_root=$(cd "$(dirname "$0")/.." && pwd)
readme_path="${README_PATH:-$repo_root/README.md}"
missing=0

if [ ! -f "$readme_path" ]; then
  printf 'missing README: %s\n' "$readme_path" >&2
  exit 1
fi

require_marker() {
  marker=$1
  if ! grep -Fq "$marker" "$readme_path"; then
    printf 'missing README marker: %s\n' "$marker" >&2
    missing=1
  fi
}

require_file() {
  rel_path=$1
  if [ ! -s "$repo_root/$rel_path" ]; then
    printf 'missing slug artifact: %s\n' "$rel_path" >&2
    missing=1
  fi
}

require_file README.md
require_file Makefile
require_file tools/schema_lint.sh
require_file scripts/env_check.sh
require_file configs/topology.yaml
require_file configs/rules.yaml

while IFS= read -r marker; do
  [ -z "$marker" ] && continue
  require_marker "$marker"
done <<'MARKERS'
What it does (today)
Architecture & modes
Prerequisites
Quickstart
Configuration
Project layout
Build, test, run
Troubleshooting
Roadmap
MARKERS

if [ "$missing" -ne 0 ]; then
  exit 1
fi

printf 'schema lint: ok\n'
