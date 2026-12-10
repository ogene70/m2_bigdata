#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$repo_root"
docker compose run --rm dbt dbt build --profiles-dir /usr/app/profiles
