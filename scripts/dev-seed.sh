#!/usr/bin/env sh
set -eu

database_url="${RELAYHUB_DATABASE_URL:-postgresql://relayhub:relayhub@localhost:5432/relayhub}"
jdbc_url="${RELAYHUB_JDBC_URL:-jdbc:postgresql://localhost:5432/relayhub}"
database_name="${RELAYHUB_DATABASE_NAME:-relayhub}"
database_user="${RELAYHUB_DATABASE_USERNAME:-relayhub}"
database_password="${RELAYHUB_DATABASE_PASSWORD:-relayhub}"
script_dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
repo_dir="$(CDPATH= cd -- "$script_dir/.." && pwd)"
maven_repo="${RELAYHUB_MAVEN_REPO:-$repo_dir/.m2/repository}"

(
  cd "$repo_dir"
  mvn -q \
    -N \
    -Dmaven.repo.local="$maven_repo" \
    -Dflyway.url="$jdbc_url" \
    -Dflyway.user="$database_user" \
    -Dflyway.password="$database_password" \
    -Dflyway.locations="filesystem:$repo_dir/libs/relayhub-db/src/main/resources/db/migration" \
    flyway:migrate
)

if command -v psql >/dev/null 2>&1; then
  psql "$database_url" -v ON_ERROR_STOP=1 -f "$script_dir/dev-seed.sql"
else
  docker compose exec -T postgres psql \
    -U "$database_user" \
    -d "$database_name" \
    -v ON_ERROR_STOP=1 \
    -f - < "$script_dir/dev-seed.sql"
fi
