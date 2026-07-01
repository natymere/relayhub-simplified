#!/usr/bin/env sh
set -eu

script_dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
repo_dir="$(CDPATH= cd -- "$script_dir/.." && pwd)"
clean=false
seed=true

usage() {
  cat <<'EOF'
Usage: scripts/start-local.sh [--clean] [--no-seed]

Starts PostgreSQL, Kafka, and RelayHub and leaves them running.

  --clean    Remove existing containers and the PostgreSQL volume first.
  --no-seed  Start the stack without inserting the fixed demo destinations.
EOF
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --clean)
      clean=true
      ;;
    --no-seed)
      seed=false
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
  shift
done

if ! command -v docker >/dev/null 2>&1; then
  echo "docker is required" >&2
  exit 1
fi
if ! command -v curl >/dev/null 2>&1; then
  echo "curl is required" >&2
  exit 1
fi

cd "$repo_dir"

if [ "$clean" = true ]; then
  docker compose down -v --remove-orphans
fi

docker compose up --build -d --wait

if [ "$seed" = true ]; then
  docker compose exec -T postgres \
    psql -U relayhub -d relayhub -v ON_ERROR_STOP=1 \
    < "$script_dir/dev-seed.sql"
fi

readiness="$(curl --fail --silent http://localhost:8080/actuator/health/readiness)"
case "$readiness" in
  *'"status":"UP"'*) ;;
  *)
    echo "RelayHub readiness check returned: $readiness" >&2
    exit 1
    ;;
esac

docker compose ps

cat <<'EOF'

RelayHub is ready at http://localhost:8080

Seeded event types:
  demo.success    -> succeeds
  demo.retry      -> returns 503 once, then succeeds
  demo.permanent  -> returns 400 and fails permanently
  demo.exhausted  -> returns 503 until retry exhaustion

Submit an event:
  curl -fsS -X POST http://localhost:8080/events \
    -H 'Content-Type: application/json' \
    -d '{"tenantId":"11111111-1111-1111-1111-111111111111","idempotencyKey":"local-demo-1","eventType":"demo.success","payload":{"invoiceId":"invoice-1001"}}'

Operational endpoints:
  http://localhost:8080/actuator/health/readiness
  http://localhost:8080/actuator/metrics
  http://localhost:8080/mock/received

Stop while preserving PostgreSQL data:
  docker compose down

Stop and delete PostgreSQL data:
  docker compose down -v
EOF
