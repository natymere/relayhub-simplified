#!/usr/bin/env sh
set -eu

script_dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
repo_dir="$(CDPATH= cd -- "$script_dir/.." && pwd)"
COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-relayhub-s5-capacity-demo-$$}"
export COMPOSE_PROJECT_NAME

cleanup() {
  (cd "$repo_dir" && docker compose down -v --remove-orphans)
}
trap cleanup EXIT INT TERM

(
  cd "$repo_dir"
  docker compose down -v --remove-orphans
  RELAYHUB_DELIVERY_WORKER_THREADS=4 \
  RELAYHUB_DELIVERY_QUEUE_CAPACITY=20 \
  RELAYHUB_KAFKA_MAX_POLL_RECORDS=20 \
  RELAYHUB_MOCK_RECEIVER_SLOW_RESPONSE_MS=250 \
    docker compose up --build --wait
)

python3 "$repo_dir/scripts/load-s5-capacity.py" \
  --base-url http://localhost:8080 \
  --workers 4 \
  --duration "${RELAYHUB_CAPACITY_PHASE_SECONDS:-6}" \
  --output "$repo_dir/target/s5-capacity-report.json"

echo "S5 capacity evidence written to target/s5-capacity-report.json"
