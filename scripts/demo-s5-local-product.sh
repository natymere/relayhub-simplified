#!/usr/bin/env sh
set -eu

script_dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
repo_dir="$(CDPATH= cd -- "$script_dir/.." && pwd)"
base_url="${RELAYHUB_BASE_URL:-http://localhost:8080}"
COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-relayhub-s5-local-demo-$$}"
export COMPOSE_PROJECT_NAME

cleanup() {
  (cd "$repo_dir" && docker compose down -v --remove-orphans)
}
trap cleanup EXIT INT TERM

"$repo_dir/scripts/demo-s4-reliability.sh"

(
  cd "$repo_dir"
  docker compose down -v --remove-orphans
  docker compose up --build --wait
)

RELAYHUB_BASE_URL="$base_url" RELAYHUB_REPO_DIR="$repo_dir" python3 - <<'PY'
import json
import os
import pathlib
import time
import urllib.error
import urllib.request
import uuid

base = os.environ["RELAYHUB_BASE_URL"]

def request(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(
        base + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=10) as response:
        payload = response.read()
        return None if not payload else json.loads(payload)

def create_destination(event_type, path):
    request("POST", "/destinations", {
        "name": event_type,
        "mockPath": path,
        "eventTypes": [event_type],
        "signingVersion": "v1",
    })

def submit(event_type, tenant_id, idempotency_key):
    return request("POST", "/events", {
        "tenantId": tenant_id,
        "idempotencyKey": idempotency_key,
        "eventType": event_type,
        "payload": {"milestone": "S5", "scenario": event_type},
    })

def await_status(delivery_id, expected, timeout=30):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = request("GET", f"/deliveries/{delivery_id}")
        if last["status"] == expected:
            return last
        time.sleep(0.1)
    raise AssertionError(f"{delivery_id} did not reach {expected}; last={last}")

health = request("GET", "/actuator/health/readiness")
assert health["status"] == "UP", health

suffix = uuid.uuid4().hex
success_type = f"s5.success.{suffix}"
retry_type = f"s5.retry.{suffix}"
dead_type = f"s5.dead.{suffix}"
create_destination(success_type, "/mock/s5-success")
create_destination(retry_type, "/mock/transient-once")
create_destination(dead_type, "/mock/status-400")

tenant = str(uuid.uuid4())
key = "s5-duplicate-" + suffix
accepted = submit(success_type, tenant, key)
duplicate = submit(success_type, tenant, key)
assert duplicate["eventId"] == accepted["eventId"]
assert duplicate["idempotentReplay"] is True
success_id = accepted["deliveries"][0]["deliveryId"]
await_status(success_id, "SUCCEEDED")

retry_id = submit(retry_type, str(uuid.uuid4()), "s5-retry-" + suffix)["deliveries"][0]["deliveryId"]
retry = await_status(retry_id, "SUCCEEDED")
assert retry["attemptCount"] == 2, retry

dead_id = submit(dead_type, str(uuid.uuid4()), "s5-dead-" + suffix)["deliveries"][0]["deliveryId"]
dead = await_status(dead_id, "FAILED_PERMANENT")
assert dead["deadLetter"]["reasonCode"] == "HTTP_400", dead

for meter in (
    "relayhub.delivery.pending",
    "relayhub.delivery.pending.oldest.age.seconds",
    "relayhub.delivery.worker.saturation",
    "relayhub.delivery.retry.backlog",
    "relayhub.outbox.backlog",
    "relayhub.deadletters.count",
    "relayhub.kafka.consumer.lag.max",
):
    metric = request("GET", f"/actuator/metrics/{meter}")
    assert metric["name"] == meter, metric

print("S5 local product scenarios passed")
print(json.dumps({
    "successDeliveryId": success_id,
    "retryDeliveryId": retry_id,
    "deadLetterDeliveryId": dead_id,
}, indent=2))
output = pathlib.Path(os.environ["RELAYHUB_REPO_DIR"]) / "target/s5-local-product.json"
output.parent.mkdir(parents=True, exist_ok=True)
output.write_text(json.dumps({"successDeliveryId": success_id}) + "\n")
PY

(
  cd "$repo_dir"
  docker compose stop -t 10 app
  docker compose start app
)

attempt=0
until curl --fail --silent "$base_url/actuator/health/readiness" >/dev/null; do
  attempt=$((attempt + 1))
  if [ "$attempt" -ge 60 ]; then
    echo "app did not become ready after restart" >&2
    exit 1
  fi
  sleep 1
done

RELAYHUB_BASE_URL="$base_url" RELAYHUB_REPO_DIR="$repo_dir" python3 - <<'PY'
import json
import os
import pathlib
import urllib.request

state = json.loads(
    (pathlib.Path(os.environ["RELAYHUB_REPO_DIR"]) / "target/s5-local-product.json").read_text()
)
with urllib.request.urlopen(
    os.environ["RELAYHUB_BASE_URL"] + "/deliveries/" + state["successDeliveryId"],
    timeout=10,
) as response:
    delivery = json.load(response)
assert delivery["status"] == "SUCCEEDED", delivery
PY

echo "S5 Compose restart preserved durable product state"
