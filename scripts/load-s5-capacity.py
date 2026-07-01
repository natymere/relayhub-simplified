#!/usr/bin/env python3
"""Generate calibrated S5 load and record bounded-capacity evidence."""

import argparse
import json
import pathlib
import time
import urllib.parse
import urllib.request
import uuid


def request(base_url, method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(
        base_url + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=10) as response:
        payload = response.read()
        return None if not payload else json.loads(payload)


def metric(base_url, name, tag=None):
    path = "/actuator/metrics/" + urllib.parse.quote(name, safe=".")
    if tag:
        path += "?" + urllib.parse.urlencode({"tag": tag})
    payload = request(base_url, "GET", path)
    return {entry["statistic"]: entry["value"] for entry in payload["measurements"]}


def submit(base_url, event_type, sequence):
    accepted = request(base_url, "POST", "/events", {
        "tenantId": str(uuid.uuid4()),
        "idempotencyKey": f"capacity-{event_type}-{sequence}-{uuid.uuid4()}",
        "eventType": event_type,
        "payload": {"sequence": sequence, "scenario": "s5-capacity"},
    })
    return accepted["deliveries"][0]["deliveryId"]


def wait_for_deliveries(base_url, delivery_ids, timeout=30):
    remaining = set(delivery_ids)
    deadline = time.time() + timeout
    while remaining and time.time() < deadline:
        completed = set()
        for delivery_id in remaining:
            delivery = request(base_url, "GET", f"/deliveries/{delivery_id}")
            status = delivery["status"]
            if status == "SUCCEEDED":
                completed.add(delivery_id)
            elif status in ("FAILED_PERMANENT", "DEAD_LETTERED", "CANCELLED"):
                raise AssertionError(f"capacity delivery {delivery_id} ended as {status}")
        remaining -= completed
        if remaining:
            time.sleep(0.1)
    if remaining:
        raise AssertionError(f"{len(remaining)} capacity deliveries did not complete before timeout")


def wait_for_metrics_drain(base_url, timeout=10):
    deadline = time.time() + timeout
    while time.time() < deadline:
        snapshot = sample(base_url)
        if all(
            snapshot[name] == 0
            for name in (
                "relayhub.delivery.pending",
                "relayhub.delivery.queue.depth",
                "relayhub.delivery.inflight",
                "relayhub.delivery.retry.backlog",
            )
        ):
            return snapshot
        time.sleep(0.25)
    raise AssertionError("capacity metrics did not report a fully drained system")


def sample(base_url):
    names = (
        "relayhub.delivery.pending",
        "relayhub.delivery.pending.oldest.age.seconds",
        "relayhub.delivery.queue.depth",
        "relayhub.delivery.inflight",
        "relayhub.delivery.worker.saturation",
        "relayhub.delivery.retry.backlog",
        "relayhub.kafka.consumer.lag.max",
    )
    return {
        "timestamp": time.time(),
        **{name: metric(base_url, name).get("VALUE", 0) for name in names},
    }


def run_phase(base_url, event_type, label, rate, duration, sequence):
    interval = 1.0 / rate
    started = time.monotonic()
    next_submission = started
    next_sample = started
    samples = []
    delivery_ids = []
    submitted = 0
    while time.monotonic() - started < duration:
        now = time.monotonic()
        if now >= next_submission:
            delivery_ids.append(submit(base_url, event_type, sequence + submitted))
            submitted += 1
            next_submission += interval
        if now >= next_sample:
            samples.append(sample(base_url))
            next_sample += 1.0
        time.sleep(min(0.01, max(0, next_submission - time.monotonic())))
    samples.append(sample(base_url))
    return {
        "label": label,
        "arrivalRatePerSecond": rate,
        "durationSeconds": duration,
        "submitted": submitted,
        "actualArrivalRatePerSecond": submitted / duration,
        "samples": samples,
    }, delivery_ids, sequence + submitted


def values(phase, metric_name):
    return [item[metric_name] for item in phase["samples"]]


def verify_stable_phase(phase, estimated_capacity, maximum_age_growth):
    actual_rate = phase["actualArrivalRatePerSecond"]
    if actual_rate >= estimated_capacity:
        raise AssertionError(
            f"{phase['label']} phase generated {actual_rate:.2f}/s, "
            f"which is not below estimated capacity {estimated_capacity:.2f}/s"
        )
    ages = values(phase, "relayhub.delivery.pending.oldest.age.seconds")
    age_growth = max(ages) - min(ages)
    if age_growth > maximum_age_growth:
        raise AssertionError(
            f"{phase['label']} phase oldest-pending age grew by {age_growth:.2f}s; "
            "backlog was not stable"
        )
    phase["observedOldestPendingAgeGrowthSeconds"] = age_growth


def verify_overloaded_phase(phase, estimated_capacity):
    actual_rate = phase["actualArrivalRatePerSecond"]
    if actual_rate <= estimated_capacity * 1.1:
        raise AssertionError(
            f"over-capacity phase generated only {actual_rate:.2f}/s against "
            f"estimated capacity {estimated_capacity:.2f}/s"
        )
    pending = values(phase, "relayhub.delivery.pending")
    ages = values(phase, "relayhub.delivery.pending.oldest.age.seconds")
    saturation = values(phase, "relayhub.delivery.worker.saturation")
    age_growth = max(ages) - min(ages)
    if max(pending) <= 0:
        raise AssertionError("over-capacity phase did not create a PostgreSQL pending backlog")
    if max(saturation) < 0.75:
        raise AssertionError("over-capacity phase did not saturate bounded worker capacity")
    if age_growth < 1:
        raise AssertionError("over-capacity phase did not show increasing oldest-pending age")
    phase["observedOldestPendingAgeGrowthSeconds"] = age_growth


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://localhost:8080")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--duration", type=float, default=6)
    parser.add_argument("--output", default="target/s5-capacity-report.json")
    args = parser.parse_args()

    suffix = uuid.uuid4().hex
    event_type = "s5.capacity." + suffix
    request(args.base_url, "POST", "/destinations", {
        "name": event_type,
        "mockPath": "/mock/slow-capacity",
        "eventTypes": [event_type],
    })

    warmup_ids = [
        submit(args.base_url, event_type, sequence)
        for sequence in range(args.workers * 2)
    ]
    wait_for_deliveries(args.base_url, warmup_ids)
    wait_for_metrics_drain(args.base_url)

    timer = metric(
        args.base_url,
        "relayhub.delivery.attempt.duration",
        "outcome:succeeded",
    )
    mean_service_time = timer["TOTAL_TIME"] / timer["COUNT"]
    estimated_capacity = args.workers / mean_service_time

    phases = []
    sequence = args.workers * 2
    for label, factor in (("under", 0.5), ("stable", 0.9), ("over", 1.5)):
        phase, delivery_ids, sequence = run_phase(
            args.base_url,
            event_type,
            label,
            max(1.0, estimated_capacity * factor),
            args.duration,
            sequence,
        )
        phases.append(phase)
        if label == "under":
            verify_stable_phase(phase, estimated_capacity, maximum_age_growth=1)
        elif label == "stable":
            verify_stable_phase(phase, estimated_capacity, maximum_age_growth=2)
        else:
            verify_overloaded_phase(phase, estimated_capacity)
        drain_started = time.monotonic()
        wait_for_deliveries(args.base_url, delivery_ids, timeout=60)
        wait_for_metrics_drain(args.base_url)
        phase["drainSecondsAfterArrivalStopped"] = time.monotonic() - drain_started

    report = {
        "workerCount": args.workers,
        "measuredMeanAttemptSeconds": mean_service_time,
        "estimatedCapacityPerSecond": estimated_capacity,
        "phases": phases,
        "interpretation": (
            "Sustained pending age plus worker saturation indicates a capacity shortfall. "
            "Kafka position lag corroborates transport backlog but omits locally queued, "
            "leased, running, and retry-waiting work."
        ),
    }
    output = pathlib.Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
