#!/usr/bin/env sh
set -eu

script_dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
repo_dir="$(CDPATH= cd -- "$script_dir/.." && pwd)"
maven_repo="${RELAYHUB_MAVEN_REPO:-$repo_dir/.m2/repository}"

(
  cd "$repo_dir"
  mvn -q \
    -Dmaven.repo.local="$maven_repo" \
    -Dtest=com.relayhub.queue.KafkaReliabilityIntegrationTest,com.relayhub.queue.InvalidKafkaMessageIntegrationTest,com.relayhub.delivery.DeliveryLeaseRecoveryIntegrationTest,com.relayhub.outbox.OutboxLeaseRecoveryTest \
    test
)
