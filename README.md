# RelayHub

RelayHub is a production-shaped at-least-once webhook delivery platform. The current
implementation covers Milestone 3 transactional outbox publication: the API can
register configured local mock destinations, accept tenant-scoped events idempotently,
create delivery jobs, snapshots, initial runs, and transactional outbox rows, and query
accepted event and delivery state. The dispatcher leases due outbox rows, publishes
versioned Kafka records, and marks broker-acknowledged rows with fenced updates. Worker
consumption, retry handling, HTTP delivery, replay, and Kubernetes are later milestones
and are not implemented yet.

## Verification Commands

Use Java 21 when running Maven:

```sh
JAVA_HOME=/Library/Java/JavaVirtualMachines/temurin-21.jdk/Contents/Home mvn -q verify
```

Start the local PostgreSQL and Kafka dependencies:

```sh
docker compose up -d postgres kafka
```

Local Kafka topics are declared by the dispatcher with single-node development
defaults: `webhook.delivery.requested.v1` and `webhook.delivery.deadletter.v1`, three
partitions each, replication factor `1`, `min.insync.replicas=1`, and retention of seven
days for requested records and thirty days for dead-letter records. The dispatcher
producer uses `acks=all` and idempotence. Local development Kafka uses plaintext
listeners without topic ACLs; production ACL policy is deferred to the later security
and deployment milestones.

Apply migrations and the explicit development seed after the database is running:

```sh
scripts/dev-seed.sh
```

The seed command only creates a demo tenant, a configured local mock destination, and
event-type subscriptions. It does not create inbound events, delivery jobs, delivery
runs, attempts, or outbox rows.
