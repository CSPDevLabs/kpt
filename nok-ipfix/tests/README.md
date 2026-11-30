# NetOpsKube IPFIX integration tests

`run-integration-tests.sh` validates the deployed pipeline:

1. **Workload readiness**: GoFlow2, Kafka, the consumer, and PostgreSQL are
   ready.
2. **Kafka topic**: the cluster-specific topic exists and its partition count
   can be read.
3. **End-to-end persistence**: synthetic IPFIX v10 records travel through
   GoFlow2 and Kafka and increase the PostgreSQL flow count.
4. **Dead-letter queue**: malformed JSON is rejected, committed by the
   consumer, absent from PostgreSQL, and written to `ipfix-dlq`.
5. **DLQ envelope**: the source topic, partition, offset, timestamp, failure
   stage, error type, retry count, failure time, and original payload are
   validated.
6. **KEDA autoscaling**: Kafka lag causes KEDA to scale the consumer to at
   least two ready replicas.
7. **Lag recovery**: the scaled consumers drain Kafka lag and persist the
   generated flow records.

## Test cases

### 1. Core workload readiness

**Purpose:** Ensure the pipeline is healthy before sending test data.

The test verifies that the namespace and required Deployments, StatefulSets,
and Services exist. It then waits for the GoFlow2 and consumer Deployments and
the Kafka and PostgreSQL StatefulSets to become ready.

The test passes when all four components report successful rollouts. The log
shows the ready replica counts for GoFlow2 and the consumer.

### 2. Kafka source topic

**Purpose:** Ensure GoFlow2 has a valid Kafka destination for the selected
cluster.

The test describes `ipfix-<cluster-id>` from inside the Kafka broker pod. For
`bng-1`, this is `ipfix-bng-1`.

The test passes when Kafka returns the topic description. The evidence includes
the topic name, partition count, and broker pod used for the query.

### 3. End-to-end IPFIX persistence

**Purpose:** Verify the complete normal-data path:

```text
Synthetic IPFIX -> GoFlow2 -> Kafka -> consumer -> PostgreSQL
```

The test records the initial number of PostgreSQL rows for the selected
cluster. It creates a temporary Kubernetes Job that sends valid synthetic IPFIX
v10 datagrams to the cluster-specific GoFlow2 UDP service. It then waits for
the PostgreSQL row count to increase.

The test passes when at least one new row is stored. The evidence shows the
requested message count and the PostgreSQL counts before and after generation.
Because UDP delivery is not guaranteed, the test does not require the database
increase to exactly equal the requested message count.

### 4. Invalid-message dead-letter queue

**Purpose:** Verify that malformed Kafka records are rejected safely instead
of being inserted into PostgreSQL or blocking the consumer.

The test:

1. Records the current end offset of every `ipfix-dlq` partition.
2. Publishes uniquely identified malformed JSON directly to
   `ipfix-<cluster-id>`.
3. Waits for the total DLQ end offset to increase.
4. Searches only the new DLQ offset ranges for the matching test payload.
5. Validates the DLQ envelope against the consumer contract.
6. Confirms the consumer committed an offset beyond the rejected source
   record.
7. Confirms no PostgreSQL row exists for that source topic, partition, and
   offset.

The validated DLQ envelope must contain:

- The expected `cluster_id`
- The source topic, partition, offset, and timestamp
- Failure stage `message_validation`
- Error type `JSONDecodeError`
- A non-empty error message
- Retry count `0`
- A valid failure timestamp
- The exact original malformed payload

The test passes only when all these validations succeed. The evidence logs show
the source location, failure metadata, original payload, committed consumer
offset, and PostgreSQL match count.

### 5. KEDA consumer scale-up

**Purpose:** Verify that Kafka lag causes KEDA to increase consumer replicas.

To make the result deterministic, the test records the original consumer
replica count, temporarily pauses KEDA, and scales the consumer to zero. It
sends a configurable IPFIX load and waits until Kafka lag reaches
`MIN_SCALE_LAG`. It then removes the pause annotation.

The script does not manually scale the consumer up. KEDA and its generated HPA
must perform the scale-up.

The test passes when at least `EXPECTED_SCALE_REPLICAS` consumer replicas are
ready. The defaults are a minimum lag of `1500` and at least `2` ready
replicas. The evidence shows the original, desired, ready, and expected replica
counts.

### 6. Scaled-consumer lag recovery

**Purpose:** Verify that the additional consumer replicas process the queued
records successfully.

After the KEDA scale-up, the test waits for the Kafka consumer-group lag to
reach zero. It also checks that the PostgreSQL row count increased relative to
the count recorded before load generation.

The test passes when both conditions are true. The evidence shows final Kafka
lag and PostgreSQL counts before and after the load.

### Cleanup and restoration

The script registers an exit trap before running the tests. After success or
failure, it deletes any temporary generator Job, restores the original KEDA
pause annotation, and requests the original consumer replica count.

Generated PostgreSQL flow rows and the uniquely identified DLQ record are
retained as test evidence.

## Requirements

- Ubuntu or another Linux host with Bash 4+
- Python 3 for DLQ JSON validation
- `kubectl` configured for the target cluster
- Permission to get, patch, scale, create, and delete resources in `nok-ipfix`
- Access from the cluster to pull `python:3.12-alpine` (override with
  `GENERATOR_IMAGE` when using a private registry)
- A fully deployed IPFIX cluster, including KEDA

## Run

From `nok-kpt/nok-ipfix`:

```bash
chmod +x tests/run-integration-tests.sh
./tests/run-integration-tests.sh --cluster bng-1
```

From the NetOpsKube root, the Make target runs the same script:

```bash
make test-ipfix CLUSTER_ID=bng-1
```

## Operational health check

`health-check/healthcheck.sh` is a read-only deployment diagnostic. Unlike the
integration test, it does not generate IPFIX traffic, publish malformed Kafka
records, or change consumer replicas.

Run it from `nok-kpt/nok-ipfix/tests`:

```bash
chmod +x healthcheck.sh
./healthcheck.sh
```

The canonical command from `nok-kpt/nok-ipfix` is:

```bash
./health-check/healthcheck.sh
```

It checks:

- The `nok-ipfix` namespace and configured clusters
- Kafka KRaft controller and broker StatefulSet readiness
- Kafka Service endpoints and required source/DLQ topics
- PostgreSQL StatefulSet, Services, database connectivity, and `ipfix_flows`
  table
- Every configured GoFlow2 Deployment and LoadBalancer Service
- Consumer Deployment readiness
- The `keda` namespace
- KEDA operator, metrics API server, and admission webhook Deployment readiness
- KEDA ScaledObject readiness, consumer target, and generated HPA

The health check prints `[PASS]`, `[FAIL]`, and `[WARN]` for each assertion,
followed by totals. It exits with status `1` when any critical check fails.

## Operational logs

`logs.sh` retrieves or follows component logs and can inspect Kafka topic
records. From `nok-kpt/nok-ipfix/tests`:

```bash
chmod +x logs.sh

# Recent logs from all IPFIX workloads
./logs.sh all --tail 200

# Follow a specific component
./logs.sh consumer --follow
./logs.sh goflow2 --follow
./logs.sh kafka --follow
./logs.sh kafka-controller --follow
./logs.sh postgres --follow
./logs.sh postgres-exporter --follow
./logs.sh keda --follow
```

Inspect source-topic or DLQ records:

```bash
./logs.sh topic ipfix-bng-1 \
  --from-beginning --max-messages 10

./logs.sh dlq \
  --from-beginning --max-messages 10
```

Kafka consumer options after the topic name are passed directly to
`kafka-console-consumer.sh`. Without `--max-messages`, topic consumption waits
for more records until interrupted with `Ctrl+C`.

The supported log components are:

- `all`
- `consumer`
- `goflow2`
- `kafka`
- `kafka-controller`
- `postgres`
- `postgres-exporter`
- `keda`
- `topic`
- `dlq`

The logging script now targets the current `kafka-controller` and
`kafka-broker` StatefulSets. It returns a non-zero exit status if requested
logs cannot be retrieved.

The scripts in `tests/` are compatibility entry points that invoke the
maintained implementations in `../health-check/`, so both command locations
produce the same result.

## Test output

The script prints the result and supporting evidence for every check:

- `[TEST]` identifies the validation being executed.
- `[INFO]` reports progress while waiting for an asynchronous result.
- `[EVIDENCE]` shows the values used by the assertion, such as topic offsets,
  PostgreSQL row counts, DLQ metadata, Kafka lag, and replica counts.
- `[PASS]`, `[FAIL]`, and `[SKIP]` show the final status.
- `[SUMMARY]` lists every successful validation.

The command exits with status `0` only when all enabled validations pass. It
exits non-zero immediately when a validation fails.

## Select tests

Run readiness, Kafka, and end-to-end persistence without DLQ injection or the
disruptive scaling test:

```bash
./tests/run-integration-tests.sh \
  --cluster bng-1 \
  --skip-dlq \
  --skip-scaling
```

Available skip flags are `--skip-e2e`, `--skip-dlq`, and `--skip-scaling`.

Increase load or timeout for slower environments:

```bash
LOAD_MESSAGES=12000 TEST_TIMEOUT=600 \
  ./tests/run-integration-tests.sh --cluster bng-1
```

The scaling test temporarily pauses KEDA, scales the consumer to zero, sends
test flows to build deterministic Kafka lag, and then enables KEDA again.
KEDA—not the test script—performs the scale-up under test.
An exit trap restores the original KEDA pause annotation and consumer replica
count even when a test fails. Test flow rows intentionally remain in
PostgreSQL.

The DLQ test publishes one uniquely identified malformed JSON message to the
selected cluster topic. It records the existing per-partition DLQ offsets and
only searches messages written after that baseline. The generated DLQ record
also remains in Kafka as test evidence.
